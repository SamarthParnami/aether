package proclet

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// envName is the C_IDENTIFIER-ish rule the kubelet applies to envFrom keys (it skips the others).
var envName = regexp.MustCompile(`^[-._a-zA-Z][-._a-zA-Z0-9]*$`)

// envBuilder resolves one container's environment the way the kubelet does: envFrom first (later
// sources win), then env in order, each env value $(VAR)-expanded against what is defined so far.
type envBuilder struct {
	vals  map[string]string
	order []string
}

func (b *envBuilder) set(k, v string) {
	if _, ok := b.vals[k]; !ok {
		b.order = append(b.order, k)
	}
	b.vals[k] = v
}

func (b *envBuilder) list() []string {
	out := make([]string, 0, len(b.order))
	for _, k := range b.order {
		out = append(out, k+"="+b.vals[k])
	}
	return out
}

// resolveEnv returns the container's KEY=VALUE list. podIP is what status.podIP resolves to inside
// the process: the HOST-side loopback address (see podnet.go), because that is the address the
// process can bind and its peers can dial.
func (w *podWorker) resolveEnv(ctx context.Context, c *corev1.Container, podIP string) ([]string, error) {
	pod := w.snapshot()
	b := &envBuilder{vals: map[string]string{}}
	for _, from := range c.EnvFrom {
		switch {
		case from.ConfigMapRef != nil:
			cm, err := w.p.cfg.Client.CoreV1().ConfigMaps(pod.Namespace).Get(ctx, from.ConfigMapRef.Name, metav1.GetOptions{})
			if err != nil {
				if isOptional(from.ConfigMapRef.Optional) {
					continue
				}
				return nil, fmt.Errorf("configmap %q: %w", from.ConfigMapRef.Name, err)
			}
			for _, k := range sortedKeys(cm.Data) {
				if envName.MatchString(from.Prefix + k) {
					b.set(from.Prefix+k, cm.Data[k])
				}
			}
		case from.SecretRef != nil:
			s, err := w.p.cfg.Client.CoreV1().Secrets(pod.Namespace).Get(ctx, from.SecretRef.Name, metav1.GetOptions{})
			if err != nil {
				if isOptional(from.SecretRef.Optional) {
					continue
				}
				return nil, fmt.Errorf("secret %q: %w", from.SecretRef.Name, err)
			}
			keys := make([]string, 0, len(s.Data))
			for k := range s.Data {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if envName.MatchString(from.Prefix + k) {
					b.set(from.Prefix+k, string(s.Data[k]))
				}
			}
		}
	}
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			b.set(e.Name, expand(e.Value, b.vals))
			continue
		}
		v, ok, err := w.valueFrom(ctx, pod, c, e.ValueFrom, podIP)
		if err != nil {
			return nil, fmt.Errorf("env %s: %w", e.Name, err)
		}
		if ok {
			b.set(e.Name, v)
		}
	}
	// Volume mounts live in the pod's directory, not at their mountPath (no mount namespace): any
	// value that names a path under a mountPath is rewritten to the materialized directory.
	for _, k := range b.order {
		b.vals[k] = w.translatePath(c, b.vals[k])
	}
	for _, m := range c.VolumeMounts {
		if m.MountPath == "/tmp" {
			b.set("TMPDIR", w.volumeHostPath(m))
		}
	}
	return b.list(), nil
}

func (w *podWorker) valueFrom(ctx context.Context, pod *corev1.Pod, c *corev1.Container, src *corev1.EnvVarSource, podIP string) (string, bool, error) {
	switch {
	case src.FieldRef != nil:
		v, err := fieldValue(pod, src.FieldRef.FieldPath, podIP)
		return v, true, err
	case src.ResourceFieldRef != nil:
		v, err := resourceValue(c, src.ResourceFieldRef)
		return v, true, err
	case src.ConfigMapKeyRef != nil:
		r := src.ConfigMapKeyRef
		cm, err := w.p.cfg.Client.CoreV1().ConfigMaps(pod.Namespace).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil {
			if isOptional(r.Optional) {
				return "", false, nil
			}
			return "", false, fmt.Errorf("configmap %q: %w", r.Name, err)
		}
		v, ok := cm.Data[r.Key]
		if !ok && !isOptional(r.Optional) {
			return "", false, fmt.Errorf("configmap %q has no key %q", r.Name, r.Key)
		}
		return v, ok, nil
	case src.SecretKeyRef != nil:
		r := src.SecretKeyRef
		s, err := w.p.cfg.Client.CoreV1().Secrets(pod.Namespace).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil {
			if isOptional(r.Optional) {
				return "", false, nil
			}
			return "", false, fmt.Errorf("secret %q: %w", r.Name, err)
		}
		v, ok := s.Data[r.Key]
		if !ok && !isOptional(r.Optional) {
			return "", false, fmt.Errorf("secret %q has no key %q", r.Name, r.Key)
		}
		return string(v), ok, nil
	}
	return "", false, fmt.Errorf("unsupported valueFrom")
}

var labelRef = regexp.MustCompile(`^metadata\.(labels|annotations)\['(.+)'\]$`)

// fieldValue is the downward API for env. A missing label resolves to "" as in the kubelet.
func fieldValue(pod *corev1.Pod, path, podIP string) (string, error) {
	switch path {
	case "metadata.name":
		return pod.Name, nil
	case "metadata.namespace":
		return pod.Namespace, nil
	case "metadata.uid":
		return string(pod.UID), nil
	case "spec.nodeName":
		return pod.Spec.NodeName, nil
	case "spec.serviceAccountName":
		return pod.Spec.ServiceAccountName, nil
	case "status.hostIP", "status.hostIPs":
		return "127.0.0.1", nil
	case "status.podIP", "status.podIPs":
		return podIP, nil
	}
	if m := labelRef.FindStringSubmatch(path); m != nil {
		if m[1] == "labels" {
			return pod.Labels[m[2]], nil
		}
		return pod.Annotations[m[2]], nil
	}
	return "", fmt.Errorf("unsupported fieldPath %q", path)
}

func resourceValue(c *corev1.Container, r *corev1.ResourceFieldSelector) (string, error) {
	var q resource.Quantity
	var ok bool
	switch r.Resource {
	case "limits.cpu":
		q, ok = c.Resources.Limits[corev1.ResourceCPU]
	case "limits.memory":
		q, ok = c.Resources.Limits[corev1.ResourceMemory]
	case "requests.cpu":
		q, ok = c.Resources.Requests[corev1.ResourceCPU]
	case "requests.memory":
		q, ok = c.Resources.Requests[corev1.ResourceMemory]
	default:
		return "", fmt.Errorf("unsupported resourceFieldRef %q", r.Resource)
	}
	if !ok {
		return "0", nil
	}
	div := r.Divisor
	if div.IsZero() {
		div = resource.MustParse("1")
	}
	if strings.HasSuffix(r.Resource, "cpu") {
		return fmt.Sprint((q.MilliValue() + div.MilliValue() - 1) / div.MilliValue()), nil
	}
	return fmt.Sprint((q.Value() + div.Value() - 1) / div.Value()), nil
}

// expand implements the kubelet's $(VAR) expansion: $(NAME) becomes NAME's value when NAME is
// defined so far, and stays as written otherwise; $$ is a literal $.
func expand(in string, vals map[string]string) string {
	var sb strings.Builder
	for i := 0; i < len(in); i++ {
		if in[i] != '$' || i+1 >= len(in) {
			sb.WriteByte(in[i])
			continue
		}
		switch in[i+1] {
		case '$':
			sb.WriteByte('$')
			i++
		case '(':
			end := strings.IndexByte(in[i+2:], ')')
			if end < 0 {
				sb.WriteString(in[i:])
				return sb.String()
			}
			name := in[i+2 : i+2+end]
			if v, ok := vals[name]; ok {
				sb.WriteString(v)
			} else {
				sb.WriteString("$(" + name + ")")
			}
			i += 2 + end
		default:
			sb.WriteByte('$')
		}
	}
	return sb.String()
}

func (w *podWorker) translatePath(c *corev1.Container, v string) string {
	best := -1
	for i, m := range c.VolumeMounts {
		mp := strings.TrimRight(m.MountPath, "/")
		if (v == mp || strings.HasPrefix(v, mp+"/")) && (best < 0 || len(mp) > len(c.VolumeMounts[best].MountPath)) {
			best = i
		}
	}
	if best < 0 {
		return v
	}
	m := c.VolumeMounts[best]
	return filepath.Join(w.volumeHostPath(m), strings.TrimPrefix(v, strings.TrimRight(m.MountPath, "/")))
}

func (w *podWorker) volumeHostPath(m corev1.VolumeMount) string {
	return filepath.Join(w.dir, "volumes", m.Name, m.SubPath)
}

func isOptional(b *bool) bool { return b != nil && *b }

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
