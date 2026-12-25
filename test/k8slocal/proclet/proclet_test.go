package proclet

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestExpandFollowsTheKubeletRules(t *testing.T) {
	vals := map[string]string{"POD_IP": "127.244.1.2", "EMPTY": ""}
	for in, want := range map[string]string{
		"$(POD_IP):8080":        "127.244.1.2:8080",
		"http://$(POD_IP):9090": "http://127.244.1.2:9090",
		"$(UNSET)":              "$(UNSET)",  // undefined so far: left as written
		"$$(POD_IP)":            "$(POD_IP)", // $$ escapes
		"$(EMPTY)x":             "x",
		"a$b":                   "a$b",
		"$(POD_IP":              "$(POD_IP", // unterminated
		"trailing$":             "trailing$",
	} {
		if got := expand(in, vals); got != want {
			t.Errorf("expand(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFieldValueDownwardAPI(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "p", Namespace: "ns", UID: "u1",
			Labels: map[string]string{"topology.kubernetes.io/zone": "b"},
		},
		Spec: corev1.PodSpec{NodeName: "n1"},
	}
	for path, want := range map[string]string{
		"metadata.name":      "p",
		"metadata.namespace": "ns",
		"metadata.uid":       "u1",
		"spec.nodeName":      "n1",
		"status.podIP":       "127.244.2.7",
		"metadata.labels['topology.kubernetes.io/zone']": "b",
		"metadata.labels['missing']":                     "",
	} {
		got, err := fieldValue(pod, path, "127.244.2.7")
		if err != nil || got != want {
			t.Errorf("fieldValue(%q) = %q, %v; want %q", path, got, err, want)
		}
	}
	if _, err := fieldValue(pod, "spec.bogus", ""); err == nil {
		t.Error("an unknown fieldPath must be an error, not an empty value")
	}
}

func TestTranslatePathRewritesValuesUnderAMount(t *testing.T) {
	w := &podWorker{dir: "/state/pods/x"}
	c := &corev1.Container{VolumeMounts: []corev1.VolumeMount{
		{Name: "secrets", MountPath: "/etc/aether/secrets"},
		{Name: "deep", MountPath: "/etc/aether/secrets/deep"},
		{Name: "tmp", MountPath: "/tmp"},
	}}
	for in, want := range map[string]string{
		"/etc/aether/secrets/client-id-secret": "/state/pods/x/volumes/secrets/client-id-secret",
		"/etc/aether/secrets/deep/k":           "/state/pods/x/volumes/deep/k", // longest mount wins
		"/etc/aether/secretsX":                 "/etc/aether/secretsX",         // not under the mount
		"/tmp":                                 "/state/pods/x/volumes/tmp",
		"127.0.0.1:8000":                       "127.0.0.1:8000",
	} {
		if got := w.translatePath(c, in); got != want {
			t.Errorf("translatePath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPodNetMapsTheAPISideOntoLoopback(t *testing.T) {
	n := DefaultPodNet
	if got := n.PodIP(3, 17); got != "10.244.3.17" {
		t.Errorf("PodIP = %s", got)
	}
	if got := n.ToHost(n.PodIP(3, 17)); got != n.HostIP(3, 17) || got != "127.244.3.17" {
		t.Errorf("ToHost = %s", got)
	}
	if got := n.ToHost("192.0.2.1"); got != "192.0.2.1" {
		t.Errorf("other addresses must pass through, got %s", got)
	}
}

func TestBackoffLikeTheKubelet(t *testing.T) {
	for restarts, want := range map[int32]time.Duration{
		0: 0, 1: 0, 2: 10 * time.Second, 3: 20 * time.Second, 4: 40 * time.Second, 20: 5 * time.Minute,
	} {
		if got := backoff(restarts); got != want {
			t.Errorf("backoff(%d) = %s, want %s", restarts, got, want)
		}
	}
}

func TestIPAMReusesAddressesAsLateAsPossible(t *testing.T) {
	a := &ipam{used: map[int]bool{}, next: 2}
	x, _ := a.alloc()
	a.release(x)
	y, _ := a.alloc()
	if x == y {
		t.Fatalf("released address %d handed out again at once", x)
	}
	for range 252 { // .2-.254 is 253 addresses; y holds one
		if _, err := a.alloc(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.alloc(); err == nil {
		t.Fatal("a full subnet must refuse")
	}
}

func TestResourceFieldRef(t *testing.T) {
	c := &corev1.Container{Resources: corev1.ResourceRequirements{
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("512Mi")},
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
	}}
	got, err := resourceValue(c, &corev1.ResourceFieldSelector{Resource: "limits.memory", Divisor: resource.MustParse("1Mi")})
	if err != nil || got != "512" {
		t.Errorf("limits.memory/1Mi = %q, %v", got, err)
	}
	got, err = resourceValue(c, &corev1.ResourceFieldSelector{Resource: "requests.cpu"})
	if err != nil || got != "1" { // rounded up to whole cores, as the kubelet does
		t.Errorf("requests.cpu = %q, %v", got, err)
	}
}
