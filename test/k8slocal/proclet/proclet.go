// Package proclet is a process kubelet: it registers Node objects, and runs every container of the
// pods bound to them as a local process instead of in a container runtime. It exists so the real
// control plane (scheduler, Deployment/ReplicaSet/EndpointSlice/disruption controllers) can drive
// aether-node processes through a rolling update on a machine without containers or root.
//
// What it does like the kubelet: Node registration with zone labels, Lease heartbeat, env
// resolution (value with $(VAR) expansion, configMapKeyRef, secretKeyRef, fieldRef, envFrom),
// secret/configMap/emptyDir volumes, startup/readiness/liveness probes (httpGet, tcpSocket),
// restartPolicy with back-off, pod status (phase, conditions, podIP, containerStatuses), graceful
// deletion (preStop, SIGTERM, grace, SIGKILL, then delete with grace 0).
//
// What it does not: images (an image reference maps to a local binary), isolation (no namespaces,
// cgroups, users or read-only root: securityContext and resource limits are not enforced), init
// and sidecar containers, exec/logs/port-forward from kubectl, CSI, network policy.
package proclet

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
)

// NodeSpec is one Node this proclet registers and runs pods for.
type NodeSpec struct {
	Name   string
	Zone   string
	Index  int // 1..250: the pod subnet 10.244.<Index>.0/24 (host side 127.244.<Index>.0/24)
	Labels map[string]string
}

// Config configures a Proclet.
type Config struct {
	Client   kubernetes.Interface
	Nodes    []NodeSpec
	Images   map[string]string // image reference -> local binary
	StateDir string            // pods/<ns>_<name>_<uid>/ holds volumes and <container>.log
	Net      PodNet
	Log      *slog.Logger
	// LeaseEvery is the node Lease renew period (kubelet default 10s); StatusEvery the full
	// NodeStatus heartbeat.
	LeaseEvery, StatusEvery time.Duration
}

// Proclet runs the pods of its nodes.
type Proclet struct {
	cfg     Config
	mu      sync.Mutex
	workers map[types.UID]*podWorker
	nodes   map[string]NodeSpec
	ipam    map[string]*ipam
	pidFile string
}

// New validates cfg and returns a Proclet.
func New(cfg Config) (*Proclet, error) {
	if cfg.LeaseEvery == 0 {
		cfg.LeaseEvery = 10 * time.Second
	}
	if cfg.StatusEvery == 0 {
		cfg.StatusEvery = 30 * time.Second
	}
	p := &Proclet{cfg: cfg, workers: map[types.UID]*podWorker{}, nodes: map[string]NodeSpec{}, ipam: map[string]*ipam{}}
	for _, n := range cfg.Nodes {
		if n.Index < 1 || n.Index > 250 {
			return nil, fmt.Errorf("node %s: index %d out of 1..250", n.Name, n.Index)
		}
		p.nodes[n.Name] = n
		p.ipam[n.Name] = &ipam{used: map[int]bool{}, next: 2}
	}
	if err := os.MkdirAll(filepath.Join(cfg.StateDir, "pods"), 0o755); err != nil {
		return nil, err
	}
	p.pidFile = filepath.Join(cfg.StateDir, "pod-pids")
	return p, nil
}

// Run registers the nodes, heartbeats them and runs their pods until ctx ends. On return every
// container process has been stopped (SIGTERM, then SIGKILL after 3 s).
func (p *Proclet) Run(ctx context.Context) error {
	for _, n := range p.cfg.Nodes {
		if err := p.registerNode(ctx, n); err != nil {
			return fmt.Errorf("register node %s: %w", n.Name, err)
		}
		go p.heartbeat(ctx, n)
	}
	f := informers.NewSharedInformerFactory(p.cfg.Client, 0)
	inf := f.Core().V1().Pods().Informer()
	_, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { p.onPod(ctx, o) },
		UpdateFunc: func(_, o any) { p.onPod(ctx, o) },
		DeleteFunc: func(o any) { p.onPodGone(o) },
	})
	if err != nil {
		return err
	}
	f.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())
	p.cfg.Log.Info("proclet running", "nodes", len(p.cfg.Nodes))
	<-ctx.Done()
	f.Shutdown()
	p.mu.Lock()
	ws := make([]*podWorker, 0, len(p.workers))
	for _, w := range p.workers {
		ws = append(ws, w)
	}
	p.mu.Unlock()
	var wg sync.WaitGroup
	for _, w := range ws {
		wg.Add(1)
		go func() { defer wg.Done(); w.killNow(3 * time.Second) }()
	}
	wg.Wait()
	return nil
}

func (p *Proclet) onPod(ctx context.Context, o any) {
	pod, ok := o.(*corev1.Pod)
	if !ok {
		return
	}
	if _, mine := p.nodes[pod.Spec.NodeName]; !mine {
		return
	}
	p.mu.Lock()
	w, ok := p.workers[pod.UID]
	if !ok {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			p.mu.Unlock()
			// Finished before this proclet started (or by an earlier one): only clean up.
			if pod.DeletionTimestamp != nil {
				p.deletePod(context.Background(), pod)
			}
			return
		}
		w = newPodWorker(p, pod)
		p.workers[pod.UID] = w
		p.mu.Unlock()
		go w.run(ctx)
		return
	}
	p.mu.Unlock()
	w.update(pod)
}

func (p *Proclet) onPodGone(o any) {
	pod, ok := o.(*corev1.Pod)
	if !ok {
		if t, ok2 := o.(cache.DeletedFinalStateUnknown); ok2 {
			pod, ok = t.Obj.(*corev1.Pod)
		}
		if !ok {
			return
		}
	}
	p.mu.Lock()
	w := p.workers[pod.UID]
	p.mu.Unlock()
	if w != nil {
		// Force-deleted (or deleted by us at the end of a graceful termination).
		go w.killNow(2 * time.Second)
	}
}

func (p *Proclet) forget(uid types.UID) {
	p.mu.Lock()
	delete(p.workers, uid)
	p.mu.Unlock()
}

func (p *Proclet) deletePod(ctx context.Context, pod *corev1.Pod) {
	err := p.cfg.Client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{
		GracePeriodSeconds: ptr.To[int64](0),
		Preconditions:      &metav1.Preconditions{UID: &pod.UID},
	})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		p.cfg.Log.Warn("delete pod", "pod", pod.Namespace+"/"+pod.Name, "err", err)
	}
}

// recordPids rewrites pod-pids, one "pod/container pid" per line, for whoever looks into a run. Nothing reads
// it: the containers' processes die with the proclet.
func (p *Proclet) recordPids() {
	p.mu.Lock()
	var lines []string
	for _, w := range p.workers {
		lines = append(lines, w.pidLines()...)
	}
	p.mu.Unlock()
	sort.Strings(lines)
	_ = os.WriteFile(p.pidFile, []byte(strings.Join(lines, "")), 0o644)
}

// ---- IP allocation ----

type ipam struct {
	mu   sync.Mutex
	used map[int]bool
	next int
}

// alloc hands out .2-.254 round-robin, so an address is reused as late as possible.
func (a *ipam) alloc() (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for range 253 {
		h := a.next
		a.next++
		if a.next > 254 {
			a.next = 2
		}
		if !a.used[h] {
			a.used[h] = true
			return h, nil
		}
	}
	return 0, fmt.Errorf("pod subnet full")
}

func (a *ipam) release(h int) {
	a.mu.Lock()
	delete(a.used, h)
	a.mu.Unlock()
}

// ---- nodes ----

func (p *Proclet) nodeObject(n NodeSpec) *corev1.Node {
	labels := map[string]string{
		"kubernetes.io/hostname":           n.Name,
		"kubernetes.io/os":                 "linux",
		"kubernetes.io/arch":               "amd64",
		"topology.kubernetes.io/zone":      n.Zone,
		"topology.kubernetes.io/region":    "local",
		"node.kubernetes.io/instance-type": "proclet",
	}
	for k, v := range n.Labels {
		labels[k] = v
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: n.Name, Labels: labels},
		Spec:       corev1.NodeSpec{PodCIDR: p.cfg.Net.NodeCIDR(n.Index), PodCIDRs: []string{p.cfg.Net.NodeCIDR(n.Index)}},
	}
}

func (p *Proclet) nodeStatus(now metav1.Time) corev1.NodeStatus {
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:              resource.MustParse("8"),
		corev1.ResourceMemory:           resource.MustParse("16Gi"),
		corev1.ResourcePods:             resource.MustParse("50"),
		corev1.ResourceEphemeralStorage: resource.MustParse("50Gi"),
	}
	cond := func(t corev1.NodeConditionType, s corev1.ConditionStatus, reason, msg string) corev1.NodeCondition {
		return corev1.NodeCondition{Type: t, Status: s, Reason: reason, Message: msg, LastHeartbeatTime: now, LastTransitionTime: now}
	}
	return corev1.NodeStatus{
		Capacity:    capacity,
		Allocatable: capacity,
		Phase:       corev1.NodeRunning,
		Conditions: []corev1.NodeCondition{
			cond(corev1.NodeMemoryPressure, corev1.ConditionFalse, "KubeletHasSufficientMemory", "proclet"),
			cond(corev1.NodeDiskPressure, corev1.ConditionFalse, "KubeletHasNoDiskPressure", "proclet"),
			cond(corev1.NodePIDPressure, corev1.ConditionFalse, "KubeletHasSufficientPID", "proclet"),
			cond(corev1.NodeReady, corev1.ConditionTrue, "KubeletReady", "proclet is posting ready status"),
		},
		Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "127.0.0.1"}},
		NodeInfo: corev1.NodeSystemInfo{
			KubeletVersion: "v1.38.0-proclet", KubeProxyVersion: "", OperatingSystem: "linux", Architecture: "amd64",
			OSImage: "proclet", ContainerRuntimeVersion: "proclet://0.1", KernelVersion: "local",
		},
	}
}

// registerNode creates or updates the Node and posts its first status. The node lifecycle
// controller writes the Node too (taints, annotations) right after it appears, so every write
// re-reads and retries on a conflict.
func (p *Proclet) registerNode(ctx context.Context, n NodeSpec) error {
	nodes := p.cfg.Client.CoreV1().Nodes()
	want := p.nodeObject(n)
	var uid types.UID
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		got, err := nodes.Get(ctx, n.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			got, err = nodes.Create(ctx, want, metav1.CreateOptions{})
		} else if err == nil {
			got.Labels = want.Labels
			got, err = nodes.Update(ctx, got, metav1.UpdateOptions{})
		}
		if err != nil {
			return err
		}
		uid = got.UID
		return nil
	})
	if err != nil {
		return err
	}
	err = retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		got, err := nodes.Get(ctx, n.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		got.Status = p.nodeStatus(metav1.Now())
		_, err = nodes.UpdateStatus(ctx, got, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return err
	}
	return p.renewLease(ctx, n, uid)
}

func (p *Proclet) renewLease(ctx context.Context, n NodeSpec, nodeUID types.UID) error {
	leases := p.cfg.Client.CoordinationV1().Leases(corev1.NamespaceNodeLease)
	now := metav1.NewMicroTime(time.Now())
	l, err := leases.Get(ctx, n.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = leases.Create(ctx, &coordv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: n.Name,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "v1", Kind: "Node", Name: n.Name, UID: nodeUID,
				}},
			},
			Spec: coordv1.LeaseSpec{HolderIdentity: ptr.To(n.Name), LeaseDurationSeconds: ptr.To[int32](40), RenewTime: &now},
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	l.Spec.RenewTime = &now
	_, err = leases.Update(ctx, l, metav1.UpdateOptions{})
	return err
}

func (p *Proclet) heartbeat(ctx context.Context, n NodeSpec) {
	lease := time.NewTicker(p.cfg.LeaseEvery)
	status := time.NewTicker(p.cfg.StatusEvery)
	defer lease.Stop()
	defer status.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-lease.C:
			node, err := p.cfg.Client.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
			if err == nil {
				err = p.renewLease(ctx, n, node.UID)
			}
			if err != nil && ctx.Err() == nil {
				p.cfg.Log.Warn("lease renew", "node", n.Name, "err", err)
			}
		case <-status.C:
			node, err := p.cfg.Client.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
			if err != nil {
				continue
			}
			now := metav1.Now()
			fresh := p.nodeStatus(now)
			for i := range fresh.Conditions {
				for _, old := range node.Status.Conditions {
					if old.Type == fresh.Conditions[i].Type && old.Status == fresh.Conditions[i].Status {
						fresh.Conditions[i].LastTransitionTime = old.LastTransitionTime
					}
				}
			}
			node.Status = fresh
			if _, err := p.cfg.Client.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil && ctx.Err() == nil {
				p.cfg.Log.Warn("node status", "node", n.Name, "err", err)
			}
		}
	}
}
