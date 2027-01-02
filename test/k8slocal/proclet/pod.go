package proclet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type condState struct {
	status corev1.ConditionStatus
	at     metav1.Time
}

// podWorker owns one pod: its IP, its directory, its containers and its status.
type podWorker struct {
	p    *Proclet
	uid  types.UID
	node NodeSpec
	dir  string

	mu         sync.Mutex
	pod        *corev1.Pod
	host       int
	podIP      string // API side
	hostIP     string // what the processes bind
	startTime  *metav1.Time
	containers []*container
	conds      map[corev1.PodConditionType]condState
	finalPhase corev1.PodPhase
	gone       bool // deleted from the API: write nothing more

	termOnce  sync.Once
	termCh    chan struct{}
	termGrace time.Duration
	preStop   bool

	dirty chan struct{}
}

func newPodWorker(p *Proclet, pod *corev1.Pod) *podWorker {
	uid := string(pod.UID)
	if len(uid) > 8 {
		uid = uid[:8]
	}
	return &podWorker{
		p:      p,
		uid:    pod.UID,
		node:   p.nodes[pod.Spec.NodeName],
		dir:    filepath.Join(p.cfg.StateDir, "pods", fmt.Sprintf("%s_%s_%s", pod.Namespace, pod.Name, uid)),
		pod:    pod.DeepCopy(),
		conds:  map[corev1.PodConditionType]condState{},
		termCh: make(chan struct{}),
		dirty:  make(chan struct{}, 1),
	}
}

func (w *podWorker) snapshot() *corev1.Pod {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pod
}

func (w *podWorker) name() string {
	p := w.snapshot()
	return p.Namespace + "/" + p.Name
}

// setPod keeps the newest copy (by resourceVersion) of the pod.
func (w *podWorker) setPod(pod *corev1.Pod) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if rvNewer(pod.ResourceVersion, w.pod.ResourceVersion) {
		w.pod = pod.DeepCopy()
	}
}

func rvNewer(a, b string) bool {
	x, err1 := strconv.ParseUint(a, 10, 64)
	y, err2 := strconv.ParseUint(b, 10, 64)
	if err1 != nil || err2 != nil {
		return a != b
	}
	return x >= y
}

func (w *podWorker) update(pod *corev1.Pod) {
	w.setPod(pod)
	if pod.DeletionTimestamp != nil {
		grace := 30 * time.Second
		if pod.DeletionGracePeriodSeconds != nil {
			grace = time.Duration(*pod.DeletionGracePeriodSeconds) * time.Second
		}
		w.requestTermination(grace, true)
	}
}

func (w *podWorker) requestTermination(grace time.Duration, preStop bool) {
	w.termOnce.Do(func() {
		w.mu.Lock()
		w.termGrace, w.preStop = grace, preStop
		w.mu.Unlock()
		w.p.cfg.Log.Info("terminating", "pod", w.name(), "grace", grace, "preStop", preStop)
		close(w.termCh)
	})
}

func (w *podWorker) terminating() bool {
	select {
	case <-w.termCh:
		return true
	default:
		return false
	}
}

// killNow stops every container with a short grace and no preStop (proclet shutdown, or the pod
// was force-deleted), and waits for them.
func (w *podWorker) killNow(grace time.Duration) {
	w.mu.Lock()
	w.gone = true
	cs := append([]*container(nil), w.containers...)
	w.mu.Unlock()
	w.requestTermination(grace, false)
	for _, c := range cs {
		c.stop(grace, "killed")
	}
}

func (w *podWorker) markDirty() {
	select {
	case w.dirty <- struct{}{}:
	default:
	}
}

func (w *podWorker) pidLines() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, c := range w.containers {
		if pid := c.currentPid(); pid > 0 {
			out = append(out, fmt.Sprintf("%s/%s/%s %d\n", w.pod.Namespace, w.pod.Name, c.spec.Name, pid))
		}
	}
	return out
}

func (w *podWorker) run(ctx context.Context) {
	defer w.p.forget(w.uid)
	log := w.p.cfg.Log.With("pod", w.name(), "node", w.node.Name)
	if err := os.MkdirAll(w.dir, 0o755); err != nil {
		log.Error("pod dir", "err", err)
		return
	}
	h, err := w.p.ipam[w.node.Name].alloc()
	if err != nil {
		log.Error("ip", "err", err)
		return
	}
	defer w.p.ipam[w.node.Name].release(h)
	now := metav1.Now()
	pod := w.snapshot()
	w.mu.Lock()
	w.host = h
	w.podIP, w.hostIP = w.p.cfg.Net.PodIP(w.node.Index, h), w.p.cfg.Net.HostIP(w.node.Index, h)
	w.startTime = &now
	for i := range pod.Spec.Containers {
		w.containers = append(w.containers, newContainer(w, pod.Spec.Containers[i]))
	}
	w.mu.Unlock()
	log.Info("pod admitted", "podIP", w.podIP, "hostIP", w.hostIP, "dir", w.dir)

	sctx, stopStatus := context.WithCancel(ctx)
	statusDone := make(chan struct{})
	go func() { defer close(statusDone); w.statusLoop(sctx) }()
	w.markDirty()

	// Volumes first, like the kubelet: a missing Secret holds the pod in ContainerCreating.
	for {
		err := w.prepareVolumes(ctx)
		if err == nil {
			break
		}
		for _, c := range w.containers {
			c.setWaiting("ContainerCreating", err.Error())
		}
		select {
		case <-w.termCh:
			goto finish
		case <-ctx.Done():
			stopStatus()
			return
		case <-time.After(time.Second):
		}
	}

	{
		var wg sync.WaitGroup
		for _, c := range w.containers {
			wg.Add(1)
			go func() { defer wg.Done(); c.loop(ctx) }()
		}
		allDone := make(chan struct{})
		go func() { wg.Wait(); close(allDone) }()
		select {
		case <-w.termCh:
		case <-allDone: // restartPolicy Never/OnFailure and every container finished
		case <-ctx.Done():
			<-allDone
			stopStatus()
			return
		}
		if w.terminating() {
			w.mu.Lock()
			grace, preStop := w.termGrace, w.preStop
			w.mu.Unlock()
			deadline := time.Now().Add(grace)
			for _, c := range w.containers {
				go c.terminate(deadline, preStop)
			}
		}
		<-allDone
	}

finish:
	w.mu.Lock()
	w.finalPhase = corev1.PodSucceeded
	for _, c := range w.containers {
		if c.exitCode() != 0 {
			w.finalPhase = corev1.PodFailed
		}
	}
	gone := w.gone
	w.mu.Unlock()
	stopStatus()
	<-statusDone
	if gone || ctx.Err() != nil {
		return
	}
	w.writeStatus(context.Background())
	if w.terminating() {
		w.p.deletePod(context.Background(), w.snapshot())
		log.Info("pod deleted")
	}
}

func (w *podWorker) prepareVolumes(ctx context.Context) error {
	pod := w.snapshot()
	for _, v := range pod.Spec.Volumes {
		d := filepath.Join(w.dir, "volumes", v.Name)
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
		var files map[string][]byte
		var items []corev1.KeyToPath
		var mode *int32
		switch {
		case v.Secret != nil:
			s, err := w.p.cfg.Client.CoreV1().Secrets(pod.Namespace).Get(ctx, v.Secret.SecretName, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) && isOptional(v.Secret.Optional) {
					continue
				}
				return fmt.Errorf("MountVolume.SetUp failed for volume %q: %w", v.Name, err)
			}
			files, items, mode = s.Data, v.Secret.Items, v.Secret.DefaultMode
		case v.ConfigMap != nil:
			cm, err := w.p.cfg.Client.CoreV1().ConfigMaps(pod.Namespace).Get(ctx, v.ConfigMap.Name, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) && isOptional(v.ConfigMap.Optional) {
					continue
				}
				return fmt.Errorf("MountVolume.SetUp failed for volume %q: %w", v.Name, err)
			}
			files = map[string][]byte{}
			for k, val := range cm.Data {
				files[k] = []byte(val)
			}
			for k, val := range cm.BinaryData {
				files[k] = val
			}
			items, mode = v.ConfigMap.Items, v.ConfigMap.DefaultMode
		case v.EmptyDir != nil:
			continue
		default:
			w.p.cfg.Log.Warn("volume type not supported, left empty", "pod", w.name(), "volume", v.Name)
			continue
		}
		perm := os.FileMode(0o644)
		if mode != nil {
			// The owner bit is forced on: the process runs as this user, not as fsGroup.
			perm = os.FileMode(*mode)&0o777 | 0o400
		}
		write := func(name string, data []byte) error {
			p := filepath.Join(d, name)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			return os.WriteFile(p, data, perm)
		}
		if len(items) > 0 {
			for _, it := range items {
				if err := write(it.Path, files[it.Key]); err != nil {
					return err
				}
			}
			continue
		}
		for k, data := range files {
			if err := write(k, data); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *podWorker) statusLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.dirty:
		}
		w.writeStatus(ctx)
	}
}

func (w *podWorker) writeStatus(ctx context.Context) {
	for range 8 {
		pod := w.snapshot()
		next := pod.DeepCopy()
		next.Status = w.buildStatus(pod.Status)
		if apiequality.Semantic.DeepEqual(pod.Status, next.Status) {
			return
		}
		got, err := w.p.cfg.Client.CoreV1().Pods(pod.Namespace).UpdateStatus(ctx, next, metav1.UpdateOptions{})
		if err == nil {
			w.setPod(got)
			return
		}
		if apierrors.IsNotFound(err) || ctx.Err() != nil {
			return
		}
		if apierrors.IsConflict(err) {
			if fresh, gerr := w.p.cfg.Client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); gerr == nil {
				w.setPod(fresh)
			}
			continue
		}
		w.p.cfg.Log.Warn("pod status", "pod", w.name(), "err", err)
		time.Sleep(200 * time.Millisecond)
	}
}

func (w *podWorker) cond(t corev1.PodConditionType, ok bool, reason string, now metav1.Time) corev1.PodCondition {
	s := corev1.ConditionFalse
	if ok {
		s = corev1.ConditionTrue
		reason = ""
	}
	cs, seen := w.conds[t]
	if !seen || cs.status != s {
		cs = condState{status: s, at: now}
		w.conds[t] = cs
	}
	return corev1.PodCondition{Type: t, Status: s, Reason: reason, LastTransitionTime: cs.at}
}

func (w *podWorker) buildStatus(base corev1.PodStatus) corev1.PodStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := *base.DeepCopy()
	now := metav1.Now()
	st.HostIP = "127.0.0.1"
	st.HostIPs = []corev1.HostIP{{IP: "127.0.0.1"}}
	if w.podIP != "" {
		st.PodIP = w.podIP
		st.PodIPs = []corev1.PodIP{{IP: w.podIP}}
	}
	st.StartTime = w.startTime
	st.ContainerStatuses = nil
	allReady, everStarted := len(w.containers) > 0, false
	for _, c := range w.containers {
		cs, started := c.status()
		st.ContainerStatuses = append(st.ContainerStatuses, cs)
		allReady = allReady && cs.Ready
		everStarted = everStarted || started
	}
	if w.finalPhase != "" {
		allReady = false
	}
	switch {
	case w.finalPhase != "":
		st.Phase = w.finalPhase
	case everStarted:
		st.Phase = corev1.PodRunning
	default:
		st.Phase = corev1.PodPending
	}
	mine := map[corev1.PodConditionType]corev1.PodCondition{
		corev1.PodReadyToStartContainers: w.cond(corev1.PodReadyToStartContainers, w.podIP != "", "", now),
		corev1.PodInitialized:            w.cond(corev1.PodInitialized, true, "", now),
		corev1.ContainersReady:           w.cond(corev1.ContainersReady, allReady, "ContainersNotReady", now),
		corev1.PodReady:                  w.cond(corev1.PodReady, allReady, "ContainersNotReady", now),
	}
	var conds []corev1.PodCondition
	for _, c := range base.Conditions {
		if _, ok := mine[c.Type]; !ok {
			conds = append(conds, c)
		}
	}
	for _, t := range []corev1.PodConditionType{corev1.PodReadyToStartContainers, corev1.PodInitialized, corev1.ContainersReady, corev1.PodReady} {
		conds = append(conds, mine[t])
	}
	st.Conditions = conds
	return st
}
