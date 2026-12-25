package proclet

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// container runs one container spec as a sequence of processes (one per restart).
type container struct {
	w    *podWorker
	spec corev1.Container

	mu        sync.Mutex
	cur       *proc
	startedAt metav1.Time
	started   bool
	ready     bool
	everRan   bool
	restarts  int32
	waiting   *corev1.ContainerStateWaiting
	term      *corev1.ContainerStateTerminated // current state when not running
	lastTerm  *corev1.ContainerStateTerminated
	binary    string
}

// proc is one process of a container.
type proc struct {
	cmd     *exec.Cmd
	exited  chan struct{}
	sigOnce sync.Once
	mu      sync.Mutex
	reason  string
}

func newContainer(w *podWorker, spec corev1.Container) *container {
	return &container{w: w, spec: spec, waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}
}

func (c *container) setWaiting(reason, msg string) {
	c.mu.Lock()
	c.waiting = &corev1.ContainerStateWaiting{Reason: reason, Message: msg}
	c.mu.Unlock()
	c.w.markDirty()
}

func (c *container) currentPid() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cur == nil || c.cur.cmd.Process == nil {
		return 0
	}
	return c.cur.cmd.Process.Pid
}

func (c *container) exitCode() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.term != nil {
		return c.term.ExitCode
	}
	return 0
}

func (c *container) status() (corev1.ContainerStatus, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := corev1.ContainerStatus{
		Name: c.spec.Name, Image: c.spec.Image, ImageID: "proclet://" + c.binary,
		Ready: c.ready, Started: &c.started, RestartCount: c.restarts,
	}
	started := c.started
	s.Started = &started
	switch {
	case c.cur != nil && c.cur.cmd.Process != nil:
		s.ContainerID = fmt.Sprintf("proclet://%d", c.cur.cmd.Process.Pid)
		s.State.Running = &corev1.ContainerStateRunning{StartedAt: c.startedAt}
	case c.waiting != nil:
		s.State.Waiting = c.waiting.DeepCopy()
	case c.term != nil:
		s.State.Terminated = c.term.DeepCopy()
	default:
		s.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}
	}
	if c.lastTerm != nil {
		s.LastTerminationState.Terminated = c.lastTerm.DeepCopy()
	}
	return s, c.everRan
}

func (c *container) argv() (string, []string, error) {
	bin, ok := c.w.p.cfg.Images[c.spec.Image]
	if !ok {
		return "", nil, fmt.Errorf("no local binary for image %q (proclet -image %s=/path)", c.spec.Image, c.spec.Image)
	}
	var args []string
	if len(c.spec.Command) > 1 {
		args = append(args, c.spec.Command[1:]...)
	}
	return bin, append(args, c.spec.Args...), nil
}

// backoff mirrors the kubelet's crash back-off: the first restart is immediate, then 10 s doubling
// to 5 min; it resets after 10 min of running.
func backoff(restarts int32) time.Duration {
	if restarts <= 1 {
		return 0
	}
	d := 10 * time.Second
	for i := int32(2); i < restarts && d < 5*time.Minute; i++ {
		d *= 2
	}
	return min(d, 5*time.Minute)
}

func shouldRestart(policy corev1.RestartPolicy, code int32) bool {
	switch policy {
	case corev1.RestartPolicyNever:
		return false
	case corev1.RestartPolicyOnFailure:
		return code != 0
	}
	return true
}

func (c *container) loop(ctx context.Context) {
	log := c.w.p.cfg.Log.With("pod", c.w.name(), "container", c.spec.Name)
	policy := c.w.snapshot().Spec.RestartPolicy
	var ranFrom time.Time
	for attempt := 0; ; attempt++ {
		if c.w.terminating() || ctx.Err() != nil {
			return
		}
		if attempt > 0 {
			c.mu.Lock()
			if !ranFrom.IsZero() && time.Since(ranFrom) > 10*time.Minute {
				c.restarts = 1
			}
			d := backoff(c.restarts)
			c.mu.Unlock()
			if d > 0 {
				c.setWaiting("CrashLoopBackOff", fmt.Sprintf("back-off %s restarting failed container", d))
				select {
				case <-time.After(d):
				case <-c.w.termCh:
					return
				case <-ctx.Done():
					return
				}
			}
		}
		bin, args, err := c.argv()
		if err != nil {
			c.setWaiting("ErrImagePull", err.Error())
			if !c.sleep(ctx, 5*time.Second) {
				return
			}
			attempt--
			continue
		}
		env, err := c.w.resolveEnv(ctx, &c.spec, c.w.hostIP)
		if err != nil {
			c.setWaiting("CreateContainerConfigError", err.Error())
			if !c.sleep(ctx, 2*time.Second) {
				return
			}
			attempt--
			continue
		}
		pr, err := c.start(bin, args, env)
		if err != nil {
			log.Warn("start", "err", err)
			c.setWaiting("RunContainerError", err.Error())
			c.mu.Lock()
			c.restarts++
			c.mu.Unlock()
			continue
		}
		ranFrom = time.Now()
		log.Info("container started", "pid", pr.cmd.Process.Pid, "binary", bin)
		pctx, cancel := context.WithCancel(ctx)
		go c.probe(pctx, pr)
		<-pr.exited
		cancel()
		code := exitCodeOf(pr.cmd.ProcessState)
		pr.mu.Lock()
		why := pr.reason
		pr.mu.Unlock()
		reason := "Completed"
		if code != 0 {
			reason = "Error"
		}
		c.mu.Lock()
		c.term = &corev1.ContainerStateTerminated{
			ExitCode: code, Reason: reason, Message: why, StartedAt: c.startedAt, FinishedAt: metav1.Now(),
			ContainerID: fmt.Sprintf("proclet://%d", pr.cmd.Process.Pid),
		}
		c.cur, c.started, c.ready = nil, false, false
		c.mu.Unlock()
		log.Info("container exited", "code", code, "reason", why)
		c.w.markDirty()
		c.w.p.recordPids()
		if c.w.terminating() || ctx.Err() != nil || !shouldRestart(policy, code) {
			return
		}
		c.mu.Lock()
		c.restarts++
		c.mu.Unlock()
	}
}

func (c *container) sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-c.w.termCh:
		return false
	case <-ctx.Done():
		return false
	}
}

func exitCodeOf(ps *os.ProcessState) int32 {
	if ps == nil {
		return -1
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int32(ws.Signal())
	}
	return int32(ps.ExitCode())
}

func (c *container) start(bin string, args, env []string) (*proc, error) {
	logPath := filepath.Join(c.w.dir, c.spec.Name+".log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	// The child holds its own copy of the descriptor; ours only has to go.
	defer func() { _ = f.Close() }()
	c.mu.Lock()
	n := c.restarts
	c.mu.Unlock()
	_, _ = fmt.Fprintf(f, "--- proclet %s: start #%d %s %v\n", time.Now().Format(time.RFC3339Nano), n, bin, args)
	cmd := exec.Command(bin, args...)
	cmd.Env = append([]string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=" + c.w.dir}, env...)
	cmd.Dir = c.w.dir
	cmd.Stdout, cmd.Stderr = f, f
	// Own process group so SIGTERM/SIGKILL reach the whole container; SIGKILL if the proclet dies.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	pr := &proc{cmd: cmd, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(pr.exited) }()
	c.mu.Lock()
	if c.term != nil {
		c.lastTerm = c.term
	}
	c.cur, c.term, c.waiting = pr, nil, nil
	c.startedAt = metav1.Now()
	c.everRan = true
	c.binary = bin
	c.started = c.spec.StartupProbe == nil
	c.ready = c.started && c.spec.ReadinessProbe == nil
	c.mu.Unlock()
	c.w.markDirty()
	c.w.p.recordPids()
	return pr, nil
}

// stopProc SIGTERMs the process group, waits up to grace, then SIGKILLs it, and waits for exit.
func (pr *proc) stop(grace time.Duration, why string) {
	pr.mu.Lock()
	if pr.reason == "" {
		pr.reason = why
	}
	pr.mu.Unlock()
	pid := pr.cmd.Process.Pid
	pr.sigOnce.Do(func() { _ = syscall.Kill(-pid, syscall.SIGTERM) })
	select {
	case <-pr.exited:
		return
	case <-time.After(grace):
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
	<-pr.exited
}

func (c *container) stop(grace time.Duration, why string) {
	c.mu.Lock()
	pr := c.cur
	c.mu.Unlock()
	if pr != nil {
		pr.stop(grace, why)
	}
}

// terminate is the pod-deletion path: preStop (bounded by the deadline), SIGTERM, wait until the
// deadline, SIGKILL. As in the kubelet, a preStop that eats the whole grace still leaves 2 s.
func (c *container) terminate(deadline time.Time, preStop bool) {
	c.mu.Lock()
	pr := c.cur
	c.mu.Unlock()
	if pr == nil {
		return
	}
	log := c.w.p.cfg.Log.With("pod", c.w.name(), "container", c.spec.Name)
	if preStop && c.spec.Lifecycle != nil && c.spec.Lifecycle.PreStop != nil {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		err := c.runHandler(ctx, c.spec.Lifecycle.PreStop)
		cancel()
		log.Info("preStop done", "err", err)
	}
	grace := time.Until(deadline)
	if grace < 2*time.Second && preStop && c.spec.Lifecycle != nil && c.spec.Lifecycle.PreStop != nil {
		grace = 2 * time.Second
	}
	log.Info("SIGTERM", "grace", grace.Round(time.Millisecond))
	start := time.Now()
	pr.stop(max(grace, 0), "terminated")
	log.Info("stopped", "after", time.Since(start).Round(time.Millisecond), "code", exitCodeOf(pr.cmd.ProcessState))
}

func (c *container) runHandler(ctx context.Context, h *corev1.LifecycleHandler) error {
	switch {
	case h.Sleep != nil:
		select {
		case <-time.After(time.Duration(h.Sleep.Seconds) * time.Second):
		case <-ctx.Done():
		}
		return nil
	case h.HTTPGet != nil:
		return c.httpGet(ctx, h.HTTPGet, 0)
	case h.Exec != nil && len(h.Exec.Command) > 0:
		// No container to exec into: the command runs on the host with the container's env.
		env, err := c.w.resolveEnv(ctx, &c.spec, c.w.hostIP)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, h.Exec.Command[0], h.Exec.Command[1:]...)
		cmd.Env, cmd.Dir = env, c.w.dir
		return cmd.Run()
	}
	return fmt.Errorf("unsupported handler")
}

func (c *container) resolvePort(p intstr.IntOrString) (int, error) {
	if p.Type == intstr.Int {
		return p.IntValue(), nil
	}
	for _, cp := range c.spec.Ports {
		if cp.Name == p.StrVal {
			return int(cp.ContainerPort), nil
		}
	}
	if n, err := strconv.Atoi(p.StrVal); err == nil {
		return n, nil
	}
	return 0, fmt.Errorf("no container port named %q", p.StrVal)
}

func (c *container) httpGet(ctx context.Context, g *corev1.HTTPGetAction, timeout time.Duration) error {
	port, err := c.resolvePort(g.Port)
	if err != nil {
		return err
	}
	host := c.w.hostIP
	if g.Host != "" {
		host = c.w.p.cfg.Net.ToHost(g.Host)
	}
	scheme := "http"
	if g.Scheme == corev1.URISchemeHTTPS {
		scheme = "https"
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s://%s%s", scheme, net.JoinHostPort(host, strconv.Itoa(port)), g.Path), nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "kube-probe/1.38-proclet")
	for _, h := range g.HTTPHeaders {
		req.Header.Set(h.Name, h.Value)
	}
	resp, err := probeClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP probe failed with statuscode: %d", resp.StatusCode)
	}
	return nil
}

var probeClient = &http.Client{
	Transport: &http.Transport{DisableKeepAlives: true},
	// The kubelet does not follow redirects to other hosts; nothing here redirects.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (c *container) probeOnce(ctx context.Context, p *corev1.Probe) error {
	timeout := time.Duration(max(p.TimeoutSeconds, 1)) * time.Second
	switch {
	case p.HTTPGet != nil:
		return c.httpGet(ctx, p.HTTPGet, timeout)
	case p.TCPSocket != nil:
		port, err := c.resolvePort(p.TCPSocket.Port)
		if err != nil {
			return err
		}
		d := net.Dialer{Timeout: timeout}
		conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(c.w.hostIP, strconv.Itoa(port)))
		if err != nil {
			return err
		}
		return conn.Close()
	case p.Exec != nil:
		pctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return c.runHandler(pctx, &corev1.LifecycleHandler{Exec: p.Exec})
	}
	return fmt.Errorf("unsupported probe")
}

func probeGrace(pod *corev1.Pod, p *corev1.Probe) time.Duration {
	if p.TerminationGracePeriodSeconds != nil {
		return time.Duration(*p.TerminationGracePeriodSeconds) * time.Second
	}
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		return time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second
	}
	return 30 * time.Second
}

// probe runs the startup probe, then liveness and readiness, for one process.
func (c *container) probe(ctx context.Context, pr *proc) {
	log := c.w.p.cfg.Log.With("pod", c.w.name(), "container", c.spec.Name)
	pod := c.w.snapshot()
	start := time.Now()
	wait := func(d time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
			return true
		}
	}
	if sp := c.spec.StartupProbe; sp != nil {
		if !wait(time.Duration(sp.InitialDelaySeconds) * time.Second) {
			return
		}
		fails := int32(0)
		for {
			err := c.probeOnce(ctx, sp)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				break
			}
			fails++
			if fails >= max(sp.FailureThreshold, 1) {
				log.Warn("startup probe failed, restarting", "err", err)
				go pr.stop(probeGrace(pod, sp), "startup probe failed: "+err.Error())
				return
			}
			if !wait(time.Duration(max(sp.PeriodSeconds, 1)) * time.Second) {
				return
			}
		}
		c.mu.Lock()
		c.started = true
		c.ready = c.spec.ReadinessProbe == nil
		c.mu.Unlock()
		c.w.markDirty()
		log.Info("started (startup probe ok)", "after", time.Since(start).Round(time.Millisecond))
	}
	if rp := c.spec.ReadinessProbe; rp != nil {
		go c.periodic(ctx, rp, start, func(ok bool, err error) {
			c.mu.Lock()
			changed := c.ready != ok
			c.ready = ok
			c.mu.Unlock()
			if changed {
				log.Info("readiness", "ready", ok, "err", err)
				c.w.markDirty()
			}
		})
	}
	if lp := c.spec.LivenessProbe; lp != nil {
		c.periodic(ctx, lp, start, func(ok bool, err error) {
			if !ok {
				log.Warn("liveness probe failed, restarting", "err", err)
				go pr.stop(probeGrace(pod, lp), "liveness probe failed: "+err.Error())
			}
		})
	}
}

// periodic reports a transition once successThreshold successes or failureThreshold failures in a
// row are reached, like the kubelet's prober worker.
func (c *container) periodic(ctx context.Context, p *corev1.Probe, from time.Time, report func(ok bool, err error)) {
	if d := time.Duration(p.InitialDelaySeconds)*time.Second - time.Since(from); d > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d):
		}
	}
	t := time.NewTicker(time.Duration(max(p.PeriodSeconds, 1)) * time.Second)
	defer t.Stop()
	succ, fail := int32(0), int32(0)
	for {
		err := c.probeOnce(ctx, p)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			succ, fail = succ+1, 0
			if succ == max(p.SuccessThreshold, 1) {
				report(true, nil)
			}
		} else {
			succ, fail = 0, fail+1
			if fail == max(p.FailureThreshold, 1) {
				report(false, err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
