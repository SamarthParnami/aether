// Command k8slb is a userspace TCP load balancer for one Service: it watches the Service's
// EndpointSlices and proxies each new connection on -listen to one READY endpoint (round robin).
// It stands in for kube-proxy / the cloud load balancer. Like them it never cuts an established
// connection when an endpoint goes away: the node's own drain closes those, as in production.
//
//	k8slb -kubeconfig kc -namespace aether -service aether-node -port-name http -listen 127.0.0.1:PORT -stats 127.0.0.1:PORT2
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/SamarthParnami/aether/test/k8slocal/proclet"
)

type backend struct {
	Addr   string `json:"addr"`
	Pod    string `json:"pod"`
	Active int64  `json:"active"`
	Total  int64  `json:"total"`
}

type lb struct {
	log      *slog.Logger
	portName string
	net      proclet.PodNet

	mu       sync.Mutex
	slices   map[string][]string // slice name -> ready host:port
	pods     map[string]string   // host:port -> pod name
	ready    []string
	rr       int
	backends map[string]*backend
	changes  []string

	accepted, dialErrs, noBackend atomic.Int64
}

func main() {
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig")
	ns := flag.String("namespace", "aether", "namespace")
	svc := flag.String("service", "aether-node", "service name")
	portName := flag.String("port-name", "http", "EndpointSlice port name")
	listen := flag.String("listen", "127.0.0.1:0", "listen address")
	stats := flag.String("stats", "", "stats HTTP address (GET /stats)")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log, *kubeconfig, *ns, *svc, *portName, *listen, *stats); err != nil {
		log.Error("k8slb", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, kubeconfig, ns, svc, portName, listen, stats string) error {
	rc, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return err
	}
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	l := &lb{
		log: log, portName: portName, net: proclet.DefaultPodNet,
		slices: map[string][]string{}, pods: map[string]string{}, backends: map[string]*backend{},
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	f := informers.NewSharedInformerFactoryWithOptions(cs, 0, informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = discoveryv1.LabelServiceName + "=" + svc }))
	inf := f.Discovery().V1().EndpointSlices().Informer()
	if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { l.onSlice(o, false) },
		UpdateFunc: func(_, o any) { l.onSlice(o, false) },
		DeleteFunc: func(o any) { l.onSlice(o, true) },
	}); err != nil {
		return err
	}
	f.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())

	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	log.Info("listening", "addr", ln.Addr().String())
	if stats != "" {
		go func() { _ = http.ListenAndServe(stats, http.HandlerFunc(l.serveStats)) }()
	}
	go func() { <-ctx.Done(); _ = ln.Close() }()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			continue
		}
		l.accepted.Add(1)
		go l.serve(c)
	}
}

func (l *lb) onSlice(o any, deleted bool) {
	s, ok := o.(*discoveryv1.EndpointSlice)
	if !ok {
		t, ok2 := o.(cache.DeletedFinalStateUnknown)
		if !ok2 {
			return
		}
		if s, ok = t.Obj.(*discoveryv1.EndpointSlice); !ok {
			return
		}
		deleted = true
	}
	var port int32
	for _, p := range s.Ports {
		if p.Name != nil && *p.Name == l.portName && p.Port != nil {
			port = *p.Port
		}
	}
	var ready []string
	pods := map[string]string{}
	if !deleted && port != 0 {
		for _, e := range s.Endpoints {
			// nil ready means unknown, which consumers treat as ready (discovery/v1 API docs).
			// Terminating endpoints have ready=false.
			if e.Conditions.Ready != nil && !*e.Conditions.Ready {
				continue
			}
			for _, a := range e.Addresses {
				hp := net.JoinHostPort(l.net.ToHost(a), strconv.Itoa(int(port)))
				ready = append(ready, hp)
				if e.TargetRef != nil {
					pods[hp] = e.TargetRef.Name
				}
			}
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if deleted {
		delete(l.slices, s.Name)
	} else {
		l.slices[s.Name] = ready
	}
	for k, v := range pods {
		l.pods[k] = v
	}
	var all []string
	for _, r := range l.slices {
		all = append(all, r...)
	}
	sort.Strings(all)
	if strings.Join(all, ",") != strings.Join(l.ready, ",") {
		var names []string
		for _, a := range all {
			names = append(names, l.pods[a]+"@"+a)
		}
		msg := fmt.Sprintf("%s ready=[%s]", time.Now().Format("15:04:05.000"), strings.Join(names, " "))
		l.changes = append(l.changes, msg)
		l.log.Info("endpoints", "ready", strings.Join(names, " "))
	}
	l.ready = all
}

func (l *lb) pick(skip map[string]bool) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	for range l.ready {
		a := l.ready[l.rr%len(l.ready)]
		l.rr++
		if !skip[a] {
			return a
		}
	}
	return ""
}

func (l *lb) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	skip := map[string]bool{}
	var up net.Conn
	var addr string
	for range 3 {
		addr = l.pick(skip)
		if addr == "" {
			break
		}
		var err error
		up, err = net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			break
		}
		l.dialErrs.Add(1)
		l.log.Warn("dial", "backend", addr, "err", err)
		skip[addr] = true
		up = nil
	}
	if up == nil {
		l.noBackend.Add(1)
		return
	}
	defer func() { _ = up.Close() }()
	l.mu.Lock()
	b := l.backends[addr]
	if b == nil {
		b = &backend{Addr: addr, Pod: l.pods[addr]}
		l.backends[addr] = b
	}
	l.mu.Unlock()
	atomic.AddInt64(&b.Active, 1)
	atomic.AddInt64(&b.Total, 1)
	defer atomic.AddInt64(&b.Active, -1)
	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		if t, ok := dst.(*net.TCPConn); ok {
			_ = t.CloseWrite()
		}
		done <- struct{}{}
	}
	go pipe(up, c)
	go pipe(c, up)
	<-done
	// One side finished: give the other direction a bounded time to flush, then drop both.
	deadline := time.Now().Add(30 * time.Second)
	_ = c.SetDeadline(deadline)
	_ = up.SetDeadline(deadline)
	<-done
}

func (l *lb) serveStats(w http.ResponseWriter, _ *http.Request) {
	l.mu.Lock()
	out := map[string]any{
		"ready": l.ready, "changes": l.changes,
		"accepted": l.accepted.Load(), "dial_errors": l.dialErrs.Load(), "no_backend": l.noBackend.Load(),
	}
	var bs []backend
	for _, b := range l.backends {
		bs = append(bs, backend{Addr: b.Addr, Pod: b.Pod, Active: atomic.LoadInt64(&b.Active), Total: atomic.LoadInt64(&b.Total)})
	}
	l.mu.Unlock()
	sort.Slice(bs, func(i, j int) bool { return bs[i].Addr < bs[j].Addr })
	out["backends"] = bs
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
