// Command proclet is a process kubelet for local rolling-update tests (see package proclet).
//
//	proclet -kubeconfig kc -state dir -node k8slocal-a=a -node k8slocal-b=b -node k8slocal-c=c \
//	        -image aether-node:local-a=/path/to/aether-node
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/SamarthParnami/aether/test/k8slocal/proclet"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	var nodes, images multi
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig")
	state := flag.String("state", "", "state dir (pod dirs and logs)")
	flag.Var(&nodes, "node", "NAME=ZONE (repeatable); node i gets pod subnet 10.244.i.0/24")
	flag.Var(&images, "image", "IMAGE=BINARY (repeatable)")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(log, *kubeconfig, *state, nodes, images); err != nil {
		log.Error("proclet", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, kubeconfig, state string, nodes, images []string) error {
	if kubeconfig == "" || state == "" || len(nodes) == 0 {
		return fmt.Errorf("-kubeconfig, -state and at least one -node are required")
	}
	rc, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return err
	}
	rc.QPS, rc.Burst = 50, 100
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	cfg := proclet.Config{Client: cs, StateDir: state, Net: proclet.DefaultPodNet, Log: log, Images: map[string]string{}}
	for i, n := range nodes {
		name, zone, ok := strings.Cut(n, "=")
		if !ok {
			return fmt.Errorf("-node %q: want NAME=ZONE", n)
		}
		cfg.Nodes = append(cfg.Nodes, proclet.NodeSpec{Name: name, Zone: zone, Index: i + 1})
	}
	for _, im := range images {
		// The binary path never contains '=', the image may contain ':'.
		i := strings.LastIndex(im, "=")
		if i < 0 {
			return fmt.Errorf("-image %q: want IMAGE=BINARY", im)
		}
		cfg.Images[im[:i]] = im[i+1:]
	}
	p, err := proclet.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	return p.Run(ctx)
}
