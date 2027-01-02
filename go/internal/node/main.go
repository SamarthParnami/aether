package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/SamarthParnami/aether/go/internal/buildinfo"
)

// Main is the whole of cmd/aether-node: parse, start, serve until signalled, drain. It returns the
// process exit code (2 for a usage or configuration error, otherwise Run's). With NewSecretCommand or
// NewSigningKeyCommand as the first argument it makes one of those instead, the only use of stdout.
func Main(args []string, getenv Getenv, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case NewSecretCommand:
			return newSecret(args[1:], stdout, stderr)
		case NewSigningKeyCommand:
			return newSigningKey(args[1:], stdout, stderr)
		}
	}
	flags, err := ParseFlags(args, stderr)
	if errors.Is(err, ErrHelp) {
		return 0
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "aether-node: %v\n", err)
		return 2
	}
	if flags.Version {
		_, _ = fmt.Fprintln(stderr, buildinfo.String())
		return 0
	}

	cfg, err := Load(flags, getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "aether-node: invalid configuration:\n%v\n", indent(err))
		return 2
	}
	log := newLogger(cfg, stderr)
	if flags.CreateTables {
		slog.SetDefault(log)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := CreateTables(ctx, cfg, log); err != nil {
			_, _ = fmt.Fprintf(stderr, "aether-node: %v\n", err)
			if errors.Is(err, ErrInvalidConfig) {
				return 2
			}
			return 1
		}
		return 0
	}

	// Subscribe before Start so a SIGTERM that races startup still drains rather than killing the
	// process with the default disposition.
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, ShutdownSignals...)
	defer signal.Stop(sigs)

	// withProcessLogger: Start makes its node_id logger the process default once it has the id.
	n, err := Start(context.Background(), cfg, WithLogger(log), WithGetenv(getenv), withProcessLogger())
	if errors.Is(err, ErrInvalidConfig) {
		// The environment parsed but cannot run (a secret file too short, a bad chaos skew, a seam
		// this build does not have): the same exit as a parse error, so a deployment tells it apart
		// from a runtime failure.
		_, _ = fmt.Fprintf(stderr, "aether-node: %v\n", err)
		return 2
	}
	if err != nil {
		log.Error("startup failed", "err", err)
		return 1
	}
	return Run(n, sigs)
}

func newLogger(cfg Config, w io.Writer) *slog.Logger {
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel)) // validated by Config
	opts := &slog.HandlerOptions{Level: level}
	if cfg.LogFormat == "text" {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

// indent renders a joined error one problem per line.
func indent(err error) string {
	var b strings.Builder
	for _, line := range strings.Split(err.Error(), "\n") {
		b.WriteString("  - " + line + "\n")
	}
	return b.String()
}
