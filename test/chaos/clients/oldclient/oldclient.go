// Package oldclient builds the client SDK (@aether/client then) as it was at an older git revision, so the chaos
// harness can run a real old client against a new server ("old client + new server").
//
// Build checks the revision out into a temporary git worktree, generates its TypeScript protobuf
// code, installs and builds it with yarn, and keeps only what the TypeScript driver imports —
// packages/{client,protocol}/{package.json,dist} and node_modules/@bufbuild/protobuf — in a cache
// directory keyed by the full commit hash. The cache entry is assembled in a staging directory and
// renamed into place, under an exclusive file lock, so parallel test processes neither corrupt it
// nor build it twice. The result is an SDK root for tsclient.Config.SDKRoot.
package oldclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// BaselineRev is main before the 2026-12-24 night of changes: the SDK revision old-client
// scenarios pin by default.
const BaselineRev = "f00f221"

// Env overrides.
const (
	// EnvCache overrides the cache directory (default: <user cache dir>/aether-chaos/sdk).
	EnvCache = "AETHER_CHAOS_CACHE"
	// EnvProtocGenES points at a local protoc-gen-es (v2.12.1) to use instead of the remote BSR
	// plugin buf.build/bufbuild/es:v2.12.1.
	EnvProtocGenES = "AETHER_CHAOS_PROTOC_GEN_ES"
)

const completeMarker = ".aether-sdk-complete"

// Build returns the root of a cached build of the SDK at rev, building it first if needed. The
// returned root satisfies tsclient.Built.
func Build(ctx context.Context, rev string) (string, error) {
	repo, err := repoRoot(ctx)
	if err != nil {
		return "", err
	}
	sha, err := run(ctx, repo, nil, "git", "rev-parse", "--verify", rev+"^{commit}")
	if err != nil {
		return "", fmt.Errorf("oldclient: revision %q not found (a shallow clone? fetch full history): %w", rev, err)
	}
	sha = strings.TrimSpace(sha)

	base, err := cacheBase()
	if err != nil {
		return "", err
	}
	final := filepath.Join(base, sha)
	if complete(final) {
		return final, nil
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return "", err
	}
	unlock, err := lock(filepath.Join(base, sha+".lock"))
	if err != nil {
		return "", err
	}
	defer unlock()
	if complete(final) { // another process built it while we waited for the lock
		return final, nil
	}
	_ = os.RemoveAll(final) // a half-written entry from a crash (no marker): rebuild it

	tmp, err := os.MkdirTemp(base, "build-"+sha[:12]+"-")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	src := filepath.Join(tmp, "src")
	if _, err := run(ctx, repo, nil, "git", "worktree", "add", "--detach", src, sha); err != nil {
		return "", err
	}
	defer func() {
		_, _ = run(context.WithoutCancel(ctx), repo, nil, "git", "worktree", "remove", "--force", src)
	}()

	if err := build(ctx, src); err != nil {
		return "", fmt.Errorf("oldclient: build %s: %w", sha[:12], err)
	}
	stage := filepath.Join(tmp, "stage")
	if err := assemble(src, stage, sha); err != nil {
		return "", err
	}
	if err := os.Rename(stage, final); err != nil {
		return "", err
	}
	return final, nil
}

func build(ctx context.Context, src string) error {
	tmpl := filepath.Join(filepath.Dir(src), "buf.gen.ts.yaml")
	plugin := "  - remote: buf.build/bufbuild/es:v2.12.1\n"
	if p := os.Getenv(EnvProtocGenES); p != "" {
		plugin = "  - local: " + p + "\n"
	}
	if err := os.WriteFile(tmpl, []byte("version: v2\nplugins:\n"+plugin+
		"    out: packages/protocol/src/gen\n    opt:\n      - target=ts\n      - import_extension=js\n"), 0o644); err != nil {
		return err
	}
	env := append(os.Environ(), "CI=1", "YARN_ENABLE_PROGRESS_BARS=0")
	for _, step := range [][]string{
		{"buf", "generate", "--template", tmpl},
		{"yarn", "install", "--immutable"},
		{"yarn", "build"},
	} {
		if _, err := run(ctx, src, env, step[0], step[1:]...); err != nil {
			return err
		}
	}
	return nil
}

// assemble copies what the driver imports from a built checkout into stage.
func assemble(src, stage, sha string) error {
	for _, rel := range []string{
		"packages/client/package.json", "packages/client/dist",
		"packages/protocol/package.json", "packages/protocol/dist",
		"node_modules/@bufbuild/protobuf",
	} {
		if err := copyTree(filepath.Join(src, rel), filepath.Join(stage, rel)); err != nil {
			return fmt.Errorf("oldclient: assemble %s: %w", rel, err)
		}
	}
	// The SDK imports '@aether/protocol' by name: resolve it like the workspace does. Relative
	// links, so the entry keeps working after the rename into the cache.
	if err := os.MkdirAll(filepath.Join(stage, "node_modules/@aether"), 0o755); err != nil {
		return err
	}
	for _, pkg := range []string{"protocol", "client"} {
		if err := os.Symlink(filepath.Join("..", "..", "packages", pkg), filepath.Join(stage, "node_modules/@aether", pkg)); err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(stage, completeMarker),
		[]byte(fmt.Sprintf("rev %s\nbuilt %s\n", sha, time.Now().UTC().Format(time.RFC3339))), 0o644)
}

func complete(root string) bool {
	_, err := os.Stat(filepath.Join(root, completeMarker))
	return err == nil
}

func cacheBase() (string, error) {
	if d := os.Getenv(EnvCache); d != "" {
		return d, nil
	}
	d, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(d, "aether-chaos", "sdk"), nil
}

// repoRoot is the git work tree this source file lives in.
func repoRoot(ctx context.Context) (string, error) {
	_, file, _, _ := runtime.Caller(0)
	out, err := run(ctx, filepath.Dir(file), nil, "git", "rev-parse", "--show-toplevel")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// lock takes an exclusive advisory lock on path, blocking until it is free.
func lock(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

func run(ctx context.Context, dir string, env []string, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	if env != nil {
		cmd.Env = env
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		tail := string(out)
		if len(tail) > 4000 {
			tail = tail[len(tail)-4000:]
		}
		return "", fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, tail)
	}
	return string(out), nil
}

// copyTree copies a file or directory tree (regular files and directories; symlinks are copied
// as links).
func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		switch {
		case d.IsDir():
			return os.MkdirAll(target, 0o755)
		case d.Type()&fs.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		case d.Type().IsRegular():
			return copyFile(p, target)
		default:
			return errors.New("unsupported file type at " + p)
		}
	})
}

func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
