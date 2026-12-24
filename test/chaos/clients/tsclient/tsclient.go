// Package tsclient runs the TypeScript client driver (test/chaos/clients/ts/driver.mjs) — the REAL
// @aether/client SDK under Node — as a child process, and turns what it prints into a
// [history.Client] for the checker.
//
// The driver prints history records as JSON lines on stdout and takes JSON-line commands on stdin
// (see driver.mjs for the protocol). Only the child this package starts is ever signalled.
package tsclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// Config configures one TypeScript driver process.
type Config struct {
	// SDKRoot is the root of a repo checkout (or cached old-revision build, see oldclient) whose
	// packages/{client,protocol}/dist and node_modules/@bufbuild/protobuf are built.
	SDKRoot string
	// Node is the node binary. Default "node" from PATH.
	Node string
	// URLs are the gateway WebSocket URLs; the SDK re-dials through them (seeded rotation).
	URLs []string
	// Header is sent on every handshake until SetHeader replaces it.
	Header http.Header
	Room   string
	Name   string
	// SessionNonce is the SDK's per-session nonce. Default: derived from Name and Seed.
	SessionNonce string
	// Seed drives the driver's URL rotation and reconnect jitter.
	Seed uint64
	// CommitRetry is the SDK's commitRetryMs. Default 500ms.
	CommitRetry time.Duration
	// CommitMaxAttempts is the SDK's commitMaxAttempts (0 = never give up). Default 0.
	CommitMaxAttempts int
	// ReconnectBase / ReconnectMax shape the SDK's reconnect backoff (exponential, jittered).
	ReconnectBase, ReconnectMax time.Duration
}

// Errors returned by the wait helpers.
var (
	ErrExited      = errors.New("tsclient: driver exited")
	ErrUnconfirmed = errors.New("tsclient: commit given up unconfirmed")
)

// Client is one running driver process.
type Client struct {
	cfg   Config
	cmd   *exec.Cmd
	stdin io.WriteCloser
	// sendMu orders stdin writes, so a commit's predicted client_seq matches the order the SDK
	// receives commits in even when Commit is called from several goroutines.
	sendMu sync.Mutex

	mu        sync.Mutex
	hist      history.Client
	cursor    uint64
	clientSeq uint64
	outcome   map[uint64]error  // nil = confirmed
	confirmAt map[uint64]uint64 // client_seq → room_seq
	ready     bool
	fatal     *history.Record
	exited    bool
	exitErr   error
	parseErr  error
	changed   chan struct{}
	stderr    bytes.Buffer

	done chan struct{} // closed once the process is reaped and stdout fully read
}

// DriverPath is the absolute path of driver.mjs (located from this source file).
func DriverPath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "ts", "driver.mjs")
}

// RepoSDKRoot returns the SDK root to test against: $AETHER_CHAOS_SDK_ROOT, else the repo root
// (the directory holding go.work above this source file). ok is false if its packages/client is
// not built.
func RepoSDKRoot() (root string, ok bool) {
	if r := os.Getenv("AETHER_CHAOS_SDK_ROOT"); r != "" {
		return r, Built(r)
	}
	_, file, _, _ := runtime.Caller(0)
	for dir := filepath.Dir(file); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir, Built(dir)
		}
	}
	return "", false
}

// Built reports whether root has the built SDK files the driver imports.
func Built(root string) bool {
	for _, p := range []string{
		"packages/client/dist/esm/index.js",
		"packages/protocol/dist/esm/index.js",
		"node_modules/@bufbuild/protobuf/dist/esm/index.js",
	} {
		if _, err := os.Stat(filepath.Join(root, p)); err != nil {
			return false
		}
	}
	return true
}

// Start spawns the driver. It returns once the process runs; use WaitReady for the first Joined.
// Cancelling ctx kills the process.
func Start(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Node == "" {
		cfg.Node = "node"
	}
	if cfg.CommitRetry <= 0 {
		cfg.CommitRetry = 500 * time.Millisecond
	}
	if cfg.ReconnectBase <= 0 {
		cfg.ReconnectBase = 50 * time.Millisecond
	}
	if cfg.ReconnectMax <= 0 {
		cfg.ReconnectMax = 2 * time.Second
	}
	if cfg.SessionNonce == "" {
		cfg.SessionNonce = fmt.Sprintf("%s-%d", cfg.Name, cfg.Seed)
	}
	args := []string{
		DriverPath(),
		"--sdk", cfg.SDKRoot,
		"--room", cfg.Room,
		"--name", cfg.Name,
		"--nonce", cfg.SessionNonce,
		"--seed", strconv.FormatUint(cfg.Seed, 10),
		"--commit-retry-ms", strconv.FormatInt(cfg.CommitRetry.Milliseconds(), 10),
		"--commit-max-attempts", strconv.Itoa(cfg.CommitMaxAttempts),
		"--reconnect-base-ms", strconv.FormatInt(cfg.ReconnectBase.Milliseconds(), 10),
		"--reconnect-max-ms", strconv.FormatInt(cfg.ReconnectMax.Milliseconds(), 10),
	}
	for _, u := range cfg.URLs {
		args = append(args, "--url", u)
	}
	for k, vs := range cfg.Header {
		for _, v := range vs {
			args = append(args, "--header", k+": "+v)
		}
	}
	cmd := exec.CommandContext(ctx, cfg.Node, args...)
	cmd.Cancel = func() error { return cmd.Process.Kill() }
	cmd.WaitDelay = 5 * time.Second
	c := &Client{
		cfg:       cfg,
		cmd:       cmd,
		outcome:   map[uint64]error{},
		confirmAt: map[uint64]uint64{},
		changed:   make(chan struct{}),
		done:      make(chan struct{}),
		hist:      history.Client{Name: cfg.Name},
	}
	cmd.Stderr = &lockedWriter{mu: &c.mu, w: &c.stderr}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if c.stdin, err = cmd.StdinPipe(); err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("tsclient: start node: %w", err)
	}
	go c.readLoop(stdout)
	return c, nil
}

func (c *Client) readLoop(stdout io.Reader) {
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64<<10), 64<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		rec, err := history.ParseRecord(line)
		c.mu.Lock()
		if err != nil {
			if c.parseErr == nil {
				c.parseErr = fmt.Errorf("tsclient %s: unparsable driver output %q: %w", c.cfg.Name, line, err)
			}
		} else {
			c.observe(rec)
		}
		c.notify()
		c.mu.Unlock()
	}
	err := c.cmd.Wait()
	c.mu.Lock()
	c.exited, c.exitErr = true, err
	c.notify()
	c.mu.Unlock()
	close(c.done)
}

// observe folds one record into the wrapper's view; c.mu held.
func (c *Client) observe(r history.Record) {
	if r.Kind == history.Note && r.Note == "ready" {
		c.ready = true
		return // a control line, not history
	}
	c.hist.Append(r)
	switch r.Kind {
	case history.Joined:
		if r.Snapshot {
			c.cursor = r.Seq
		}
	case history.Event:
		if r.Applied {
			c.cursor = r.Seq
		}
	case history.Confirm:
		c.outcome[r.ClientSeq] = nil
		c.confirmAt[r.ClientSeq] = r.Seq
	case history.Unconfirmed:
		c.outcome[r.ClientSeq] = fmt.Errorf("%w: %s", ErrUnconfirmed, r.Note)
	case history.Note:
		if r.ClientSeq != 0 {
			c.outcome[r.ClientSeq] = errors.New("tsclient: " + r.Note)
		}
	case history.Fatal:
		rr := r
		c.fatal = &rr
	case history.Final:
		c.cursor = r.Seq
	}
}

func (c *Client) send(cmd map[string]any) error {
	b, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	_, err = c.stdin.Write(append(b, '\n'))
	return err
}

// Commit sends a KeyValueSet commit and returns the client_seq the SDK assigns it (commits are
// numbered 1, 2, … in call order, as the SDK does).
func (c *Client) Commit(key string, value []byte) (uint64, error) {
	return c.commit(map[string]any{"op": "commit", "key": key, "value": base64.StdEncoding.EncodeToString(value)})
}

// CommitBody commits any event body (a classroom event, say) through the SDK, numbered like
// Commit.
func (c *Client) CommitBody(body *aetherv1.EventBody) (uint64, error) {
	b, err := proto.Marshal(body)
	if err != nil {
		return 0, err
	}
	return c.commit(map[string]any{"op": "commit", "body": base64.StdEncoding.EncodeToString(b)})
}

func (c *Client) commit(cmd map[string]any) (uint64, error) {
	line, err := json.Marshal(cmd)
	if err != nil {
		return 0, err
	}
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	c.mu.Lock()
	c.clientSeq++
	seq := c.clientSeq
	c.mu.Unlock()
	_, err = c.stdin.Write(append(line, '\n'))
	return seq, err
}

// Broadcast sends an ephemeral KeyValueSet.
func (c *Client) Broadcast(key string, value []byte) error {
	return c.send(map[string]any{"op": "broadcast", "key": key, "value": base64.StdEncoding.EncodeToString(value)})
}

// SetHeader replaces the handshake headers for the SDK's subsequent dials (e.g. a fresh token).
func (c *Client) SetHeader(h http.Header) error {
	m := map[string]string{}
	for k, vs := range h {
		if len(vs) > 0 {
			m[k] = vs[len(vs)-1]
		}
	}
	return c.send(map[string]any{"op": "auth", "headers": m})
}

// Ping asks the SDK to ping (the outcome is recorded as a note).
func (c *Client) Ping(id string) error { return c.send(map[string]any{"op": "ping", "id": id}) }

// WaitReady blocks until the SDK's connect() resolved (first Joined), it failed (the Fatal record
// is returned as an error), or the process exited.
func (c *Client) WaitReady(ctx context.Context) error {
	return c.wait(ctx, func() (bool, error) {
		switch {
		case c.ready:
			return true, nil
		case c.fatal != nil:
			return true, fmt.Errorf("tsclient %s: %s %s", c.cfg.Name, c.fatal.Code, c.fatal.Msg)
		}
		return false, nil
	})
}

// WaitConfirmed blocks until commit seq is confirmed (returns its room_seq) or fails.
func (c *Client) WaitConfirmed(ctx context.Context, seq uint64) (uint64, error) {
	var at uint64
	err := c.wait(ctx, func() (bool, error) {
		if res, ok := c.outcome[seq]; ok {
			at = c.confirmAt[seq]
			return true, res
		}
		return false, nil
	})
	return at, err
}

// WaitCursor blocks until the SDK has applied up to at least seq.
func (c *Client) WaitCursor(ctx context.Context, seq uint64) error {
	return c.wait(ctx, func() (bool, error) { return c.cursor >= seq, nil })
}

// WaitRecord blocks until a record satisfying match has been printed.
func (c *Client) WaitRecord(ctx context.Context, match func(history.Record) bool) error {
	return c.wait(ctx, func() (bool, error) {
		for _, r := range c.hist.Records {
			if match(r) {
				return true, nil
			}
		}
		return false, nil
	})
}

func (c *Client) wait(ctx context.Context, cond func() (bool, error)) error {
	for {
		c.mu.Lock()
		ok, err := cond()
		ch, exited, perr := c.changed, c.exited, c.parseErr
		c.mu.Unlock()
		if ok {
			return err
		}
		if perr != nil {
			return perr
		}
		if exited {
			return fmt.Errorf("%w: %s", ErrExited, c.Stderr())
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("tsclient %s: %w\nstderr: %s", c.cfg.Name, ctx.Err(), c.Stderr())
		}
	}
}

// Cursor is the highest room_seq the SDK applied, as recorded.
func (c *Client) Cursor() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cursor
}

// History returns a copy of the records so far.
func (c *Client) History() history.Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	return history.Client{Name: c.hist.Name, Records: append([]history.Record(nil), c.hist.Records...)}
}

// Stderr is what the driver wrote to stderr so far.
func (c *Client) Stderr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stderr.String()
}

// Close asks the driver to close its room and print its Final record, waits for it to exit (or
// kills it after a timeout) and returns its full history. A parse error in its output, or a
// non-zero exit, is returned as an error alongside the history.
func (c *Client) Close() (history.Client, error) {
	_ = c.send(map[string]any{"op": "close"})
	_ = c.stdin.Close()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		_ = c.cmd.Process.Kill()
		<-c.done
	}
	h := c.History()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.parseErr != nil {
		return h, c.parseErr
	}
	if c.exitErr != nil {
		return h, fmt.Errorf("tsclient %s: driver exit: %w\nstderr: %s", c.cfg.Name, c.exitErr, c.stderr.String())
	}
	return h, nil
}

// Kill SIGKILLs the driver (a crashed client: no Final record) and returns what it printed.
func (c *Client) Kill() history.Client {
	_ = c.cmd.Process.Signal(syscall.SIGKILL)
	<-c.done
	return c.History()
}

func (c *Client) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
