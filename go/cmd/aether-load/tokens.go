package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// tokenLoad asks a node's token address for tokens, as the backends of a whole school would.
//
// The load is open-loop: requests leave on a schedule whatever the answers do, and a request's time
// counts from its place in the schedule, so a stall is counted for everybody who waited behind it.
//
// While Aether cannot be reached, every browser asks its backend for a new token about 16 times a
// minute, and a phone on screen up to 60 times: 1,000 phones are 1,000 tokens a second.
//
// With Calls it writes one-off events instead: URL is then where a backend gets its own token
// (/v1/service-token), and the calls go to /v1/commit beside it, into 500 rooms in turn.
type tokenLoad struct {
	URL, SecretFile string
	Calls           bool `json:",omitempty"`
	// BaselineURL is an address that answers at once, such as the node's /healthz. It is asked first, at
	// the same rate: on a slow or busy machine its answers are late too, and then the limit says nothing
	// about the tokens.
	BaselineURL string `json:",omitempty"`
	PerSec      float64
	Duration    time.Duration
	MaxP95      time.Duration
}

type tokenReport struct {
	Load       tokenLoad
	PerSec     float64        // tokens received per second
	Answers    map[string]int // by status, or "no answer"
	FirstError string         `json:",omitempty"`
	Latency    summary
	Baseline   *summary `json:",omitempty"`
	Breaches   []string
}

func (l tokenLoad) run(ctx context.Context) (*tokenReport, error) {
	secret, err := os.ReadFile(l.SecretFile) //nolint:gosec // the path is the operator's
	if err != nil {
		return nil, err
	}
	// As many connections as it takes: a backend has no limit of its own either.
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 1024, MaxIdleConns: 1024},
	}
	r := &tokenReport{Load: l, Answers: map[string]int{}, Breaches: []string{}}
	if l.BaselineURL != "" {
		var failed atomic.Int64
		b := l.pace(ctx, func(int) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.BaselineURL, nil)
			if err != nil {
				failed.Add(1)
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				failed.Add(1)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				failed.Add(1)
			}
		})
		if n := failed.Load(); n > 0 {
			return nil, fmt.Errorf("%d of %d requests to -baseline-url failed", n, l.count())
		}
		r.Baseline = &b
	}

	url, bearer := l.URL, strings.TrimSpace(string(secret))
	if l.Calls {
		a, _, err := post(ctx, client, url, bearer, "")
		if err != nil {
			return nil, fmt.Errorf("the backend's own token: %w", err)
		}
		url, bearer = strings.TrimSuffix(url, "service-token")+"commit", a.Token
	}
	ask := func(i int) (string, error) {
		body := fmt.Sprintf(`{"participantId":"load-%d","name":"Load %d","role":"student","rooms":["load-%d"]}`, i, i, i/31)
		if l.Calls {
			body = fmt.Sprintf(`{"roomId":"load-%d","event":{"slideSet":{"deckId":"load","slideIndex":%d}},"idempotencyKey":"load-%d"}`, i%500, i, i)
		}
		a, status, err := post(ctx, client, url, bearer, body)
		if err == nil && a.Token == "" && a.RoomSeq == 0 {
			err = fmt.Errorf("%s: %s", a.Code, a.Message)
		}
		return status, err
	}
	var mu sync.Mutex
	start := time.Now()
	r.Latency = l.pace(ctx, func(i int) {
		status, err := ask(i)
		mu.Lock()
		defer mu.Unlock()
		r.Answers[status]++
		if err != nil && r.FirstError == "" {
			r.FirstError = err.Error()
		}
	})
	r.PerSec = float64(r.Answers["200"]) / (time.Since(start) - paceLead).Seconds()
	if r.Answers["200"] != l.count() {
		r.Breaches = append(r.Breaches, fmt.Sprintf("%d of %d requests were refused or got no answer", l.count()-r.Answers["200"], l.count()))
	}
	if limit := float64(l.MaxP95) / 1e6; r.Latency.P95 > limit {
		r.Breaches = append(r.Breaches, fmt.Sprintf("p95 %.1f ms > %v", r.Latency.P95, l.MaxP95))
	}
	return r, nil
}

type answer struct {
	Token, Code, Message string
	RoomSeq              uint64
}

// post returns the answer and its status, or "no answer".
func post(ctx context.Context, client *http.Client, url, bearer, body string) (a answer, status string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return a, "", err
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	resp, err := client.Do(req)
	if err != nil {
		return a, "no answer", err
	}
	defer func() { _ = resp.Body.Close() }()
	err = json.NewDecoder(resp.Body).Decode(&a)
	_, _ = io.Copy(io.Discard, resp.Body)
	return a, fmt.Sprint(resp.StatusCode), err
}

func (l tokenLoad) count() int { return int(l.PerSec * l.Duration.Seconds()) }

// paceLead is how long before the first request the schedule is set.
const paceLead = 100 * time.Millisecond

// pace calls do for each request of the schedule, and returns how long after its place in it each was done.
func (l tokenLoad) pace(ctx context.Context, do func(i int)) summary {
	took := make([]int64, l.count())
	var wg sync.WaitGroup
	start := time.Now().Add(paceLead)
	for i := range took {
		due := start.Add(time.Duration(float64(i) / l.PerSec * float64(time.Second)))
		sleepUntil(ctx, due)
		if ctx.Err() != nil {
			took = took[:i]
			break
		}
		wg.Go(func() {
			do(i)
			took[i] = time.Since(due).Nanoseconds()
		})
	}
	wg.Wait()
	return summarize(took)
}

func (r *tokenReport) String() string {
	w := &strings.Builder{}
	what := "token"
	if r.Load.Calls {
		what = "call"
	}
	fmt.Fprintf(w, "aether-load: %g %ss/s asked for, %.0f/s received, for %v\n", r.Load.PerSec, what, r.PerSec, r.Load.Duration)
	row := func(name string, s summary) {
		fmt.Fprintf(w, "%-22s p50 %.1f, p95 %.1f, p99 %.1f, max %.1f ms\n", name, s.P50, s.P95, s.P99, s.Max)
	}
	if r.Baseline != nil {
		row("an empty answer:", *r.Baseline)
	}
	row("a "+what+":", r.Latency)
	fmt.Fprintf(w, "answers: %v\n", r.Answers)
	if r.FirstError != "" {
		fmt.Fprintf(w, "first error: %s\n", r.FirstError)
	}
	for _, b := range r.Breaches {
		fmt.Fprintf(w, "BREACH: %s\n", b)
	}
	return w.String()
}

// tokensMain runs a token load and returns the process exit code.
func tokensMain(ctx context.Context, l tokenLoad, asJSON bool, out io.Writer) int {
	r, err := l.run(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "aether-load: %v\n", err)
		return 64
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
	} else {
		_, _ = fmt.Fprint(out, r)
	}
	if len(r.Breaches) > 0 {
		return 2
	}
	return 0
}
