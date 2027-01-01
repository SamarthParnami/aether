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
	"time"
)

// tokenLoad asks a node's token address for tokens, as the backends of a whole school would.
//
// The load is open-loop: requests leave on a schedule whatever the answers do, and a request's time
// counts from its place in the schedule, so a stall is counted for everybody who waited behind it.
//
// While Aether cannot be reached, every browser asks its backend for a new token about 16 times a
// minute, and a phone on screen up to 60 times: 1,000 phones are 1,000 tokens a second.
type tokenLoad struct {
	URL, SecretFile string
	PerSec          float64
	Duration        time.Duration
	MaxP95          time.Duration
}

type tokenReport struct {
	Load       tokenLoad
	PerSec     float64        // tokens received per second
	Answers    map[string]int // by status, or "no answer"
	FirstError string         `json:",omitempty"`
	Latency    summary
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
	ask := func(i int) (string, error) {
		body := fmt.Sprintf(`{"participantId":"load-%d","name":"Load %d","role":"student","rooms":["load-%d"]}`, i, i, i/31)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.URL, strings.NewReader(body))
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(secret)))
		resp, err := client.Do(req)
		if err != nil {
			return "no answer", err
		}
		defer func() { _ = resp.Body.Close() }()
		var a struct{ Token, Code, Message string }
		err = json.NewDecoder(resp.Body).Decode(&a)
		_, _ = io.Copy(io.Discard, resp.Body)
		if err == nil && a.Token == "" {
			err = fmt.Errorf("%s: %s", a.Code, a.Message)
		}
		return fmt.Sprint(resp.StatusCode), err
	}

	r := &tokenReport{Load: l, Answers: map[string]int{}, Breaches: []string{}}
	var mu sync.Mutex
	var took []int64
	var wg sync.WaitGroup
	n := int(l.PerSec * l.Duration.Seconds())
	start := time.Now().Add(100 * time.Millisecond)
	for i := range n {
		due := start.Add(time.Duration(float64(i) / l.PerSec * float64(time.Second)))
		sleepUntil(ctx, due)
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			status, err := ask(i)
			d := time.Since(due)
			mu.Lock()
			defer mu.Unlock()
			r.Answers[status]++
			took = append(took, d.Nanoseconds())
			if err != nil && r.FirstError == "" {
				r.FirstError = err.Error()
			}
		})
	}
	wg.Wait()
	r.PerSec = float64(r.Answers["200"]) / time.Since(start).Seconds()
	r.Latency = summarize(took)
	if r.Answers["200"] != n {
		r.Breaches = append(r.Breaches, fmt.Sprintf("%d of %d requests got no token", n-r.Answers["200"], n))
	}
	if limit := float64(l.MaxP95) / 1e6; r.Latency.P95 > limit {
		r.Breaches = append(r.Breaches, fmt.Sprintf("p95 %.1f ms > %v", r.Latency.P95, l.MaxP95))
	}
	return r, nil
}

func (r *tokenReport) String() string {
	w := &strings.Builder{}
	fmt.Fprintf(w, "aether-load: %g tokens/s asked for, %.0f/s received, for %v\n", r.Load.PerSec, r.PerSec, r.Load.Duration)
	fmt.Fprintf(w, "latency ms: p50 %.1f, p95 %.1f, p99 %.1f, max %.1f\n", r.Latency.P50, r.Latency.P95, r.Latency.P99, r.Latency.Max)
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
