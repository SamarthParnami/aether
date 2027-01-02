package signin

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

// keeper is a load function that refuses what starts with "bad".
type keeper struct {
	got   string
	loads int
}

func (k *keeper) load(data []byte) error {
	k.loads++
	if len(data) == 0 || strings.HasPrefix(string(data), "bad") {
		return errors.New("refused: " + string(data))
	}
	k.got = string(data)
	return nil
}

// lineCount counts the lines that a logger writes: one Write for each.
type lineCount struct{ atomic.Int32 }

func (c *lineCount) Write(p []byte) (int, error) { c.Add(1); return len(p), nil }

func TestWatchNeedsAGoodFileToStartWith(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list")
	if _, err := Watch(path, (&keeper{}).load); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no file: %v", err)
	}
	for _, data := range []string{"", "bad"} {
		write(t, path, data)
		if _, err := Watch(path, (&keeper{}).load); err == nil {
			t.Fatalf("started with %q", data)
		}
	}
}

func TestTheFileIsReadAgainAndTheLastGoodOneIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "list")
		write(t, path, "one")
		k := &keeper{}
		w, err := Watch(path, k.load)
		if err != nil {
			t.Fatal(err)
		}
		var logged lineCount
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			w.Run(ctx, time.Minute, slog.New(slog.NewTextHandler(&logged, nil)))
		}()
		defer func() { stop(); <-done }()
		// after lets n minutes pass and says what is in use, and how many lines were logged meanwhile.
		after := func(n int) (string, int) {
			logged.Store(0)
			time.Sleep(time.Duration(n)*time.Minute + time.Second)
			synctest.Wait()
			return k.got, int(logged.Load())
		}
		check := func(what string, n int, want string, lines int, good bool) {
			t.Helper()
			got, n2 := after(n)
			if got != want || n2 != lines || (w.Err() == nil) != good {
				t.Fatalf("%s: in use %q with %d lines logged and err %v; want %q, %d, good=%v", what, got, n2, w.Err(), want, lines, good)
			}
		}

		check("nothing changed", 3, "one", 0, true)
		if k.loads != 1 {
			t.Fatalf("an unchanged file was loaded %d times", k.loads)
		}
		write(t, path, "two")
		check("a new file", 3, "two", 1, true)
		write(t, path, "bad 1")
		check("a bad one, for a while", 5, "two", 1, false)
		write(t, path, "bad 2")
		check("bad in another way", 5, "two", 1, false)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		check("gone", 5, "two", 1, false)
		write(t, path, "two")
		check("back as it was", 2, "two", 1, true)
		write(t, path, "three")
		check("and a new one", 3, "three", 1, true)
	})
}
