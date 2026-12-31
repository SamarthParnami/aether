package dynamolog_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
)

// metaReads is a DynamoDB that knows no room and notes when it was asked for a META: every try of the
// background work starts with one. The first fail of them go unanswered.
type metaReads struct {
	dynamolog.API
	start time.Time
	mu    sync.Mutex
	at    []time.Duration
	fail  int
}

func (m *metaReads) GetItem(
	context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.at = append(m.at, time.Since(m.start))
	if len(m.at) <= m.fail {
		return nil, errors.New("connection refused")
	}
	return &dynamodb.GetItemOutput{}, nil
}

// The background work on a half-done pass: when it starts, how it retries and when it stops.
func TestFinishLater(t *testing.T) {
	const s = time.Second
	run := func(t *testing.T, fail int, play func(store *dynamolog.Store)) (at []time.Duration) {
		t.Helper()
		synctest.Test(t, func(t *testing.T) {
			db := &metaReads{start: time.Now(), fail: fail}
			store := dynamolog.New(db, dynamolog.DefaultTables())
			play(store)
			time.Sleep(time.Hour)
			if n := store.Finishing(); n != 0 {
				t.Errorf("%d rooms still have background work an hour later", n)
			}
			at = db.at
		})
		return at
	}
	t.Run("waits until the writes have stopped", func(t *testing.T) {
		at := run(t, 0, func(store *dynamolog.Store) {
			for range 4 { // at 0, 3, 6 and 9 s
				store.FinishLater("room")
				time.Sleep(3 * s)
			}
		})
		if want := []time.Duration{14 * s}; !slices.Equal(at, want) { // 5 s after the last
			t.Fatalf("it ran at %v, want %v", at, want)
		}
	})
	t.Run("each room on its own", func(t *testing.T) {
		at := run(t, 0, func(store *dynamolog.Store) {
			store.FinishLater("room-1")
			time.Sleep(s)
			store.FinishLater("room-2")
		})
		if want := []time.Duration{5 * s, 6 * s}; !slices.Equal(at, want) {
			t.Fatalf("it ran at %v, want %v", at, want)
		}
	})
	t.Run("tries again while the store does not answer", func(t *testing.T) {
		at := run(t, 2, func(store *dynamolog.Store) {
			store.FinishLater("room")
			time.Sleep(7 * s)
			store.FinishLater("room") // while it is at it: one more look when it is done, and no second job
		})
		if want := []time.Duration{5 * s, 10 * s, 15 * s, 20 * s}; !slices.Equal(at, want) {
			t.Fatalf("it ran at %v, want %v", at, want)
		}
	})
	t.Run("asked again just before it gives up", func(t *testing.T) {
		at := run(t, 1000, func(store *dynamolog.Store) {
			store.FinishLater("room")
			time.Sleep(5*time.Minute + 4*s) // it began at 5 s and has a second left
			store.FinishLater("room")
		})
		if last := at[len(at)-1]; last < 9*time.Minute || last > 11*time.Minute {
			t.Fatalf("the last try was after %v, want a second round of 5 minutes", last)
		}
	})
	t.Run("gives up after a while", func(t *testing.T) {
		at := run(t, 1000, func(store *dynamolog.Store) {
			store.FinishLater("room")
			time.Sleep(10 * time.Minute)
			if n := store.Finishing(); n != 0 {
				t.Errorf("still at it after 10 minutes without an answer")
			}
		})
		if n := len(at); n < 50 || n > 61 || at[n-1] > 6*time.Minute {
			t.Fatalf("%d tries, the last after %v; want about one every 5 s for 5 minutes", n, at[n-1])
		}
	})
}
