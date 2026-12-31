package dynamolog_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// TestRetentionARoomThatRunsOutWhileItIsOpen: a class runs out on the table while a node serves a reader
// of it, and is then written to. Every commit is confirmed, in a new log from room_seq 1, so the reader,
// whose cursor is of the old log, must be sent back for a snapshot: before the reaper has deleted the old
// items or after, also when the old log was a single event, and never with an event of the new log.
func TestRetentionARoomThatRunsOutWhileItIsOpen(t *testing.T) {
	t.Parallel()
	for _, old := range []uint64{1, 5} {
		for _, reaped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d events, reaped %v", old, reaped), func(t *testing.T) {
				r := newRetRig(t)
				s := r.store(0)
				const room = "open"
				appendN(t, s, room, 1, old, 1)
				r.clock.Advance(dynamolog.DefaultRetention - time.Hour)
				rt := roomruntime.New(s, fanout.NewMemory(), roomruntime.WithNodeID("n"),
					roomruntime.WithTailPollInterval(time.Hour))
				ctx, cancel := context.WithTimeout(bg(t), time.Minute)
				defer cancel()
				ready, ended := make(chan struct{}), make(chan error, 1)
				go func() {
					ended <- rt.Tail(ctx, room, old, func(e *aetherv1.Event) error {
						return fmt.Errorf("the reader was given room_seq %d", e.GetRoomSeq())
					}, roomruntime.WithTailReady(func() error { close(ready); return nil }))
				}()
				<-ready

				// Just past the 15 days from the last write: opening the room an hour ago has not moved them.
				r.clock.Advance(time.Hour + time.Minute)
				if reaped {
					r.reap(t)
				}
				for seq := uint64(1); seq <= 3; seq++ {
					e, _, err := rt.Commit(ctx, room, "student", seq, kv("k", "new"))
					if seq == 1 && errors.Is(err, logstore.ErrConflict) {
						e, _, err = rt.Commit(ctx, room, "student", seq, kv("k", "new")) // sent again, as a client does
					}
					if err != nil || e.GetRoomSeq() != seq {
						t.Fatalf("commit %d = room_seq %d, %v", seq, e.GetRoomSeq(), err)
					}
				}
				if err := <-ended; !errors.Is(err, logstore.ErrCursorAhead) {
					t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
				}
				j, err := rt.Join(ctx, room)
				if err != nil || j.GetCurrentSeq() != 3 {
					t.Fatalf("a join after it = %v, %v; want the 3 new events", j, err)
				}
			})
		}
	}
}
