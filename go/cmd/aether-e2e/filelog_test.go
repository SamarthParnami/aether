package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

func openT(t *testing.T, dir string) *fileLog {
	t.Helper()
	l, err := openFileLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// killT lets go of the directory and nothing else, as a kill does: no journal is closed.
func killT(t *testing.T, l *fileLog) {
	t.Helper()
	if err := l.lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func appendT(t *testing.T, l *fileLog, room string, seq, epoch uint64) {
	t.Helper()
	if err := l.Append(context.Background(), room, seq, epoch, logstoretest.Event(room, seq, "w")); err != nil {
		t.Fatalf("append %d: %v", seq, err)
	}
}

func headT(t *testing.T, l *fileLog, room string) uint64 {
	t.Helper()
	head, err := l.Head(context.Background(), room)
	if err != nil {
		t.Fatal(err)
	}
	return head
}

func TestFileLogIsALogStore(t *testing.T) {
	logstoretest.Run(t, func(t *testing.T) logstore.LogStore { return openT(t, t.TempDir()) })
}

// Everything acknowledged is there after a restart.
func TestFileLogSurvivesRestart(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	l := openT(t, dir)
	for seq := uint64(1); seq <= 3; seq++ {
		appendT(t, l, "r", seq, 5)
	}
	appendT(t, l, "R", 1, 1) // another room, even where the file system ignores case
	if err := l.WriteSnapshot(ctx, "r", 2, 5, []byte("snap")); err != nil {
		t.Fatal(err)
	}
	if err := l.Fence(ctx, "r", 7); err != nil {
		t.Fatal(err)
	}

	killT(t, l)
	l = openT(t, dir)
	events, err := l.Read(ctx, "r", 0)
	if err != nil || len(events) != 3 {
		t.Fatalf("read %d events, err %v; want 3", len(events), err)
	}
	for i, e := range events {
		if want := logstoretest.Event("r", uint64(i)+1, "w"); !proto.Equal(e, want) {
			t.Errorf("event %d = %v, want %v", i+1, e, want)
		}
	}
	if head := headT(t, l, "R"); head != 1 {
		t.Errorf("room R has head %d, want 1", head)
	}
	if data, seq, ok, err := l.ReadSnapshot(ctx, "r"); string(data) != "snap" || seq != 2 || !ok || err != nil {
		t.Errorf("snapshot = %q at %d, %v, %v", data, seq, ok, err)
	}
	if top := l.TopEpoch(); top != 7 {
		t.Errorf("top epoch %d, want 7", top)
	}
	if err := l.Append(ctx, "r", 4, 6, logstoretest.Event("r", 4, "w")); !errors.Is(err, logstore.ErrFenced) {
		t.Errorf("append below the stored fence: %v, want ErrFenced", err)
	}
	appendT(t, l, "r", 4, 7)
}

// Prunes and compactions are journaled too: after a restart the floor has not fallen and a pruned
// snapshot has not come back.
func TestFileLogKeepsCompactionAcrossRestart(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	l := openT(t, dir)
	for seq := uint64(1); seq <= 4; seq++ {
		appendT(t, l, "r", seq, 5)
	}
	for _, seq := range []uint64{2, 3} {
		if err := l.WriteSnapshot(ctx, "r", seq, 5, []byte{byte(seq)}); err != nil {
			t.Fatal(err)
		}
	}
	if kept, err := l.PruneSnapshots(ctx, "r", 1, 6); err != nil || len(kept) != 1 || kept[0] != 3 {
		t.Fatalf("PruneSnapshots(keep 1) = %v, %v; want [3]", kept, err)
	}
	if err := l.Compact(ctx, "r", 3, 7); err != nil {
		t.Fatal(err)
	}

	killT(t, l)
	l = openT(t, dir)
	if floor, err := l.Floor(ctx, "r"); floor != 3 || err != nil {
		t.Errorf("floor after a restart = %d, %v; want 3", floor, err)
	}
	if _, err := l.Read(ctx, "r", 2); !errors.Is(err, logstore.ErrTooOld) {
		t.Errorf("Read below the floor after a restart: %v, want ErrTooOld", err)
	}
	if events, err := l.Read(ctx, "r", 3); err != nil || len(events) != 1 || events[0].GetRoomSeq() != 4 {
		t.Errorf("Read(3) after a restart = %v, %v; want event 4", events, err)
	}
	if _, seq, ok, err := l.ReadSnapshotBefore(ctx, "r", 3); ok || err != nil {
		t.Errorf("pruned snapshot @%d is back after a restart (%v)", seq, err)
	}
	if err := l.Compact(ctx, "r", 3, 6); !errors.Is(err, logstore.ErrFenced) {
		t.Errorf("Compact below the epoch a compaction stored: %v, want ErrFenced", err)
	}
}

// The tests hold apps against every event there ever was, so a compaction takes none of them out of the journal.
func TestTheWholeLogHasWhatTheRoomDropped(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	l := openT(t, dir)
	whole := func(room string) (seqs []uint64) {
		t.Helper()
		w := httptest.NewRecorder()
		wholeLog(l).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/dev/log?room="+room, nil))
		var got struct{ Events [][]byte }
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK {
			t.Fatalf("%d %s: %v", w.Code, w.Body, err)
		}
		for i, b := range got.Events {
			e := &aetherv1.Event{}
			if err := proto.Unmarshal(b, e); err != nil || !proto.Equal(e, logstoretest.Event(room, uint64(i)+1, "w")) { //nolint:gosec // small
				t.Fatalf("event %d is %v, %v", i+1, e, err)
			}
			seqs = append(seqs, e.GetRoomSeq())
		}
		return seqs
	}
	for seq := uint64(1); seq <= 4; seq++ {
		appendT(t, l, "r", seq, 5)
	}
	appendT(t, l, "other", 1, 5)
	if err := errors.Join(l.WriteSnapshot(ctx, "r", 3, 5, []byte("s")), l.Compact(ctx, "r", 3, 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Read(ctx, "r", 0); !errors.Is(err, logstore.ErrTooOld) {
		t.Fatalf("the room still has its whole log: %v", err)
	}
	for range 2 {
		if got := whole("r"); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
			t.Fatalf("events %v, want all four", got)
		}
		if got := whole("nobody"); got != nil {
			t.Fatalf("a room that is not there has %v", got)
		}
		killT(t, l)
		l = openT(t, dir)
	}
}

// What the log refuses must not reach the journal: replaying it would stop the next start.
func TestFileLogStoresNothingItRefuses(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	l := openT(t, dir)
	appendT(t, l, "r", 1, 5)
	size := func() int64 {
		info, err := l.rooms["r"].f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	before := size()
	gone, cancel := context.WithCancel(ctx)
	cancel()
	errOf := func(_ []uint64, err error) error { return err }
	for name, refused := range map[string]error{
		"a snapshot above the head":  l.WriteSnapshot(ctx, "r", 2, 5, nil),
		"a prune keeping none":       errOf(l.PruneSnapshots(ctx, "r", 0, 5)),
		"an old owner's prune":       errOf(l.PruneSnapshots(ctx, "r", 1, 4)),
		"a compaction with no cover": l.Compact(ctx, "r", 1, 5),
		"an old owner's compaction":  l.Compact(ctx, "r", 0, 4),
		"an event already there":     l.Append(ctx, "r", 1, 5, logstoretest.Event("r", 1, "w")),
		"an event after a gap":       l.Append(ctx, "r", 3, 5, logstoretest.Event("r", 3, "w")),
		"an old owner's event":       l.Append(ctx, "r", 2, 4, logstoretest.Event("r", 2, "w")),
		"an old owner's fence":       l.Fence(ctx, "r", 4),
		"an old snapshot":            l.WriteSnapshot(ctx, "r", 1, 4, nil),
		"a caller who has left":      l.Append(gone, "r", 2, 5, logstoretest.Event("r", 2, "w")),
	} {
		if refused == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if after := size(); after != before {
		t.Errorf("the journal grew from %d to %d bytes", before, after)
	}
	killT(t, l)
	if head := headT(t, openT(t, dir), "r"); head != 1 {
		t.Errorf("head %d after a restart, want 1", head)
	}
}

// leaves is a caller who gives up after the first look at its context: in the middle of the write.
type leaves struct {
	context.Context
	looks *int
}

func (c leaves) Err() error {
	if *c.looks++; *c.looks > 1 {
		return context.Canceled
	}
	return nil
}

func TestFileLogShowsWhatItStoredEvenIfTheCallerLeft(t *testing.T) {
	l := openT(t, t.TempDir())
	ctx := leaves{context.Background(), new(int)}
	if err := l.Append(ctx, "r", 1, 1, logstoretest.Event("r", 1, "w")); err != nil {
		t.Fatal(err)
	}
	if head := headT(t, l, "r"); head != 1 {
		t.Errorf("head %d, want 1", head)
	}
	appendT(t, l, "r", 2, 1)
}

// A kill can cut the last write at any byte. The record is dropped and the log goes on.
func TestFileLogDropsATornLastRecord(t *testing.T) {
	src := t.TempDir()
	l := openT(t, src)
	appendT(t, l, "r", 1, 1)
	name := l.rooms["r"].f.Name()
	one, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	appendT(t, l, "r", 2, 1)
	two, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	check := func(b []byte, want uint64) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(name)), b, 0o600); err != nil {
			t.Fatal(err)
		}
		l := openT(t, dir)
		if head := headT(t, l, "r"); head != want {
			t.Fatalf("%d of %d bytes: head %d, want %d", len(b), len(two), head, want)
		}
		appendT(t, l, "r", want+1, 1)
		killT(t, l)
		if head := headT(t, openT(t, dir), "r"); head != want+1 {
			t.Fatalf("%d of %d bytes: head %d after one more write, want %d", len(b), len(two), head, want+1)
		}
	}
	for cut := len(one); cut < len(two); cut++ {
		check(two[:cut], 1)
	}
	check(two, 2)

	// Any other damage may be to something that was acknowledged: refuse to start, whatever bit it is.
	for i := range two {
		damaged := append([]byte(nil), two...)
		damaged[i] ^= 0x80
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(name)), damaged, 0o600); err != nil {
			t.Fatal(err)
		}
		if l, err := openFileLog(dir); err == nil {
			t.Fatalf("opened a log with byte %d of %d damaged, at head %d", i, len(two), headT(t, l, "r"))
		}
	}
}

func TestFileLogHasItsDirectoryAlone(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir)
	if _, err := openFileLog(dir); err == nil {
		t.Fatal("two logs opened one directory")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	openT(t, dir)
}

func TestFileLogTakesAnyDirectoryAndRoomName(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d[1]*")
	longest := strings.Repeat("x", 128)
	l := openT(t, dir)
	appendT(t, l, longest, 1, 1)
	killT(t, l)
	if head := headT(t, openT(t, dir), longest); head != 1 {
		t.Errorf("head %d after a restart, want 1", head)
	}
}

func TestFileLogRefusesAFileItDidNotName(t *testing.T) {
	for _, name := range []string{"72.log", "r.log"} { // "72" decodes, but no room is written that way
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openFileLog(dir); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// After a failed write nobody knows what the file holds, so nothing may be acknowledged on top.
func TestFileLogStopsAfterAFailedWrite(t *testing.T) {
	ctx, l := context.Background(), openT(t, t.TempDir())
	appendT(t, l, "r", 1, 1)
	j := l.rooms["r"]
	good := j.f
	readOnly, err := os.Open(good.Name())
	if err != nil {
		t.Fatal(err)
	}
	j.f = readOnly
	if err := l.Append(ctx, "r", 2, 1, logstoretest.Event("r", 2, "w")); err == nil {
		t.Fatal("a write that failed was acknowledged")
	}
	if head := headT(t, l, "r"); head != 1 {
		t.Errorf("head %d after a failed write, want 1", head)
	}
	_ = readOnly.Close()
	j.f = good
	if err := l.Append(ctx, "r", 2, 1, logstoretest.Event("r", 2, "w")); err == nil {
		t.Error("wrote on after a failure")
	}
	appendT(t, l, "other", 1, 1)
}
