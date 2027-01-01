package signin

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"sync"
	"time"
)

// Watched is a file that is read again while the server runs. What was loaded last stays in use for as
// long as the file cannot be read or is not good.
type Watched struct {
	path string
	load func([]byte) error // must change nothing when it returns an error, and not write to the bytes

	mu     sync.Mutex
	loaded []byte // what load accepted last
	err    error  // why the file as it is now is not in use; nil if it is
}

// Watch reads the file for the first time. An error here means that there is nothing to go on with.
func Watch(path string, load func([]byte) error) (*Watched, error) {
	w := &Watched{path: path, load: load}
	if err := w.Refresh(); err != nil {
		return nil, err
	}
	return w, nil
}

// Refresh reads the file again, and loads it if it has changed.
func (w *Watched) Refresh() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := os.ReadFile(w.path)
	if err == nil && (w.loaded == nil || !bytes.Equal(data, w.loaded)) {
		if err = w.load(data); err == nil {
			w.loaded = data
		}
	}
	w.err = err
	return err
}

// Err is why the file as it is now is not in use: nil when it is.
func (w *Watched) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Run refreshes the file every interval until ctx ends. A problem is logged when it appears or changes,
// not on every pass.
func (w *Watched) Run(ctx context.Context, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	last := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		err := w.Refresh()
		switch {
		case err != nil && err.Error() != last:
			last = err.Error()
			log.Error("cannot use this file as it is now; going on with what it said before", "file", w.path, "err", err)
		case err == nil && last != "":
			last = ""
			log.Info("the file is good again", "file", w.path)
		}
	}
}
