package dynamolog

import "time"

// WithFinishAfter sets how long a half-done refresh pass is left alone before the store finishes it in
// the background. 0 is never: a process that stopped first.
func WithFinishAfter(d time.Duration) Option { return func(s *Store) { s.finishAfter = d } }

// FinishLater asks for the background work on a room, as a write that leaves a pass half done does.
func (s *Store) FinishLater(roomID string) { s.finishLater(roomID) }

// Finishing is how many rooms have background work waiting or running.
func (s *Store) Finishing() int {
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	return len(s.finishing)
}
