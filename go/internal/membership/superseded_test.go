package membership

import (
	"errors"
	"testing"
	"time"
)

// A nil *SupersededError carries no registration. Its methods must not panic, and MayReclaim must
// answer the safe "no": without the holder in hand, nothing says the id is free.
func TestNilSupersededErrorIsSafe(t *testing.T) {
	var se *SupersededError
	if se.MayReclaim("10.0.0.1:7001", time.Unix(0, 0)) {
		t.Fatal("nil SupersededError.MayReclaim = true, want false")
	}
	if se.Error() == "" {
		t.Fatal("nil SupersededError.Error() is empty")
	}
	if !errors.Is(se, ErrSuperseded) || !errors.Is(se, ErrNotRegistered) {
		t.Fatal("nil SupersededError no longer matches ErrSuperseded and ErrNotRegistered")
	}
}
