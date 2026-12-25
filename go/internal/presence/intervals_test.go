package presence

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestDefaultIntervalsAccept is the contract the Phase 2 client is built against: 0 (not stated),
// 30 and 60 are accepted; the edges 20 and 120 are inside, 19 and 121 outside.
func TestDefaultIntervalsAccept(t *testing.T) {
	iv := DefaultIntervals()
	if err := iv.Validate(); err != nil {
		t.Fatalf("defaults do not validate: %v", err)
	}
	if got := iv.DefaultSeconds(); got != 30 {
		t.Fatalf("DefaultSeconds = %d, want 30", got)
	}
	for _, c := range []struct {
		sec  uint32
		want bool
	}{
		{0, true},
		{20, true},
		{30, true},
		{60, true},
		{120, true},
		{1, false},
		{14, false},
		{15, false},
		{19, false},
		{121, false},
		{3600, false},
		{^uint32(0), false},
	} {
		if got := iv.Accepts(c.sec); got != c.want {
			t.Errorf("Accepts(%d) = %v, want %v", c.sec, got, c.want)
		}
	}
}

// TestConfiguredBoundsAreInclusive: the range follows the configuration, both ends included.
func TestConfiguredBoundsAreInclusive(t *testing.T) {
	iv := Intervals{Default: 45 * time.Second, Min: 25 * time.Second, Max: 90 * time.Second}
	if err := iv.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := iv.DefaultSeconds(); got != 45 {
		t.Fatalf("DefaultSeconds = %d, want 45", got)
	}
	for sec, want := range map[uint32]bool{0: true, 24: false, 25: true, 90: true, 91: false, 20: false, 120: false} {
		if got := iv.Accepts(sec); got != want {
			t.Errorf("Accepts(%d) = %v, want %v", sec, got, want)
		}
	}
}

func TestValidateRefusesUnusableIntervals(t *testing.T) {
	s := time.Second
	for name, iv := range map[string]Intervals{
		"zero":                {},
		"default below min":   {Default: 10 * s, Min: 20 * s, Max: 120 * s},
		"default above max":   {Default: 130 * s, Min: 20 * s, Max: 120 * s},
		"min above max":       {Default: 30 * s, Min: 60 * s, Max: 30 * s},
		"fractional default":  {Default: 30*s + time.Millisecond, Min: 20 * s, Max: 120 * s},
		"fractional min":      {Default: 30 * s, Min: 1500 * time.Millisecond, Max: 120 * s},
		"negative min":        {Default: 30 * s, Min: -s, Max: 120 * s},
		"min below the floor": {Default: 30 * s, Min: 19 * s, Max: 120 * s},
		"one second":          {Default: s, Min: s, Max: s},
		"max over a day":      {Default: 30 * s, Min: 20 * s, Max: 25 * time.Hour},
	} {
		if err := iv.Validate(); !errors.Is(err, ErrInvalidIntervals) {
			t.Errorf("%s %+v: Validate = %v, want ErrInvalidIntervals", name, iv, err)
		}
	}
	if err := (Intervals{Default: 30 * s, Min: 15 * s, Max: 120 * s}).Validate(); err == nil || !strings.Contains(err.Error(), "hidden tab") {
		t.Errorf("min 15s: Validate = %v, want the hidden-tab reason", err)
	}
	for name, iv := range map[string]Intervals{
		"all equal":    {Default: 30 * s, Min: 30 * s, Max: 30 * s},
		"at the floor": {Default: 20 * s, Min: 20 * s, Max: 20 * s},
		"a whole day":  {Default: 24 * time.Hour, Min: 20 * s, Max: 24 * time.Hour},
		"default 60s":  {Default: 60 * s, Min: 20 * s, Max: 120 * s},
	} {
		if err := iv.Validate(); err != nil {
			t.Errorf("%s %+v: Validate = %v, want nil", name, iv, err)
		}
	}
}
