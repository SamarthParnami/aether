package faultproxy

import (
	"slices"
	"testing"
)

func draws(r *Rand, n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = r.Int64N(1 << 40)
	}
	return out
}

// A failing seed replays only if every stream is a pure function of (seed, label).
func TestDeriveIsAPureFunctionOfSeedAndLabel(t *testing.T) {
	a1, a2 := draws(NewRand(9).Derive("c1/up"), 50), draws(NewRand(9).Derive("c1/up"), 50)
	if !slices.Equal(a1, a2) {
		t.Fatal("same seed and label, different streams")
	}
	if slices.Equal(a1, draws(NewRand(9).Derive("c1/down"), 50)) {
		t.Fatal("different labels, same stream: the label is ignored")
	}
	if slices.Equal(a1, draws(NewRand(10).Derive("c1/up"), 50)) {
		t.Fatal("different seeds, same stream: the seed is ignored")
	}
	// Drawing from the parent or a sibling never shifts a stream.
	root := NewRand(9)
	_ = draws(root, 17)
	_ = draws(root.Derive("other"), 5)
	if !slices.Equal(a1, draws(root.Derive("c1/up"), 50)) {
		t.Fatal("a stream depends on what else drew from the same root")
	}
	// Labels nest as paths.
	if !slices.Equal(draws(NewRand(9).Derive("ws/p").Derive("s1"), 20), draws(NewRand(9).Derive("ws/p/s1"), 20)) {
		t.Fatal("Derive(a).Derive(b) differs from Derive(a/b)")
	}
	if NewRand(9).Derive("x").Seed() != 9 {
		t.Fatal("a derived stream forgot its scenario seed")
	}
}

func TestChanceAndBetweenEdges(t *testing.T) {
	r := NewRand(1)
	before := draws(NewRand(1), 3)
	for range 100 {
		if r.Chance(0) || !r.Chance(1) {
			t.Fatal("Chance(0) fired or Chance(1) did not")
		}
	}
	// Chance(0), Chance(1) and an empty Between draw nothing, so disabled faults never shift the
	// decisions of enabled ones.
	if d := r.Between(5, 5); d != 5 {
		t.Fatalf("Between(5,5) = %v", d)
	}
	if !slices.Equal(draws(r, 3), before) {
		t.Fatal("a no-op Chance or Between consumed randomness")
	}
	for range 1000 {
		if d := r.Between(10, 20); d < 10 || d > 20 {
			t.Fatalf("Between(10,20) = %v", d)
		}
	}
}
