package signin

import (
	"strings"
	"testing"
)

// Every secret here is made while the test runs, and none is ever written down: this repo is public.

func TestASecretHasTheShapeThatScannersKnow(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		s := newSecret()
		if !wellFormed(s) || !strings.HasPrefix(s, "aether_sk_") || len(s) != 59 {
			t.Fatalf("a new secret of %d characters is not well formed", len(s))
		}
		if seen[s] {
			t.Fatal("the same secret twice")
		}
		seen[s] = true
	}
}

// The check has to come out the same in every language: this is CRC-32 (IEEE) of its well-known test
// string, 0xCBF43926, in base 62 with the digits first, then upper case, then lower case.
func TestChecksumVector(t *testing.T) {
	if got := checksum("123456789"); got != "3jZRME" {
		t.Fatalf("checksum = %q", got)
	}
	if got := checksum(""); got != "000000" {
		t.Fatalf("the checksum of nothing = %q, want it filled up with zeros", got)
	}
}

func TestEveryOneCharacterMistakeIsNoticed(t *testing.T) {
	s := newSecret()
	for i := range s {
		for _, c := range base62 + "_- " {
			if typo := s[:i] + string(c) + s[i+1:]; typo != s && wellFormed(typo) {
				t.Fatalf("a mistake at character %d passes", i)
			}
		}
	}
	for what, typo := range map[string]string{
		"empty": "", "cut short": s[:len(s)-1], "one too many": s + "0", "only the start": secretPrefix,
		"a space before": " " + s, "upper case": strings.ToUpper(s),
	} {
		if wellFormed(typo) {
			t.Errorf("%s passes", what)
		}
	}
}

func TestRandomCharactersAreEven(t *testing.T) {
	const n = 62 * 2000
	count := map[rune]int{}
	for _, c := range randomBase62(n) {
		count[c]++
	}
	for _, c := range base62 {
		// 2,000 expected, with a standard deviation of 44: 7 of them either way.
		if got := count[c]; got < 1690 || got > 2310 {
			t.Errorf("%q came %d times of %d, want about 2000", c, got, n)
		}
	}
}
