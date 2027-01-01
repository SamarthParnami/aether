package signin

import (
	"crypto/rand"
	"crypto/sha256"
	"hash/crc32"
	"strings"
)

// A secret is secretPrefix, 43 random characters (256 bits) and 6 that check all before them. The fixed
// start and the check let a scanner tell a real secret from a string that only looks like one, and let
// a server or an SDK tell a mistyped one without asking anybody.
const (
	secretPrefix = "aether_sk_"
	randomChars  = 43
	checkChars   = 6
	secretLen    = len(secretPrefix) + randomChars + checkChars

	base62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

// hash is what the list holds of a secret. Plain SHA-256 is enough: a secret is 256 random bits, so
// there is nothing to guess that a slow hash would protect.
type hash [sha256.Size]byte

func hashOf(secret string) hash { return sha256.Sum256([]byte(secret)) }

func newSecret() string {
	body := secretPrefix + randomBase62(randomChars)
	return body + checksum(body)
}

// wellFormed reports whether s has the shape of a secret. It says nothing about who holds it.
func wellFormed(s string) bool {
	if len(s) != secretLen || !strings.HasPrefix(s, secretPrefix) {
		return false
	}
	body := s[:secretLen-checkChars]
	return checksum(body) == s[secretLen-checkChars:]
}

// checksum is the CRC-32 (IEEE) of body in base 62, the highest digit first.
func checksum(body string) string {
	sum := crc32.ChecksumIEEE([]byte(body))
	var out [checkChars]byte
	for i := checkChars - 1; i >= 0; i-- {
		out[i] = base62[sum%62]
		sum /= 62
	}
	return string(out[:])
}

func randomBase62(n int) string {
	const even = 256 - 256%62 // bytes from here on would make some characters likelier than others
	out := make([]byte, 0, n)
	var buf [64]byte
	for {
		_, _ = rand.Read(buf[:]) // never fails: it ends the program instead
		for _, b := range buf {
			if b >= even {
				continue
			}
			if out = append(out, base62[b%62]); len(out) == n {
				return string(out)
			}
		}
	}
}
