package signin

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// KeyLead is how long before its first use a new signing key is made: time to bring it to every server.
// Bringing it late does no harm (see Keys).
const KeyLead = 15 * time.Minute

// Key is one of Aether's own signing keys in the file.
type Key struct {
	// ID goes into the `kid` of every token the key signed.
	ID string `json:"kid"`
	// PrivateKey is the 32-byte Ed25519 seed, in base64. It is secret.
	PrivateKey string `json:"privateKey"`
	// SignFrom is when servers begin to sign with it. They check tokens with it from the start.
	SignFrom time.Time `json:"signFrom"`
}

type keyFile struct {
	Keys []Key `json:"keys"`
}

// NewKey makes a signing key that takes over KeyLead from now.
func NewKey(now time.Time) Key {
	_, private, _ := ed25519.GenerateKey(rand.Reader) // crypto/rand never fails: it ends the program
	return Key{
		ID:         strings.ToLower(randomBase62(12)),
		PrivateKey: base64.StdEncoding.EncodeToString(private.Seed()),
		SignFrom:   now.Add(KeyLead).UTC().Truncate(time.Second),
	}
}

type signingKey struct {
	id       string
	private  ed25519.PrivateKey
	signFrom time.Time // as the file says
	from     time.Time // when this server signs with it: not before it has known it for a while
}

// Keys are Aether's signing keys as this server last read them. Any of them checks a token. The one
// that signs is the newest whose time has come, so that every server changes over by itself.
//
// A token is refused by a server that does not know its key yet. So a server holds back with a key that
// it learns while it runs, until the others have had the time to read it as well.
type Keys struct {
	now  func() time.Time
	hold time.Duration

	mu   sync.RWMutex
	keys []signingKey // by from
}

// NewKeys returns an empty set on the given clock. Load fills it. hold is how long a server waits
// before it signs with a key that it did not have at its start: longer than any server takes to read
// the file again.
func NewKeys(now func() time.Time, hold time.Duration) *Keys { return &Keys{now: now, hold: hold} }

// Load replaces the keys with the ones in data. If data is not good, nothing changes.
func (k *Keys) Load(data []byte) error {
	var f keyFile
	// No error here repeats anything from the file: what is in the wrong place may be a key.
	if err := strictJSON(data, &f, "keys", "kid", "privateKey", "signFrom"); err != nil {
		if syntax := new(json.SyntaxError); errors.As(err, &syntax) {
			return fmt.Errorf("not a list of signing keys: no JSON from byte %d on", syntax.Offset)
		}
		return errors.New("not a list of signing keys: a field is missing its value, there twice, or not one of kid, privateKey and signFrom")
	}
	if len(f.Keys) == 0 {
		return errors.New("there is no signing key in it")
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	var errs []error
	keys := make([]signingKey, 0, len(f.Keys))
	for i, e := range f.Keys {
		bad := func(what string) { errs = append(errs, fmt.Errorf("key %d: %s", i+1, what)) }
		if !idPattern.MatchString(e.ID) {
			bad("kid must be 1 to 64 letters, digits, - or _")
		}
		seed, err := base64.StdEncoding.DecodeString(e.PrivateKey)
		if err != nil || len(seed) != ed25519.SeedSize {
			bad("privateKey must be 32 bytes in base64")
			continue
		}
		if e.SignFrom.IsZero() {
			bad("signFrom is missing")
		}
		next := signingKey{id: e.ID, private: ed25519.NewKeyFromSeed(seed), signFrom: e.SignFrom, from: e.SignFrom}
		if i := slices.IndexFunc(k.keys, func(o signingKey) bool { return o.id == e.ID }); i >= 0 {
			if k.keys[i].signFrom.Equal(e.SignFrom) {
				next.from = k.keys[i].from
			}
		} else if ready := k.now().Add(k.hold); len(k.keys) > 0 && ready.After(next.from) {
			next.from = ready
		}
		for _, o := range keys {
			if o.id == next.id {
				bad("its kid is there twice")
			}
			if o.private.Equal(next.private) {
				bad("its privateKey is there twice")
			}
			if o.signFrom.Equal(next.signFrom) {
				bad("another key has the same signFrom: which one signs?")
			}
		}
		keys = append(keys, next)
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	slices.SortFunc(keys, func(a, b signingKey) int {
		return cmp.Or(a.from.Compare(b.from), a.signFrom.Compare(b.signFrom))
	})
	k.keys = keys
	return nil
}

// signer is the newest key whose time has come. Before any has, it is the first that will: an only key
// is good at once.
func (k *Keys) signer() (signingKey, bool) {
	now := k.now()
	k.mu.RLock()
	defer k.mu.RUnlock()
	if len(k.keys) == 0 {
		return signingKey{}, false
	}
	for _, key := range slices.Backward(k.keys) {
		if !key.from.After(now) {
			return key, true
		}
	}
	return k.keys[0], true
}

// Algorithms implements gateway.KeySource.
func (k *Keys) Algorithms() []string { return []string{gateway.AlgEdDSA} }

// VerificationKey implements gateway.KeySource.
func (k *Keys) VerificationKey(_ context.Context, kid string) (gateway.VerificationKey, error) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	for _, key := range k.keys {
		if key.id == kid {
			return gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: key.private.Public()}, nil
		}
	}
	return gateway.VerificationKey{}, errors.New("signin: no such signing key")
}

var _ gateway.KeySource = (*Keys)(nil)
