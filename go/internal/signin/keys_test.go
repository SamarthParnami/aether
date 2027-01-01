package signin

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
)

var start = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

// clock is a clock that only moves when the test says so.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newKey(from time.Time) Key {
	k := NewKey(start)
	k.SignFrom = from
	return k
}

func keyData(t *testing.T, keys ...Key) []byte {
	t.Helper()
	data, err := json.Marshal(keyFile{Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func loadKeys(t *testing.T, k *Keys, keys ...Key) {
	t.Helper()
	if err := k.Load(keyData(t, keys...)); err != nil {
		t.Fatal(err)
	}
}

func TestNewKeyTakesOverOnceEveryServerKnowsIt(t *testing.T) {
	a, b := NewKey(start), NewKey(start)
	if a.ID == b.ID || a.PrivateKey == b.PrivateKey {
		t.Fatal("two keys are the same")
	}
	if want := start.Add(15 * time.Minute); !a.SignFrom.Equal(want) {
		t.Fatalf("it signs from %v, want %v", a.SignFrom, want)
	}
	loadKeys(t, NewKeys(time.Now), a)
}

// Every server has the same file and comes to the same answer, whatever the order in it.
func TestWhichKeySigns(t *testing.T) {
	old, current, next := newKey(start.Add(-48*time.Hour)), newKey(start), newKey(start.Add(time.Hour))
	c := &clock{}
	for _, order := range [][]Key{{old, current, next}, {next, current, old}, {current, next, old}} {
		k := NewKeys(c.now)
		if _, ok := k.signer(); ok {
			t.Fatal("something signs without any key")
		}
		loadKeys(t, k, order...)
		for _, tc := range []struct {
			what string
			at   time.Duration
			want Key
		}{
			{"before any is due, the first that will be", -100 * time.Hour, old},
			{"before the second", -time.Second, old},
			{"from its very moment on", 0, current},
			{"until the next", time.Hour - time.Second, current},
			{"the next, by itself", time.Hour, next},
			{"and for good", 1000 * time.Hour, next},
		} {
			c.t = start.Add(tc.at)
			if got, ok := k.signer(); !ok || got.id != tc.want.ID {
				t.Errorf("%s: %s signs, want %s", tc.what, got.id, tc.want.ID)
			}
		}
	}
}

func TestEveryKeyInTheFileChecks(t *testing.T) {
	old, next := newKey(start), newKey(start.Add(time.Hour))
	k := NewKeys((&clock{start}).now)
	loadKeys(t, k, old, next)
	for _, key := range []Key{old, next} {
		seed, _ := base64.StdEncoding.DecodeString(key.PrivateKey)
		want := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
		got, err := k.VerificationKey(t.Context(), key.ID)
		if err != nil || got.Alg != gateway.AlgEdDSA || !bytes.Equal(got.Key.(ed25519.PublicKey), want) {
			t.Errorf("key %s: %v, %v", key.ID, got, err)
		}
	}
	loadKeys(t, k, next)
	for _, kid := range []string{old.ID, "", "other"} {
		if got, err := k.VerificationKey(t.Context(), kid); err == nil {
			t.Errorf("kid %q, which is not there, gives %v", kid, got)
		}
	}
}

func TestKeyFilesThatAreRefused(t *testing.T) {
	good, other := newKey(start), newKey(start.Add(time.Hour))
	change := func(k Key, f func(*Key)) Key { f(&k); return k }
	ok := string(keyData(t, good))
	k := NewKeys((&clock{start}).now)
	loadKeys(t, k, good)
	for name, tc := range map[string]struct{ data, want string }{
		"empty":            {"", "not a list of signing keys"},
		"cut in half":      {ok[:len(ok)/2], "not a list of signing keys"},
		"no key":           {`{"keys": []}`, "no signing key"},
		"a secrets list":   {`{"secrets": []}`, "not one of kid"},
		"no kid":           {string(keyData(t, change(good, func(k *Key) { k.ID = "" }))), "kid must be"},
		"half a key":       {string(keyData(t, change(good, func(k *Key) { k.PrivateKey = k.PrivateKey[:20] }))), "privateKey must be"},
		"a longer key":     {string(keyData(t, change(good, func(k *Key) { k.PrivateKey = base64.StdEncoding.EncodeToString(make([]byte, 64)) }))), "privateKey must be"},
		"no signFrom":      {strings.Replace(ok, `"signFrom"`, `"signfrom2"`, 1), "not one of kid"},
		"a key as a field": {strings.Replace(ok, `"kid"`, `"`+good.PrivateKey+`"`, 1), "not one of kid"},
		"a key as a time":  {strings.Replace(ok, `"signFrom":"`, `"signFrom":"`+good.PrivateKey, 1), "not one of kid"},
		"just a key":       {good.PrivateKey, "no JSON"},
		"signFrom twice":   {strings.Replace(ok, `"kid"`, `"signFrom":"2020-01-01T00:00:00Z","kid"`, 1), "there twice"},
		"signFrom zero":    {string(keyData(t, change(good, func(k *Key) { k.SignFrom = time.Time{} }))), "signFrom is missing"},
		"kid twice":        {string(keyData(t, good, change(other, func(k *Key) { k.ID = good.ID }))), "kid is there twice"},
		"key twice":        {string(keyData(t, good, change(other, func(k *Key) { k.PrivateKey = good.PrivateKey }))), "privateKey is there twice"},
		"same moment":      {string(keyData(t, good, change(other, func(k *Key) { k.SignFrom = good.SignFrom }))), "same signFrom"},
		"a key as signer":  {strings.Replace(ok, good.ID, good.PrivateKey, 1), "kid must be"},
	} {
		err := k.Load([]byte(tc.data))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q in it", name, err, tc.want)
		} else if strings.Contains(err.Error(), good.PrivateKey[:10]) {
			t.Errorf("%s: the error repeats the key", name)
		}
		if got, _ := k.signer(); got.id != good.ID {
			t.Errorf("%s: the good key is gone", name)
		}
	}
}
