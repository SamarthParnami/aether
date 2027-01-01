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
	loadKeys(t, NewKeys(time.Now, 0), a)
}

// Every server has the same file and comes to the same answer, whatever the order in it.
func TestWhichKeySigns(t *testing.T) {
	old, current, next := newKey(start.Add(-48*time.Hour)), newKey(start), newKey(start.Add(time.Hour))
	c := &clock{}
	for _, order := range [][]Key{{old, current, next}, {next, current, old}, {current, next, old}} {
		k := NewKeys(c.now, 0)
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

// The file reaches the servers long after the key was made: the first one that reads it must not sign
// with a key that the others do not know.
func TestALateKeyWaitsUntilEveryServerKnowsIt(t *testing.T) {
	c := &clock{start}
	k := NewKeys(c.now, 5*time.Minute)
	old, late, soon := newKey(start.Add(-time.Hour)), newKey(start.Add(-time.Minute)), newKey(start.Add(time.Hour))
	signs := func(what string, at time.Duration, want Key) {
		t.Helper()
		c.t = start.Add(at)
		if got, _ := k.signer(); got.id != want.ID {
			t.Errorf("%s: %s signs, want %s", what, got.id, want.ID)
		}
	}
	loadKeys(t, k, old)
	loadKeys(t, k, old, late)
	signs("just learned", 0, old)
	if _, err := k.VerificationKey(t.Context(), late.ID); err != nil {
		t.Errorf("it has to check tokens from the start: %v", err)
	}
	c.t = start.Add(4 * time.Minute)
	loadKeys(t, k, old, late, soon) // another change of the file does not start the wait again
	signs("a moment before", 5*time.Minute-time.Second, old)
	signs("after the wait", 5*time.Minute, late)
	signs("a key that came in time", time.Hour-time.Second, late)
	signs("on its moment", time.Hour, soon)

	// The moment is moved by hand: that counts, but does not end a wait.
	sooner, soonest := soon, late
	sooner.SignFrom, soonest.SignFrom = start.Add(30*time.Minute), start.Add(-30*time.Second)
	c.t = start.Add(10 * time.Minute)
	loadKeys(t, k, old, late, sooner)
	signs("moved", 30*time.Minute, sooner)
	c.t = start
	moved := NewKeys(c.now, 5*time.Minute)
	loadKeys(t, moved, old)
	loadKeys(t, moved, old, late)
	loadKeys(t, moved, old, soonest)
	if got, _ := moved.signer(); got.id != old.ID {
		t.Errorf("moved while it waits: %s signs, want %s", got.id, old.ID)
	}

	// The old key was deleted too early, and is put back. It checks its tokens again, and never signs.
	c.t = start.Add(39 * time.Minute) // so that its wait ends long after the newer key began to sign
	loadKeys(t, k, sooner)
	loadKeys(t, k, old, sooner)
	signs("put back", 40*time.Minute, sooner)
	signs("put back, after the wait", 50*time.Minute, sooner)

	// Another key under a name that it knows is a new key all the same.
	sameName := newKey(late.SignFrom)
	sameName.ID = late.ID
	c.t = start.Add(50 * time.Minute)
	loadKeys(t, k, old, late)
	c.t = start.Add(55 * time.Minute)
	loadKeys(t, k, old, sameName)
	signs("another key under the same name", 59*time.Minute, old)
	signs("and after its wait", 60*time.Minute, sameName)

	// Two at once, both late: the newer one signs, wherever it is in the file.
	a, b := newKey(start.Add(31*time.Minute)), newKey(start.Add(32*time.Minute))
	for _, order := range [][]Key{{old, sooner, a, b}, {b, a, sooner, old}} {
		c.t = start.Add(50 * time.Minute)
		two := NewKeys(c.now, 5*time.Minute)
		loadKeys(t, two, old, sooner)
		loadKeys(t, two, order...)
		c.t = start.Add(time.Hour)
		if got, _ := two.signer(); got.id != b.ID {
			t.Errorf("two at once: %s signs, want %s", got.id, b.ID)
		}
	}

	// A key leaked, and another one is in its place: it is the only one, and signs at once.
	instead := newKey(start.Add(99 * time.Hour))
	loadKeys(t, k, instead)
	signs("in place of a leaked one", 30*time.Minute, instead)

	// A server that starts has the file as it is, and cannot tell what is new in it.
	fresh := NewKeys(c.now, 5*time.Minute)
	loadKeys(t, fresh, old, late)
	if got, _ := fresh.signer(); got.id != late.ID {
		t.Errorf("after a start: %s signs, want %s", got.id, late.ID)
	}
}

func TestEveryKeyInTheFileChecks(t *testing.T) {
	old, next := newKey(start), newKey(start.Add(time.Hour))
	k := NewKeys((&clock{start}).now, 0)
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
	k := NewKeys((&clock{start}).now, 0)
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
		"just a key":       {"x" + good.PrivateKey, "no JSON"},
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
