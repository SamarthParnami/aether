package signin

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// The lengths a secret may allow for a token. Shorter than MinTTL a token is spent before the class is
// open; longer than MaxTTL every server refuses it (gateway.DefaultMaxTokenLifetime).
const (
	MinTTL = 10 * time.Second
	MaxTTL = gateway.DefaultMaxTokenLifetime
)

// Entry is one secret in the list: whose it is, its hash and its limits.
type Entry struct {
	// ID names the secret. It is no secret itself: it is in every token the secret asked for, and in
	// logs and metrics.
	ID string `json:"id"`
	// Backend is whose secret it is. Two entries may have the same one.
	Backend string `json:"backend"`
	SHA256  string `json:"sha256"`
	// Roles it may ask for.
	Roles []string `json:"roles"`
	// Rooms it may open, by id; gateway.AllRooms for all.
	Rooms []string `json:"rooms"`
	// MaxTTLSeconds is the longest token it may ask for.
	MaxTTLSeconds int64 `json:"maxTtlSeconds"`
	// Leaked: refuse the secret and every token it asked for.
	Leaked bool `json:"leaked,omitempty"`
}

type listFile struct {
	Secrets []Entry `json:"secrets"`
}

// NewEntry makes a secret for a backend with the limits in e, whose ID and SHA256 it fills in. The
// secret is returned once and kept nowhere.
func NewEntry(e Entry) (secret string, _ Entry, err error) {
	secret = newSecret()
	sum := hashOf(secret)
	e.ID, e.SHA256 = strings.ToLower(randomBase62(12)), hex.EncodeToString(sum[:])
	if err := e.validate(); err != nil {
		return "", Entry{}, err
	}
	return secret, e, nil
}

var (
	idPattern      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	backendPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
)

// validate reports everything that is wrong with an entry. An error never repeats the hash, nor
// anything else that somebody may have pasted in its place.
func (e *Entry) validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if !idPattern.MatchString(e.ID) || strings.Contains(e.ID, secretPrefix) {
		bad("id must be 1 to 64 letters, digits, - or _, and not the secret itself")
	}
	if !backendPattern.MatchString(e.Backend) {
		bad("backend must be 1 to 63 lower-case letters, digits or -, and start with a letter or digit")
	}
	if strings.Contains(e.SHA256, secretPrefix) {
		bad("sha256 holds the secret itself: treat that secret as leaked, and make a new one")
	} else if _, err := parseHash(e.SHA256); err != nil {
		bad("sha256 must be 64 hex digits")
	}
	if len(e.Roles) == 0 {
		bad("roles must name at least one of student, tutor, admin")
	}
	for _, r := range e.Roles {
		if r == "" { // gateway.ParseRole reads it as student
			bad("roles has an empty entry")
		} else if _, err := gateway.ParseRole(r); err != nil {
			bad("roles: %q is not student, tutor or admin", r)
		}
	}
	if len(e.Rooms) == 0 {
		bad(`rooms must name at least one room, or "*" for all`)
	}
	for _, r := range e.Rooms {
		if r != gateway.AllRooms && !gateway.ValidRoomID(r) {
			bad("rooms: %q is not a room id", r)
		}
	}
	// Compared as seconds: a huge number would overflow a Duration.
	if e.MaxTTLSeconds < int64(MinTTL/time.Second) || e.MaxTTLSeconds > int64(MaxTTL/time.Second) {
		bad("maxTtlSeconds must be %d to %d", int64(MinTTL/time.Second), int64(MaxTTL/time.Second))
	}
	return errors.Join(errs...)
}

func parseHash(s string) (hash, error) {
	var h hash
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(h) {
		return h, errors.New("not a SHA-256 in hex")
	}
	return hash(b), nil
}

// parseList reads the whole list or refuses it: half a list would lock out the backends in the other
// half. A field it does not know is refused too, so that a misspelled "leaked" is not passed over.
func parseList(data []byte) ([]Entry, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var f listFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("not a list of secrets: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("not a list of secrets: there is something after it")
	}
	if f.Secrets == nil {
		return nil, errors.New(`not a list of secrets: no "secrets"`)
	}
	var errs []error
	for i := range f.Secrets {
		e := &f.Secrets[i]
		if err := e.validate(); err != nil {
			errs = append(errs, fmt.Errorf("secret %d: %w", i+1, err))
		}
		same := func(get func(*Entry) string) bool {
			return slices.ContainsFunc(f.Secrets[:i], func(o Entry) bool { return strings.EqualFold(get(&o), get(e)) })
		}
		if same(func(e *Entry) string { return e.ID }) {
			errs = append(errs, fmt.Errorf("secret %d: its id is there twice", i+1))
		}
		if same(func(e *Entry) string { return e.SHA256 }) {
			errs = append(errs, fmt.Errorf("secret %d: its sha256 is there twice", i+1))
		}
	}
	return f.Secrets, errors.Join(errs...)
}
