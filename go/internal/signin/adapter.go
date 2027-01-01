package signin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// ErrRefused is an Adapter's answer to somebody it does not let in. It never says what was presented.
var ErrRefused = errors.New("signin: refused")

// Caller is a backend that proved who it is, and the most it may get.
type Caller struct {
	Name string // the backend's name, such as "lesson-service"
	// Credential is the id of the secret it used. Every token it gets names it, so that they can be
	// refused together (Secrets.Revoked).
	Credential string
	Roles      []string      // roles it may ask for
	Rooms      []string      // rooms it may open; gateway.AllRooms for all
	MaxTTL     time.Duration // the longest token it may ask for
}

// Adapter decides who is asking, and the most they may get. An error means that nobody is let in; one
// that wraps ErrRefused, that asking again will not help.
type Adapter interface {
	Authenticate(ctx context.Context, r *http.Request) (Caller, error)
}

// Secrets is the list of secrets as this server last read it, and the Adapter that checks a request
// against it: `Authorization: Bearer aether_sk_…`.
type Secrets struct {
	mu     sync.RWMutex
	byHash map[hash]Caller // without the leaked ones
	// revoked holds a channel for each id that somebody asked about or that leaked: closed if it leaked.
	revoked map[string]chan struct{}
	// leaked is the hash behind each id that leaked while this server was running.
	leaked map[string]hash
}

// NewSecrets returns an empty list, which lets nobody in. Load fills it.
func NewSecrets() *Secrets {
	return &Secrets{revoked: map[string]chan struct{}{}, leaked: map[string]hash{}}
}

// Load replaces the list with the one in data. If data is not a good list, nothing changes.
func (s *Secrets) Load(data []byte) error {
	entries, err := parseList(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	byHash := make(map[hash]Caller, len(entries))
	for _, e := range entries {
		h, _ := parseHash(e.SHA256) // parseList checked it
		if before, ok := s.leaked[e.ID]; ok && before != h {
			// The tokens of the leaked secret carry this id, and they would be good again.
			return fmt.Errorf("the id %s belongs to a secret that leaked: give the new secret an entry of its own", e.ID)
		}
		if !e.Leaked {
			byHash[h] = Caller{
				Name: e.Backend, Credential: e.ID, Roles: e.Roles, Rooms: e.Rooms,
				MaxTTL: time.Duration(e.MaxTTLSeconds) * time.Second,
			}
		}
	}

	s.byHash = byHash
	for _, e := range entries {
		_, known := s.leaked[e.ID]
		switch {
		case e.Leaked && !known:
			ch, ok := s.revoked[e.ID]
			if !ok {
				ch = make(chan struct{})
				s.revoked[e.ID] = ch
			}
			close(ch)
			s.leaked[e.ID], _ = parseHash(e.SHA256)
		case !e.Leaked && known: // marked by mistake, and taken back
			delete(s.leaked, e.ID)
			delete(s.revoked, e.ID)
		}
	}
	// An id that leaked and is no longer in the list stays revoked for as long as this server runs.
	return nil
}

// Revoked returns a channel that is closed once the secret with this id has leaked. It works for an id
// that is not in the list as well: its tokens are good until they end, or until it comes back as leaked.
func (s *Secrets) Revoked(id string) <-chan struct{} {
	s.mu.RLock()
	ch, ok := s.revoked[id]
	s.mu.RUnlock()
	if ok {
		return ch
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ch, ok = s.revoked[id]; !ok {
		ch = make(chan struct{})
		s.revoked[id] = ch
	}
	return ch
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Authenticate implements Adapter. An unknown, a removed and a leaked secret get the same answer.
func (s *Secrets) Authenticate(_ context.Context, r *http.Request) (Caller, error) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return Caller{}, ErrRefused
	}
	scheme, secret, _ := strings.Cut(headers[0], " ")
	secret = strings.TrimSpace(secret)
	if !strings.EqualFold(scheme, "Bearer") || !wellFormed(secret) {
		return Caller{}, ErrRefused
	}
	s.mu.RLock()
	c, ok := s.byHash[hashOf(secret)]
	s.mu.RUnlock()
	if !ok {
		return Caller{}, ErrRefused
	}
	c.Roles, c.Rooms = slices.Clone(c.Roles), slices.Clone(c.Rooms)
	return c, nil
}

var _ Adapter = (*Secrets)(nil)
