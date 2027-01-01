package signin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"

	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// Where a backend asks for a token for a person, and where for one of its own (for gateway.PathCommit).
const (
	PathToken        = "/v1/token"
	PathServiceToken = "/v1/service-token"
)

const (
	issuer      = "aether" // who signs, and for whom: Aether itself, both times
	secretClaim = "secret" // the id of the secret that asked for the token

	// DefaultTTL is how long a token lasts if the backend does not say, unless its secret allows less. The
	// SDKs get the next one without a reconnect, so a short one costs little. Somebody whom a backend stops
	// signing in is out when theirs ends.
	DefaultTTL = 15 * time.Minute

	// ServiceTTL is how long a backend's own token lasts, unless its secret allows less. The secret itself
	// is sent only to get one.
	ServiceTTL = 5 * time.Minute

	maxIDBytes   = 256 // what gateway.JWTAuthenticator accepts
	maxRooms     = 50
	maxBodyBytes = 32 << 10
)

// The codes of a refusal. They are part of the contract with the SDKs: add to them, never change one.
const (
	CodeSecretRefused  = "SECRET_REFUSED"  // 401: no secret, or one that is unknown, removed or leaked
	CodeNotAllowed     = "NOT_ALLOWED"     // 403: more than this secret may ask for
	CodeInvalidRequest = "INVALID_REQUEST" // 400: this can never work, whoever asks
	CodeUnavailable    = "UNAVAILABLE"     // 503: not now; ask again
	codeOK             = "OK"              // for the Asked hook only
)

// Tokens makes the tokens that apps connect with, and checks them when they do. It is the handler of
// PathToken and the gateway's Authenticator.
type Tokens struct {
	adapter Adapter
	secrets *Secrets
	keys    *Keys
	check   *gateway.JWTAuthenticator
	now     func() time.Time
	asked   func(c Caller, code string)
}

// NewTokens signs with keys for whoever is in the list of secrets. asked, if not nil, hears of every
// request: who asked (the zero Caller for a secret that was refused) and the code of the answer, "OK"
// for a token. It runs on the request's goroutine.
func NewTokens(secrets *Secrets, keys *Keys, now func() time.Time, asked func(c Caller, code string)) (*Tokens, error) {
	check, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: issuer, Audience: issuer, Keys: keys, Now: now,
		MaxLifetime: MaxTTL, CredentialClaim: secretClaim,
	})
	if err != nil {
		return nil, err
	}
	if asked == nil {
		asked = func(Caller, string) {}
	}
	return &Tokens{adapter: secrets, secrets: secrets, keys: keys, check: check, now: now, asked: asked}, nil
}

// Authenticate implements gateway.Authenticator: it checks a token as the gateway does, and that the
// secret behind it has not leaked. The connection ends if it leaks later.
func (t *Tokens) Authenticate(ctx context.Context, r *http.Request) (gateway.Principal, error) {
	return t.unlessLeaked(t.check.Authenticate(ctx, r))
}

// Verify implements gateway.TokenVerifier: a new token on an open connection is held to the same.
func (t *Tokens) Verify(ctx context.Context, token string) (gateway.Principal, error) {
	return t.unlessLeaked(t.check.Verify(ctx, token))
}

func (t *Tokens) unlessLeaked(p gateway.Principal, err error) (gateway.Principal, error) {
	if err != nil {
		return gateway.Principal{}, err
	}
	p.Revoked = t.secrets.Revoked(p.Credential)
	if isClosed(p.Revoked) {
		return gateway.Principal{}, fmt.Errorf("%w: the secret behind the token has leaked", gateway.ErrUnauthenticated)
	}
	return p, nil
}

// tokenRequest is who a token is for, and what it opens.
type tokenRequest struct {
	ParticipantID string   `json:"participantId"`
	Name          string   `json:"name"`
	Role          string   `json:"role"`
	Rooms         []string `json:"rooms"`
	TTLSeconds    *int64   `json:"ttlSeconds"`
}

type tokenAnswer struct {
	Token            string `json:"token"`
	ExpiresInSeconds int64  `json:"expiresInSeconds"`
}

// refusal is the body of every answer that is not a token.
type refusal struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"` // for people; it may change
}

func invalid(format string, args ...any) *refusal {
	return &refusal{http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf(format, args...)}
}

func notAllowed(format string, args ...any) *refusal {
	return &refusal{http.StatusForbidden, CodeNotAllowed, fmt.Sprintf(format, args...)}
}

// ServeHTTP answers POST /v1/token. It looks at the secret first: somebody without one learns nothing
// about the rest.
func (t *Tokens) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.answer(w, r, t.forPerson)
}

// ServeService answers POST /v1/service-token: a token for the backend itself, in the rooms it names and
// with the highest role that its secret may ask for. It gives a backend nothing new, as it could sign
// somebody in with as much.
func (t *Tokens) ServeService(w http.ResponseWriter, r *http.Request) {
	t.answer(w, r, t.forBackend)
}

// issueFunc reads the body of a request, and returns the token that it asks for.
type issueFunc func(Caller, []byte) (tokenAnswer, *refusal)

func (t *Tokens) answer(w http.ResponseWriter, r *http.Request, issue issueFunc) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	caller, answer, no := t.serve(w, r, issue)
	code, status, body := codeOK, http.StatusOK, any(answer)
	if no != nil {
		code, status, body = no.Code, no.status, no
	}
	t.asked(caller, code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (t *Tokens) serve(w http.ResponseWriter, r *http.Request, issue issueFunc) (Caller, tokenAnswer, *refusal) {
	caller, err := t.adapter.Authenticate(r.Context(), r)
	switch {
	case errors.Is(err, ErrRefused):
		w.Header().Set("WWW-Authenticate", "Bearer")
		return Caller{}, tokenAnswer{}, &refusal{
			http.StatusUnauthorized, CodeSecretRefused,
			"send a secret that is in use, as `Authorization: Bearer aether_sk_…`",
		}
	case err != nil:
		return Caller{}, tokenAnswer{}, &refusal{http.StatusServiceUnavailable, CodeUnavailable, "cannot check who is asking"}
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		return caller, tokenAnswer{}, invalid("the body is cut short, or over %d bytes", maxBodyBytes)
	}
	answer, no := issue(caller, data)
	return caller, answer, no
}

func (t *Tokens) forPerson(caller Caller, data []byte) (tokenAnswer, *refusal) {
	var ask tokenRequest
	if err := strictJSON(data, &ask, "participantId", "name", "role", "rooms", "ttlSeconds"); err != nil {
		return tokenAnswer{}, invalid("the body must be a JSON object with participantId, name, role, rooms and ttlSeconds: %v", err)
	}
	ttl, no := checkAsk(caller, &ask)
	if no != nil {
		return tokenAnswer{}, no
	}
	return t.issue(caller, ask, ttl)
}

func (t *Tokens) forBackend(caller Caller, data []byte) (tokenAnswer, *refusal) {
	var ask struct {
		Rooms []string `json:"rooms"`
	}
	if err := strictJSON(data, &ask, "rooms"); err != nil {
		return tokenAnswer{}, invalid("the body must be a JSON object with rooms: %v", err)
	}
	role := gateway.RoleTutor
	switch {
	case slices.Contains(caller.Roles, gateway.RoleAdmin):
		role = gateway.RoleAdmin
	case !slices.Contains(caller.Roles, gateway.RoleTutor):
		return tokenAnswer{}, notAllowed("this secret may sign in students only, so its backend has no say in a room")
	case slices.Contains(ask.Rooms, gateway.AllRooms):
		return tokenAnswer{}, notAllowed("every room takes a secret that may ask for the role admin: name the rooms")
	}
	if no := checkRooms(caller, role, ask.Rooms); no != nil {
		return tokenAnswer{}, no
	}
	return t.issue(caller, tokenRequest{
		ParticipantID: gateway.ServicePrefix + caller.Name, Role: role, Rooms: ask.Rooms,
	}, min(ServiceTTL, caller.MaxTTL))
}

// checkAsk returns how long the token is to last, or why there is none.
func checkAsk(c Caller, ask *tokenRequest) (ttl time.Duration, no *refusal) {
	id := ask.ParticipantID
	switch {
	case id == "":
		return 0, invalid("participantId is missing")
	case len(id) > maxIDBytes:
		return 0, invalid("participantId is over %d bytes", maxIDBytes)
	case !plainID(id):
		return 0, invalid("participantId has a character in it that nobody can see, broken text, or a space at one end")
	case len(id) >= len(gateway.ServicePrefix) && strings.EqualFold(id[:len(gateway.ServicePrefix)], gateway.ServicePrefix):
		return 0, invalid("participantId starts with %q, which is for backends", gateway.ServicePrefix)
	case ask.Role == "": // gateway.ParseRole would read it as student
		return 0, invalid("role is missing")
	}
	if _, err := gateway.ParseRole(ask.Role); err != nil {
		return 0, invalid("role must be student, tutor or admin")
	}
	if !slices.Contains(c.Roles, ask.Role) {
		return 0, notAllowed("this secret may not ask for the role %s", ask.Role)
	}
	if no := checkRooms(c, ask.Role, ask.Rooms); no != nil {
		return 0, no
	}
	if ask.TTLSeconds == nil {
		return min(DefaultTTL, c.MaxTTL), nil
	}
	// Compared as seconds: a huge number would overflow a Duration.
	s := *ask.TTLSeconds
	switch {
	case s < int64(MinTTL/time.Second):
		return 0, invalid("ttlSeconds must be at least %d", int64(MinTTL/time.Second))
	case s > int64(c.MaxTTL/time.Second):
		return 0, notAllowed("this secret may ask for %d seconds at most", int64(c.MaxTTL/time.Second))
	}
	return time.Duration(s) * time.Second, nil
}

// checkRooms returns why there is no token for these rooms in this role, or nil.
func checkRooms(c Caller, role string, rooms []string) *refusal {
	switch {
	case len(rooms) == 0:
		return invalid("rooms is empty: the token would open nothing")
	case len(rooms) > maxRooms:
		return invalid("rooms has over %d entries", maxRooms)
	}
	for _, room := range rooms {
		switch {
		case room == gateway.AllRooms:
			if role != gateway.RoleAdmin {
				return invalid(`rooms has "*", which only an admin can have`)
			}
			if !slices.Contains(c.Rooms, gateway.AllRooms) {
				return notAllowed("this secret may not ask for every room")
			}
		case !gateway.ValidRoomID(room):
			return invalid("rooms has an entry that is not a room id: %.40q", room)
		case !slices.Contains(c.Rooms, gateway.AllRooms) && !slices.Contains(c.Rooms, room):
			return notAllowed("this secret may not ask for the room %q", room)
		}
	}
	return nil
}

// plainID: two different ids must never become the same one on the way (broken text turns into
// U+FFFD), nor look the same to a person.
func plainID(id string) bool {
	return utf8.ValidString(id) && strings.TrimSpace(id) == id && !strings.ContainsFunc(id, gateway.Hidden)
}

// issue signs the token. It ends up to a tenth early, at random: a class that signed in together must
// not come back together for the next one.
func (t *Tokens) issue(c Caller, ask tokenRequest, ttl time.Duration) (tokenAnswer, *refusal) {
	key, ok := t.keys.signer()
	if !ok {
		return tokenAnswer{}, &refusal{http.StatusServiceUnavailable, CodeUnavailable, "no signing key"}
	}
	now := t.now()
	seconds := int64(ttl / time.Second)
	expires := now.Unix() + seconds - rand.Int64N(seconds/10+1)
	claims := jwt.MapClaims{
		"iss": issuer, "aud": issuer, "sub": ask.ParticipantID, "role": ask.Role, "rooms": ask.Rooms,
		"iat": now.Unix(), "exp": expires, secretClaim: c.Credential,
	}
	if ask.Name != "" {
		claims["name"] = ask.Name // the gateway strips control characters and cuts it to 256 bytes
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = key.id
	signed, err := token.SignedString(key.private)
	if err != nil {
		return tokenAnswer{}, &refusal{http.StatusServiceUnavailable, CodeUnavailable, "cannot sign"}
	}
	if len(signed) > gateway.MaxTokenBytes {
		return tokenAnswer{}, invalid("the token would be over %d bytes: ask for fewer rooms or a shorter name", gateway.MaxTokenBytes)
	}
	// Rounded down, so that an app never counts on a second it does not have.
	left := time.Unix(expires, 0).Sub(now) / time.Second
	return tokenAnswer{Token: signed, ExpiresInSeconds: int64(left)}, nil
}

var (
	_ gateway.Authenticator = (*Tokens)(nil)
	_ gateway.TokenVerifier = (*Tokens)(nil)
	_ http.Handler          = (*Tokens)(nil)
)
