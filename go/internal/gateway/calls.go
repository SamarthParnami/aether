package gateway

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// PathCommit is where a backend writes one event to a room without joining it.
const PathCommit = "/v1/commit"

// ServicePrefix starts the id of a backend that acts for itself. Nobody can be signed in under such an id,
// so that a person is never mistaken for a backend.
const ServicePrefix = "service:"

// The codes of a refused call. They are part of the contract with the server SDKs: add to them, never
// change one. The token address has the same (package signin) and SECRET_REFUSED in place of the first.
const (
	CallTokenRefused   = "TOKEN_REFUSED"   // 401: no token, or one that has ended or was revoked: get a new one
	CallNotAllowed     = "NOT_ALLOWED"     // 403: not a backend's own token, or not for that room or event
	CallInvalidRequest = "INVALID_REQUEST" // 400: this can never work, whoever asks
	CallUnavailable    = "UNAVAILABLE"     // 503: not now; the same call again, with the same key, is safe
	callOK             = "OK"              // for the Observer only
)

const (
	// maxCallBytes holds the largest event (64 KiB), a third more of it as base64, and the rest.
	maxCallBytes = 128 << 10
	maxKeyBytes  = 256
	// callSession sets the client ids of calls apart from those of connections: a connection's session nonce
	// with the same text as a key must not share its writes' numbers.
	callSession = "call\x00"
)

// commitCall is the body of a call: {"roomId": …, "event": …, "idempotencyKey": …}.
type commitCall struct {
	room  string
	event *aetherv1.EventBody // in the body as protobuf writes it in JSON
	// key makes a repeat count once: for the same backend and room, whichever server takes it, until the room
	// has seen another thousand calls (roomcore.MaxCalls). Without one, every call counts.
	key string
}

type commitAnswer struct {
	// Repeated: a call with this key is in the room already, perhaps an earlier try of this one. Nothing
	// was written now.
	Repeated bool `json:"repeated"`
	// RoomSeq is the event's place in the room's log. Not there for a repeat.
	RoomSeq uint64 `json:"roomSeq,omitempty"`
}

type callRefusal struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"` // for people; it may change
}

// ServeCommit answers POST /v1/commit: one durable event from a backend, by the token it got for itself. It
// answers once the event is in the room's log, so it is the same as a write on a connection, without one.
//
// Each key is a client of its own to the owner, whose only write has the number 1. So the owner's ordinary
// dedup makes a repeat count once: on any server, after a failover, and after a restart.
func (s *Server) ServeCommit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	who, answer, no := s.commitOnce(w, r)
	code, status, body := callOK, http.StatusOK, any(answer)
	if no != nil {
		code, status, body = no.Code, no.status, no
	}
	if h := s.obs.Call; h != nil {
		h(strings.TrimPrefix(who.ID, ServicePrefix), code)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// commitOnce returns the zero Principal unless a backend's own token came with the call.
func (s *Server) commitOnce(w http.ResponseWriter, r *http.Request) (Principal, commitAnswer, *callRefusal) {
	who, no := s.backendOf(r)
	if no != nil {
		if no.status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		return Principal{}, commitAnswer{}, no
	}
	call, no := readCall(w, r)
	if no != nil {
		return who, commitAnswer{}, no
	}
	// For all of it, as the caller asks again by itself. And to its end, like a write on a connection, even if
	// the caller has gone: a write that is cut off on its way to the store may have got there or not, and the
	// owner then has to read the room again to know.
	limit := s.locator.callTimeout
	if limit <= 0 {
		limit = DefaultOwnerCallTimeout
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), limit)
	defer cancel()
	switch err := s.authz.Authorize(ctx, who, call.room, ActionCommit, call.event); {
	case errors.Is(err, ErrForbidden):
		return who, commitAnswer{}, notForYou("this backend may not write that into the room %.40q, or there is nothing in it", call.room)
	case err != nil:
		return who, commitAnswer{}, notNow("cannot check what this backend may do")
	}
	commit := &aetherv1.CommitRequest{
		RoomId: call.room, ClientId: callClientID(s.secret, who.ID, cmp.Or(call.key, rand.Text())), ClientSeq: 1, Body: call.event,
	}
	var resp *connect.Response[aetherv1.CommitResponse]
	err := s.withOwner(ctx, call.room, rideOutGap, func(owner aetherv1connect.RoomServiceClient) (err error) {
		resp, err = owner.Commit(ctx, connect.NewRequest(commit))
		return err
	})
	if err != nil {
		return who, commitAnswer{}, notNow("the room did not confirm it: it may be in there all the same. With an idempotencyKey it is safe to send again")
	}
	switch o := resp.Msg.GetOutcome().(type) {
	case *aetherv1.CommitResponse_Committed:
		return who, commitAnswer{RoomSeq: o.Committed.GetRoomSeq()}, nil
	case *aetherv1.CommitResponse_Duplicate:
		return who, commitAnswer{Repeated: true}, nil
	default:
		switch reason := resp.Msg.GetNack().GetReason(); reason {
		case aetherv1.NackReason_NACK_REASON_INVALID:
			return who, commitAnswer{}, never("the room does not take this event: it may be too large")
		case aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED:
			return who, commitAnswer{}, notForYou("the room does not take this event from a backend")
		default:
			return who, commitAnswer{}, notNow("the room does not take it just now")
		}
	}
}

// callClientID is the client id of one call. The owner knows a call by its prefix (roomcore.MaxCalls).
func callClientID(secret []byte, backend, key string) string {
	return roomcore.CallPrefix + deriveClientID(secret, backend, callSession+key)
}

// backendOf returns the backend behind the token in the Authorization header. Unlike a browser's handshake,
// a call has no reason to carry it in its address.
func (s *Server) backendOf(r *http.Request) (Principal, *callRefusal) {
	refused := &callRefusal{http.StatusUnauthorized, CallTokenRefused, "send a token of your own that has not ended, as `Authorization: Bearer …`"}
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 || s.tokens == nil {
		return Principal{}, refused
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return Principal{}, refused
	}
	who, err := s.tokens.Verify(r.Context(), strings.TrimSpace(token))
	switch {
	case errors.Is(err, ErrUnauthenticated):
		return Principal{}, refused
	case err != nil:
		return Principal{}, notNow("cannot check who is asking")
	case !strings.HasPrefix(who.ID, ServicePrefix):
		return Principal{}, notForYou("this is a person's token: a backend asks for one of its own")
	}
	return who, nil
}

// readCall returns the call, or what is wrong with it. It is strict: a misspelled idempotencyKey must not
// pass for none.
func readCall(w http.ResponseWriter, r *http.Request) (commitCall, *callRefusal) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCallBytes))
	if err != nil {
		return commitCall{}, never("the body is cut short, or over %d bytes", maxCallBytes)
	}
	var fields map[string]json.RawMessage
	if noDuplicateKeys(data) != nil || json.Unmarshal(data, &fields) != nil {
		return commitCall{}, never("the body must be one JSON object, with each field once")
	}
	call := commitCall{event: &aetherv1.EventBody{}}
	for name, value := range fields {
		switch name {
		case "roomId":
			err = json.Unmarshal(value, &call.room)
		case "idempotencyKey":
			err = json.Unmarshal(value, &call.key)
		case "event":
			err = protojson.Unmarshal(value, call.event)
		default:
			return commitCall{}, never("the body has the field %.40q: it can have roomId, event and idempotencyKey", name)
		}
		if err != nil {
			return commitCall{}, never("%s is not what it should be", name) // not err: it could hold what was sent
		}
	}
	switch k := call.key; {
	case !ValidRoomID(call.room):
		return commitCall{}, never("roomId is missing, or is not a room id")
	case call.event.GetKind() == nil:
		return commitCall{}, never(`event needs one of the kinds of events in it, such as {"slideSet": {"deckId": "a", "slideIndex": 0}}`)
	case k == "" && fields["idempotencyKey"] != nil: // whoever sent it thinks that a repeat is safe
		return commitCall{}, never("idempotencyKey is there, and empty: give it a value, or leave it out")
	case len(k) > maxKeyBytes || strings.ContainsRune(k, utf8.RuneError): // two broken keys would become the same one
		return commitCall{}, never("idempotencyKey is over %d bytes, or broken text", maxKeyBytes)
	}
	return call, nil
}

func never(format string, args ...any) *callRefusal {
	return &callRefusal{http.StatusBadRequest, CallInvalidRequest, fmt.Sprintf(format, args...)}
}

func notForYou(format string, args ...any) *callRefusal {
	return &callRefusal{http.StatusForbidden, CallNotAllowed, fmt.Sprintf(format, args...)}
}

func notNow(message string) *callRefusal {
	return &callRefusal{http.StatusServiceUnavailable, CallUnavailable, message}
}
