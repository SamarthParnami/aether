// Package ownerrpc serves the RoomService RPC (gateway -> owner) over Connect, wrapping a
// roomruntime.Runtime. It is the owner side of 05-design-gateway.md's gateway↔owner RPC: a gateway
// resolves a room's owner via the coord directory and calls this server.
//
// Error mapping, in two kinds — never a silent wrong answer:
//
//   - FAILED_PRECONDITION: this node does not (or no longer) own the room. The gateway re-resolves
//     the directory and retries against the real owner.
//   - RESOURCE_EXHAUSTED: this node COULD own the room and is refusing it (draining, or at its room
//     cap). Re-resolving would be useless — the directory has nothing new to say — so the gateway
//     must try a different node instead. Kept distinct precisely because the recovery differs.
//   - UNAVAILABLE: the coordinator did not answer, so ownership is unknown. Transient and
//     retryable, as against INTERNAL, which asserts a bug.
package ownerrpc

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// Server adapts a roomruntime.Runtime to the generated RoomServiceHandler. Embedding the
// Unimplemented handler keeps it forward-compatible if the service gains RPCs.
type Server struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	rt *roomruntime.Runtime
}

// NewServer wraps rt as a RoomService handler.
func NewServer(rt *roomruntime.Runtime) *Server { return &Server{rt: rt} }

// routingError maps the errors that tell the gateway WHERE TO GO NEXT onto their Connect codes,
// returning nil for anything else (including nil). One function rather than the same switch in five
// handlers: the codes are a wire contract, and five copies is five chances for one to drift.
func routingError(err error) *connect.Error {
	switch {
	case errors.Is(err, roomruntime.ErrNotOwner):
		// Wrong node — the directory knows the right one.
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, roomruntime.ErrDraining), errors.Is(err, roomruntime.ErrAtCapacity):
		// Right node, refused. The directory would just send the caller back here.
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, roomruntime.ErrCoordUnavailable), errors.Is(err, logstore.ErrUnavailable):
		// A store did not answer: the coordinator (so ownership is unknown) or the log (so a write's
		// outcome is unknown until the log is re-read). UNAVAILABLE (transient, retryable), never
		// INTERNAL — clients and gRPC retry policy treat those differently, and INTERNAL asserts
		// "this is a bug" about what is usually a brownout that clears itself.
		return connect.NewError(connect.CodeUnavailable, err)
	case errors.Is(err, logstore.ErrCursorAhead):
		// The reader's cursor belongs to a log that is gone (a Subscribe; the room's ephemeral streams end
		// with it).
		return connect.NewError(connect.CodeOutOfRange, err)
	case errors.Is(err, roomruntime.ErrRemoved):
		// Whoever joins, reads or broadcasts was removed from the room. No other error may use this code: the gateway
		// closes the connection for good on it.
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, context.Canceled):
		// The caller gave up. Checked AFTER the unavailability cases on purpose: an adapter's own
		// timeout is wrapped as unavailability and must stay UNAVAILABLE.
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	}
	return nil
}

// Commit maps RoomService.Commit onto Runtime.Commit's outcomes: committed, duplicate, a not-owner
// failure the gateway re-resolves on, or a Nack INVALID for an event the log refuses as it is.
func (s *Server) Commit(
	ctx context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	m := req.Msg
	ev, applied, err := s.rt.Commit(ctx, m.GetRoomId(), m.GetClientId(), m.GetClientSeq(), m.GetBody(),
		roomruntime.FromParticipant(m.GetParticipantId()))
	if nack := refusedCommit(err, m); nack != nil {
		return nack, nil // a definite refusal (see limits.go)
	}
	if ce := routingError(err); ce != nil {
		return nil, ce
	}
	switch {
	case errors.Is(err, logstore.ErrConflict), errors.Is(err, logstore.ErrFenced):
		// Lost the conditional append, or the log says a newer owner has taken over (ErrFenced,
		// the same fact as a lost lease): re-resolve and retry.
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, logstore.ErrInvalidEvent):
		// The log refused this event as it is (ErrTooLarge among these): definite, nothing was
		// written, and the same commit will always be refused. Nack it INVALID, which the gateway
		// relays and the SDK treats as final. An RPC error here would reach the client as a
		// transient UNAVAILABLE Nack, and the SDK would resubmit it for ever.
		return connect.NewResponse(&aetherv1.CommitResponse{
			Outcome: &aetherv1.CommitResponse_Nack{Nack: &aetherv1.Nack{
				RoomId: m.GetRoomId(), ClientSeq: m.GetClientSeq(), Reason: aetherv1.NackReason_NACK_REASON_INVALID,
			}},
		}), nil
	case err != nil:
		return nil, connect.NewError(connect.CodeInternal, err)
	case applied:
		return connect.NewResponse(&aetherv1.CommitResponse{
			Outcome: &aetherv1.CommitResponse_Committed{Committed: ev},
		}), nil
	default:
		// Duplicate (dedup) — exactly-once no-op. The original Event still reaches the client via
		// its Subscribe replay; DuplicateAck just completes its in-flight commit.
		return connect.NewResponse(&aetherv1.CommitResponse{
			Outcome: &aetherv1.CommitResponse_Duplicate{Duplicate: &aetherv1.DuplicateAck{}},
		}), nil
	}
}

// GetSnapshot returns the room's current materialized state (for a fresh / deep-resume join), plus
// the requesting client's dedup mark taken from the same snapshot (see Runtime.Join / ForClient).
func (s *Server) GetSnapshot(
	ctx context.Context, req *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	who := req.Msg.GetParticipantId()
	mark := s.rt.LogMark(req.Msg.GetRoomId()) // before anything is read: see there
	opts := []roomruntime.JoinOption{roomruntime.ForClient(req.Msg.GetClientId()), roomruntime.ForParticipant(who)}
	if from := req.Msg.GetFromSeq(); from > 0 {
		head, ok, err := s.rt.Reaches(ctx, req.Msg.GetRoomId(), from)
		if ce := routingError(err); ce != nil {
			return nil, ce
		}
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		if ok && who != "" {
			if err := s.rt.Admits(ctx, req.Msg.GetRoomId(), who); err != nil {
				if ce := routingError(err); ce != nil {
					return nil, ce
				}
				return nil, connect.NewError(connect.CodeInternal, err)
			}
		}
		if ok {
			return connect.NewResponse(&aetherv1.GetSnapshotResponse{RoomSeq: head, LogMark: &mark}), nil // resume from it
		}
		opts = append(opts, roomruntime.CheckCopy(head))
	}
	joined, err := s.rt.Join(ctx, req.Msg.GetRoomId(), opts...)
	if ce := routingError(err); ce != nil {
		return nil, ce
	}
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	snap := joined.GetSnapshot()
	return connect.NewResponse(&aetherv1.GetSnapshotResponse{
		RoomSeq:       snap.GetRoomSeq(),
		State:         snap.GetState(),
		LastClientSeq: joined.GetLastClientSeq(),
		StartedOver:   req.Msg.GetFromSeq() > 0, // and not for room_seq to tell: it may have passed from_seq by now
		LogMark:       &mark,
	}), nil
}

// Subscribe streams a room's events (catch-up then live) by piping Runtime.Tail to the stream.
//
// With want_ready it first sends one SubscribeResponse{ready: true}, from inside Tail once the room
// is held, subscribed, and read from from_seq — never on a refusal or a failed first read. That
// first send also flushes the response headers, so the caller's Subscribe returns, and learns the
// subscription is real, even for a quiet room.
// Without want_ready (an older gateway) no marker is ever sent: such a gateway would forward its
// nil Event to the client and take room_seq 0 as its cursor.
func (s *Server) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest],
	stream *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	m := req.Msg
	err := s.rt.Tail(ctx, m.GetRoomId(), m.GetFromSeq(), func(ev *aetherv1.Event) error {
		return stream.Send(&aetherv1.SubscribeResponse{Event: ev})
	}, roomruntime.WithTailReady(func() error {
		// After the first read, not before Tail: a removal that this does not see yet is then an event that
		// the stream will carry, whatever cursor the client claims.
		if who := m.GetParticipantId(); who != "" {
			if err := s.rt.Admits(ctx, m.GetRoomId(), who); err != nil {
				return err
			}
		}
		if !m.GetWantReady() {
			return nil
		}
		return stream.Send(&aetherv1.SubscribeResponse{Ready: true})
	}), roomruntime.WithLogMark(m.LogMark))

	// A cancelled context means the client (or the server) is gone — a clean end, regardless of
	// whether the cancel surfaced from Tail's own select or as a stream.Send failure mid-disconnect.
	// Check ctx, not the error kind, so routine watcher churn isn't recorded as failed streams.
	if ctx.Err() != nil {
		return nil
	}
	if ce := routingError(err); ce != nil {
		return ce
	}
	if errors.Is(err, logstore.ErrTooOld) {
		// The events after the cursor are no longer kept: the gateway has the client take a snapshot.
		return connect.NewError(connect.CodeOutOfRange, err)
	}
	return err // a real mid-stream Send/read failure (or nil)
}

// Broadcast publishes an ephemeral to the room's subscribers (the best-effort tier). It returns an
// empty response on success; a not-owner failure is FAILED_PRECONDITION so the gateway re-resolves.
func (s *Server) Broadcast(
	ctx context.Context, req *connect.Request[aetherv1.BroadcastRequest],
) (*connect.Response[aetherv1.BroadcastResponse], error) {
	m := req.Msg
	err := s.rt.Broadcast(ctx, m.GetRoomId(), m.GetOriginClientId(), m.GetBody(), roomruntime.FromParticipant(m.GetParticipantId()))
	if ce := routingError(err); ce != nil {
		return nil, ce
	}
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&aetherv1.BroadcastResponse{}), nil
}

// SubscribeEphemeral streams a room's live ephemerals by piping Runtime.TailEphemeral to the
// stream. It mirrors Subscribe's disconnect handling: a cancelled context is a clean end (not a
// failed stream), and a not-owner is FAILED_PRECONDITION so the gateway re-resolves. There is no
// OUT_OF_RANGE path — the ephemeral tier has no history to fall off.
func (s *Server) SubscribeEphemeral(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeEphemeralRequest],
	stream *connect.ServerStream[aetherv1.SubscribeEphemeralResponse],
) error {
	err := s.rt.TailEphemeral(ctx, req.Msg.GetRoomId(), func(e *aetherv1.Ephemeral) error {
		return stream.Send(&aetherv1.SubscribeEphemeralResponse{Ephemeral: e})
	})

	if ctx.Err() != nil {
		return nil
	}
	if ce := routingError(err); ce != nil {
		return ce
	}
	return err
}

var _ aetherv1connect.RoomServiceHandler = (*Server)(nil)
