package gateway

import (
	"context"
	"errors"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// TokenVerifier is what an Authenticator implements as well if an open connection may be handed a new
// token (aetherv1.Refresh). Verify must hold that token to everything the handshake would. An error
// that is not ErrUnauthenticated means that it could not decide. Joined tells the clients of a server
// whose Authenticator is none that there is nothing to refresh.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (Principal, error)
}

// handleRefresh answers a Refresh. In whatever room, a frame that came before it is decided by the old token
// and one that comes after it by the new (reign).
func (c *conn) handleRefresh(ctx context.Context, r *aetherv1.Refresh) {
	refusal := c.refresh(ctx, r.GetToken())
	if h := c.srv.obs.TokenRefresh; h != nil {
		h(refusal)
	}
	c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Refreshed{Refreshed: &aetherv1.Refreshed{
		TokenExpiresInSeconds: c.secondsLeft(),
		Refusal:               refusal,
	}}})
}

// refresh puts token in the place of the one this connection has, or says why not and changes nothing.
func (c *conn) refresh(ctx context.Context, token string) aetherv1.RefreshRefusal {
	if c.srv.tokens == nil {
		return aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN
	}
	if d := c.srv.locator.callTimeout; d > 0 { // as for an Authorizer: see authorizeAs
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	p, err := c.srv.tokens.Verify(ctx, token)
	if err != nil {
		c.srv.logWildcard("refresh", err)
		if errors.Is(err, ErrUnauthenticated) {
			return aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN
		}
		return aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNAVAILABLE
	}
	// The client_id, and with it every write that waits for its answer, belongs to the person.
	if p.ID != c.who().ID {
		return aetherv1.RefreshRefusal_REFRESH_REFUSAL_OTHER_PERSON
	}
	// A room is checked when it is joined, and its events then flow with no further check. So a token
	// that would not get them in may not keep them in either.
	checked := map[string]bool{}
	for {
		// The swap and the last look at the rooms are one step: see admit.
		c.mu.Lock()
		rooms := c.uncheckedLocked(checked)
		if len(rooms) == 0 {
			c.principal.Store(&p)
		}
		c.mu.Unlock()
		if len(rooms) == 0 {
			break
		}
		for _, room := range rooms {
			switch c.authorizeAs(ctx, p, room, ActionJoin, nil) {
			case "":
				checked[room] = true
			case codePermissionDenied:
				return aetherv1.RefreshRefusal_REFRESH_REFUSAL_NO_ACCESS
			default:
				return aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNAVAILABLE
			}
		}
	}
	select {
	case c.renewed <- struct{}{}:
	default: // closeWithCredential has yet to hear of the one before and will find this one, or it has ended
	}
	return aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNSPECIFIED
}

// secondsLeft is how long this connection's token still counts, rounded down but never to 0, which on the
// wire means something else: that the client has nothing to refresh.
func (c *conn) secondsLeft() uint32 {
	ends := c.who().ExpiresAt
	if c.srv.tokens == nil || ends.IsZero() {
		return 0
	}
	return uint32(max(1, int64(ends.Sub(c.srv.clock.Now())/time.Second))) //nolint:gosec // a token lasts days at most
}
