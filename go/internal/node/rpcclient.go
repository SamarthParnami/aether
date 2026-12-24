package node

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// newOwnerHTTPClient is the gateway→owner HTTP client: prior-knowledge HTTP/2 over cleartext (h2c),
// so every relayed room's streams to one owner multiplex over a handful of TCP connections instead
// of one each (see gateway.WithLocatorHTTPClient for why HTTP/1.1 does not scale here).
//
// Two bounds keep a dead or frozen owner from hanging the gateway:
//   - HTTP/2 PINGs on an idle connection, failing it when unanswered. Without them a Subscribe to an
//     owner behind a network split — or SIGSTOPped — waits on a socket that will never speak again,
//     and the client's room stays silently stale rather than going FROZEN and recovering. The ping
//     budget is a fraction of the lease TTL, so the relay notices about when the lease lapses.
//   - a per-call deadline on unary RPCs (Commit, GetSnapshot, Broadcast). Streams are exempt: a
//     Subscribe is meant to live for the whole class.
func newOwnerHTTPClient(leaseTTL, unaryTimeout time.Duration) *http.Client {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	ping := max(leaseTTL/3, 500*time.Millisecond)
	tr := &http.Transport{
		Protocols:   &protocols,
		DialContext: (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 15 * time.Second}).DialContext,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout:  ping,
			PingTimeout:      ping,
			WriteByteTimeout: ping,
		},
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{Transport: unaryDeadline{next: tr, timeout: unaryTimeout}}
}

// streamingProcedures are the RoomService RPCs exempt from the unary deadline.
var streamingProcedures = map[string]bool{
	aetherv1connect.RoomServiceSubscribeProcedure:          true,
	aetherv1connect.RoomServiceSubscribeEphemeralProcedure: true,
}

// unaryDeadline bounds every non-streaming request. The deadline stays armed until the response body
// is closed, because Connect reads the unary response after RoundTrip returns.
type unaryDeadline struct {
	next    http.RoundTripper
	timeout time.Duration
}

func (u unaryDeadline) RoundTrip(req *http.Request) (*http.Response, error) {
	if streamingProcedures[strings.TrimSuffix(req.URL.Path, "/")] {
		return u.next.RoundTrip(req)
	}
	ctx, cancel := context.WithTimeout(req.Context(), u.timeout)
	resp, err := u.next.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
