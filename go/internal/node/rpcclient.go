package node

import (
	"net"
	"net/http"
	"time"
)

// newOwnerHTTPClient is the gateway→owner HTTP client: prior-knowledge HTTP/2 over cleartext (h2c),
// so every relayed room's streams to one owner multiplex over a handful of TCP connections instead
// of one each (see gateway.WithLocatorHTTPClient for why HTTP/1.1 does not scale here).
//
// It PINGs an idle connection and fails it when the ping goes unanswered. Without that, a Subscribe
// to an owner behind a network split — or SIGSTOPped — waits on a socket that will never speak
// again, and the client's room stays silently stale rather than going FROZEN and recovering. The
// ping budget is a fraction of the lease TTL, so the relay notices about when the lease lapses.
//
// Unary calls (Commit, GetSnapshot, Broadcast) are bounded one level up, by the locator's
// gateway.WithOwnerCallTimeout (AETHER_RPC_TIMEOUT) — not here, so there is exactly one bound.
func newOwnerHTTPClient(leaseTTL time.Duration) *http.Client {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	ping := max(leaseTTL/3, 500*time.Millisecond)
	return &http.Client{Transport: &http.Transport{
		Protocols:   &protocols,
		DialContext: (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 15 * time.Second}).DialContext,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout:  ping,
			PingTimeout:      ping,
			WriteByteTimeout: ping,
		},
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
	}}
}
