package node

import (
	"crypto/rand"
	"encoding/hex"
)

// nodeIDSuffixLen is the number of hex characters processNodeID appends.
const nodeIDSuffixLen = 8

// processNodeID returns the id this process runs under: the configured name (AETHER_NODE_ID, else
// POD_NAME, else the hostname), "-", and 8 hex characters from crypto/rand, drawn once per start.
// For example "aether-node-7-3f9a0c1e".
//
// The suffix is what fences a restarted process from its predecessor. coord treats a Claim by the
// current holder as a renew that keeps the token, so a process that came back under the same name
// inside the lease TTL — a container restart keeps the pod's name and IP, a replacement pod in a
// StatefulSet keeps its name — would re-claim its predecessor's rooms with the SAME fencing token.
// If that predecessor was only frozen, not dead, it wakes up holding the same token as its
// successor, and nothing in the log can tell their writes apart (W16). With a fresh id per start,
// the successor is "another node": it waits for the old lease to lapse and claims with a higher
// token, which fences the predecessor's late writes.
//
// The full id is what the node registers in membership and claims leases under. Rows that earlier
// starts left behind are not leaked: a drained or lapsed membership row is deleted after the
// registry's retention (membership.DefaultRetention, 1h; DynamoDB's TTL deleter on the durable
// registry), and a lease row is per room, not per node, so it is simply taken over.
func processNodeID(configured string) string {
	var b [nodeIDSuffixLen / 2]byte
	// crypto/rand.Read never returns an error (Go 1.24+): it crashes the process instead, which
	// is the right answer for a node that cannot get randomness.
	_, _ = rand.Read(b[:])
	return configured + "-" + hex.EncodeToString(b[:])
}
