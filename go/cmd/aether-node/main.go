// Command aether-node is one Aether node: the client WebSocket gateway and the room-runtime owner in
// one process (05-design-gateway.md §2). It is configured from the environment — see
// NODE-CONTRACT.md — and drains gracefully on SIGTERM.
//
//	aether-node -dev     # single node, in-memory store, dev auth, loopback listeners
//
// All wiring lives in internal/node so it is tested in-process; this file only hands it the
// process's arguments, environment and output.
package main

import (
	"os"

	"github.com/SamarthParnami/aether/go/internal/node"
)

func main() {
	os.Exit(node.Main(os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr))
}
