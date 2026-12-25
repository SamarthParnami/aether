package proclet

import (
	"fmt"
	"strings"
)

// PodNet is the pod network: a 1:1 map of 10.244.0.0/16 (what the API sees) onto 127.244.0.0/16
// (what the processes bind). Every pod needs its own IP because the manifests give every pod the
// same container ports; on Linux all of 127/8 is local, so each pod binds its own loopback
// address with no root. The API server refuses loopback addresses in EndpointSlices ("may not be
// in the loopback range"), so pod status carries the 10.244 twin and every consumer that dials an
// endpoint (the LB, the proclet's probes) maps it back with ToHost. Inside a pod, status.podIP
// resolves to the host side, so the node binds and advertises an address its peers can dial:
// exactly what a pod IP is in a real cluster, seen from inside the pod network.
type PodNet struct {
	API  string // "10.244"
	Host string // "127.244"
}

// DefaultPodNet is the map documented above.
var DefaultPodNet = PodNet{API: "10.244", Host: "127.244"}

// NodeCIDR is node index i's pod subnet as the API sees it.
func (n PodNet) NodeCIDR(i int) string { return fmt.Sprintf("%s.%d.0/24", n.API, i) }

// PodIP is pod h on node i, API side.
func (n PodNet) PodIP(i, h int) string { return fmt.Sprintf("%s.%d.%d", n.API, i, h) }

// HostIP is pod h on node i, host side.
func (n PodNet) HostIP(i, h int) string { return fmt.Sprintf("%s.%d.%d", n.Host, i, h) }

// ToHost maps an API-side pod IP to the address to dial. Other addresses pass through.
func (n PodNet) ToHost(ip string) string {
	if rest, ok := strings.CutPrefix(ip, n.API+"."); ok {
		return n.Host + "." + rest
	}
	return ip
}
