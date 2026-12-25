package chaostest

import (
	"sync"
	"time"
)

// Profile is a scenario's live fault profile: one value every wrapper reads on every call, so a
// scenario turns faults on and off over (fake) time by swapping sections of it — and Heal turns all
// of them off at once before the convergence phase.
type Profile struct {
	mu     sync.Mutex
	log    LogFaults
	coord  CoordFaults
	net    NetFaults
	fanout FanoutFaults
}

// LogFaults is the shared fault profile for every node's view of the durable log. Only fast faults:
// see the package doc for why a Log never sleeps.
type LogFaults struct {
	ThrottleProb  float64 // Append/Read fails with ErrThrottled before touching the store
	AmbiguousProb float64 // Append LANDS, then reports ErrAmbiguous (a timeout after commit)
	// AmbiguousLostProb: Append does NOT land, yet reports the same ErrAmbiguous (a timeout before
	// the store saw it) — the writer cannot tell the two apart and must read the log to find out.
	AmbiguousLostProb float64
	RefuseWrites      bool    // every Append fails with ErrRefused (store read-only / quorum lost)
	ReadErrProb       float64 // Read fails with ErrThrottled
}

// NetFaults is the per-call fault profile of Net. Probabilities apply independently per RPC.
type NetFaults struct {
	DropRequest  float64       // the request never reaches the server
	DropResponse float64       // unary: the server ran the call, the reply is lost
	Duplicate    float64       // unary: the server runs the call twice (a retried request)
	Delay        float64       // the request (and, independently, a unary reply) is delayed
	MaxDelay     time.Duration // upper bound of one delay
	CutStream    float64       // a stream is reset at a random point within StreamLife
	StreamLife   time.Duration
}

// FanoutFaults is the shared fault profile of the fan-out buses (the stand-in for Redis).
type FanoutFaults struct {
	Down     bool          // every publish is lost
	DropProb float64       // one delivery is lost
	DupProb  float64       // one delivery happens twice
	Delay    float64       // one delivery is delayed (so deliveries reorder)
	MaxDelay time.Duration // upper bound of one delay
}

// NewProfile returns a fault-free profile.
func NewProfile() *Profile { return &Profile{} }

// Log returns the current log faults.
func (p *Profile) Log() LogFaults { p.mu.Lock(); defer p.mu.Unlock(); return p.log }

// Coord returns the current coordinator faults.
func (p *Profile) Coord() CoordFaults { p.mu.Lock(); defer p.mu.Unlock(); return p.coord }

// Net returns the current network faults.
func (p *Profile) Net() NetFaults { p.mu.Lock(); defer p.mu.Unlock(); return p.net }

// Fanout returns the current fan-out faults.
func (p *Profile) Fanout() FanoutFaults { p.mu.Lock(); defer p.mu.Unlock(); return p.fanout }

// SetLog replaces the log faults.
func (p *Profile) SetLog(f LogFaults) { p.mu.Lock(); p.log = f; p.mu.Unlock() }

// SetCoord replaces the coordinator faults.
func (p *Profile) SetCoord(f CoordFaults) { p.mu.Lock(); p.coord = f; p.mu.Unlock() }

// SetNet replaces the network faults.
func (p *Profile) SetNet(f NetFaults) { p.mu.Lock(); p.net = f; p.mu.Unlock() }

// SetFanout replaces the fan-out faults.
func (p *Profile) SetFanout(f FanoutFaults) { p.mu.Lock(); p.fanout = f; p.mu.Unlock() }

// UpdateLog edits the log faults in place.
func (p *Profile) UpdateLog(fn func(*LogFaults)) { p.mu.Lock(); fn(&p.log); p.mu.Unlock() }

// UpdateCoord edits the coordinator faults in place.
func (p *Profile) UpdateCoord(fn func(*CoordFaults)) { p.mu.Lock(); fn(&p.coord); p.mu.Unlock() }

// UpdateNet edits the network faults in place.
func (p *Profile) UpdateNet(fn func(*NetFaults)) { p.mu.Lock(); fn(&p.net); p.mu.Unlock() }

// UpdateFanout edits the fan-out faults in place.
func (p *Profile) UpdateFanout(fn func(*FanoutFaults)) { p.mu.Lock(); fn(&p.fanout); p.mu.Unlock() }

// Heal turns every fault off.
func (p *Profile) Heal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.log, p.coord, p.net, p.fanout = LogFaults{}, CoordFaults{}, NetFaults{}, FanoutFaults{}
}
