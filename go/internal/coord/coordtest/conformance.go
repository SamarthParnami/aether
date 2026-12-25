package coordtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// Run holds a Coordinator implementation to the contract written on coord.Coordinator. Every
// implementation — coord.Memory and the durable adapter alike — runs this same suite, so a
// behaviour the in-memory fake has and the real store lacks shows up as a failing case here
// rather than as a production incident.
//
// newCoordinator is called once per case. It may return a fresh coordinator every time or the
// same one every time: Run gives each case its own room namespace (a prefix on every room id,
// unique to this Run call and this process), so cases never see each other's rooms. One shared
// table per Run is therefore safe, including across -count=N iterations and packages sharing a
// store, and it is much cheaper than a table per case.
//
// Run assumes READ-YOUR-WRITES: a Current issued after a Claim, Renew or Release has returned
// sees its effect. A DynamoDB adapter gets that only from ConsistentRead. DynamoDB Local always
// serves consistent reads, so this suite cannot catch an adapter that forgets the flag; the
// adapter's own tests must pin it.
//
// Run cannot check requirement 1 on coord.Coordinator (every call is bounded): it has no way to
// stall the store. Each durable adapter needs its own stalled-endpoint test.
//
// Instants are whole milliseconds and start from a realistic wall-clock base. A durable store may
// keep expiry at millisecond resolution (aether-leases.expiry_ms) and may seed a room's first
// token from the claimant's clock, so the suite states the contract at the resolution and in the
// era a real store is held to.
func Run(t *testing.T, newCoordinator func(t *testing.T) coord.Coordinator) {
	t.Helper()
	run := fmt.Sprintf("ct-%s-%d", processNonce, runSeq.Add(1))
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.run(t, scoped{newCoordinator(t), fmt.Sprintf("%s-%02d/", run, i)})
		})
	}
	t.Run("PropertyAgainstModel", func(t *testing.T) {
		propertyAgainstModel(t, scoped{newCoordinator(t), run + "-prop/"})
	})
}

// processNonce and runSeq make every Run's room prefix unique: runSeq within this process,
// processNonce across processes that might share one table.
var (
	processNonce = func() string {
		var b [6]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(fmt.Sprintf("coordtest: crypto/rand: %v", err))
		}
		return hex.EncodeToString(b[:])
	}()
	runSeq atomic.Int64
)

// scoped puts one case's rooms under its own prefix. Leases carry no room id, so nothing comes
// back out to strip.
type scoped struct {
	inner  coord.Coordinator
	prefix string
}

func (s scoped) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	return s.inner.Claim(ctx, s.prefix+roomID, owner, addr, now, ttl)
}

func (s scoped) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	return s.inner.Renew(ctx, s.prefix+roomID, owner, now, ttl)
}

func (s scoped) Release(ctx context.Context, roomID, owner string) error {
	return s.inner.Release(ctx, s.prefix+roomID, owner)
}

func (s scoped) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	return s.inner.Current(ctx, s.prefix+roomID, now)
}

// base is the suite's t0: 2026-01-01T00:00:00Z, a whole millisecond in a plausible era.
var base = time.Unix(1_767_225_600, 0).UTC()

const (
	ttl   = 10 * time.Second
	room  = "room-1"
	ownA  = "node-a"
	ownB  = "node-b"
	addrA = "10.0.0.1:9090"
	addrB = "10.0.0.2:9090"
)

func at(d time.Duration) time.Time { return base.Add(d) }

var cases = []struct {
	name string
	run  func(t *testing.T, c coord.Coordinator)
}{
	{"ClaimFreeRoom", claimFreeRoom},
	{"ClaimIsRefusedWhileAnotherHoldsAnUnexpiredLease", claimRefusedWhileHeld},
	{"ClaimAtTheExactExpiryInstantIsATakeover", claimAtExpiryIsTakeover},
	{"ReclaimByTheHolderKeepsTokenAndReaffirmsAddr", reclaimKeepsToken},
	{"ReclaimAfterTheHoldersOwnLeaseLapsedIsATakeover", reclaimAfterLapseIsTakeover},
	{"TokenNeverDecreasesAcrossRelease", tokenMonotonicAcrossRelease},
	{"ReleaseFreesTheRoomImmediately", releaseFreesImmediately},
	{"ReleaseByANonHolderIsANoOp", releaseByNonHolderIsNoOp},
	{"ReleaseOfAnUnknownRoomIsANoOp", releaseUnknownIsNoOp},
	{"ReleaseIsIdempotent", releaseIsIdempotent},
	{"ZombieWakesAfterTakeoverAndCannotDisturbTheNewOwner", zombieCannotDisturb},
	{"ClockAheadTakeoverFencesTheOldHolder", clockAheadTakeover},
	{"ClockBehindClaimantWaitsOutTheLeaseByItsOwnClock", clockBehindClaimantWaits},
	{"HolderClockSteppingBackDoesNotShortenItsLease", holderClockStepsBack},
	{"DelayedRenewOrReclaimNeverShortensTheLease", delayedCallNeverShortens},
	{"FrozenHolderWakingAfterItsLeaseLapsedReclaimsUnderANewToken", frozenHolderReclaims},
	{"RenewExtendsTheHoldersLeaseAndKeepsAddr", renewExtends},
	{"RenewByANonHolderFails", renewByNonHolderFails},
	{"RenewAtOrAfterExpiryFails", renewAfterExpiryFails},
	{"RenewCannotTakeAFreeRoom", renewCannotTakeFreeRoom},
	{"CurrentHidesExpiredLeases", currentHidesExpired},
	{"RoomsAreIndependent", roomsAreIndependent},
	{"CancelledContextIsAnErrorNeverASilentSuccess", cancelledContext},
	{"ExpiredDeadlineIsAnErrorNeverASilentSuccess", expiredDeadline},
	{"RacingClaimersHaveExactlyOneWinner", racingClaimers},
	{"StaleHolderRacingATakeoverIsOrderedByTheStore", staleHolderRacesTakeover},
	{"AddrIsPublishedAtomicallyWithOwnership", addrPublishedAtomically},
}

// --- assertion helpers: every call must answer; ownership assertions sit on top ---------------

func mustClaim(
	t *testing.T, c coord.Coordinator, roomID, owner, addr string, now time.Time, d time.Duration,
) (coord.Lease, bool) {
	t.Helper()
	l, ok, err := c.Claim(context.Background(), roomID, owner, addr, now, d)
	if err != nil {
		t.Fatalf("Claim(%q, %q) at %s: unexpected error: %v", roomID, owner, now.Sub(base), err)
	}
	if !ok && l != (coord.Lease{}) {
		t.Fatalf("Claim(%q, %q) refused but returned a non-zero lease %+v", roomID, owner, l)
	}
	return l, ok
}

// mustRenew renews for the suite's ttl.
func mustRenew(t *testing.T, c coord.Coordinator, roomID, owner string, now time.Time) (coord.Lease, bool) {
	t.Helper()
	l, ok, err := c.Renew(context.Background(), roomID, owner, now, ttl)
	if err != nil {
		t.Fatalf("Renew(%q, %q) at %s: unexpected error: %v", roomID, owner, now.Sub(base), err)
	}
	if !ok && l != (coord.Lease{}) {
		t.Fatalf("Renew(%q, %q) refused but returned a non-zero lease %+v", roomID, owner, l)
	}
	return l, ok
}

func mustRelease(t *testing.T, c coord.Coordinator, roomID, owner string) {
	t.Helper()
	if err := c.Release(context.Background(), roomID, owner); err != nil {
		t.Fatalf("Release(%q, %q): unexpected error: %v", roomID, owner, err)
	}
}

func mustCurrent(t *testing.T, c coord.Coordinator, roomID string, now time.Time) (coord.Lease, bool) {
	t.Helper()
	l, ok, err := c.Current(context.Background(), roomID, now)
	if err != nil {
		t.Fatalf("Current(%q) at %s: unexpected error: %v", roomID, now.Sub(base), err)
	}
	if !ok && l != (coord.Lease{}) {
		t.Fatalf("Current(%q) reported no owner but returned a non-zero lease %+v", roomID, l)
	}
	return l, ok
}

// mustHold asserts Claim granted exactly the lease the contract promises: the named owner and
// addr, and an Expiry that is the CALLER's now plus the requested ttl (requirement 3 on
// coord.Coordinator) — never a store-side timestamp. Every caller grants for the suite's ttl.
func mustHold(t *testing.T, what string, l coord.Lease, ok bool, owner, addr string, now time.Time) {
	t.Helper()
	if !ok {
		t.Fatalf("%s: refused, want granted to %s", what, owner)
	}
	if l.Owner != owner || l.Addr != addr {
		t.Fatalf("%s: lease = %+v, want owner %q addr %q", what, l, owner, addr)
	}
	if want := now.Add(ttl); !l.Expiry.Equal(want) {
		t.Fatalf("%s: Expiry = %s, want the caller's now+ttl = %s", what, l.Expiry.Sub(base), want.Sub(base))
	}
	if l.Token == 0 {
		t.Fatalf("%s: granted lease has token 0, which is the zero lease's token", what)
	}
}

// mustBeCurrent asserts the directory names exactly want — the stored lease, verbatim.
func mustBeCurrent(t *testing.T, c coord.Coordinator, roomID string, now time.Time, want coord.Lease) {
	t.Helper()
	got, ok := mustCurrent(t, c, roomID, now)
	if !ok {
		t.Fatalf("Current(%q) at %s: no owner, want %+v", roomID, now.Sub(base), want)
	}
	if got.Owner != want.Owner || got.Addr != want.Addr || got.Token != want.Token || !got.Expiry.Equal(want.Expiry) {
		t.Fatalf("Current(%q) at %s = %+v, want %+v", roomID, now.Sub(base), got, want)
	}
}

func mustBeFree(t *testing.T, c coord.Coordinator, roomID string, now time.Time) {
	t.Helper()
	if got, ok := mustCurrent(t, c, roomID, now); ok {
		t.Fatalf("Current(%q) at %s = %+v, want no owner", roomID, now.Sub(base), got)
	}
}

// --- cases -------------------------------------------------------------------------------------

func claimFreeRoom(t *testing.T, c coord.Coordinator) {
	l, ok := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	mustHold(t, "first claim", l, ok, ownA, addrA, at(0))
	mustBeCurrent(t, c, room, at(0), l)
}

func claimRefusedWhileHeld(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	for _, d := range []time.Duration{0, 5 * time.Second, ttl - time.Millisecond} {
		if l, ok := mustClaim(t, c, room, ownB, addrB, at(d), ttl); ok {
			t.Fatalf("B claimed at +%s while A holds until +%s: %+v", d, ttl, l)
		}
	}
	// The refusals changed nothing: A still holds, at its own token, expiry and address.
	mustBeCurrent(t, c, room, at(ttl-time.Millisecond), a)
}

func claimAtExpiryIsTakeover(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	// A lease is live while now is BEFORE its expiry, so at the expiry instant it has lapsed.
	b, ok := mustClaim(t, c, room, ownB, addrB, at(ttl), ttl)
	mustHold(t, "takeover at the expiry instant", b, ok, ownB, addrB, at(ttl))
	if b.Token <= a.Token {
		t.Fatalf("takeover token %d did not increase past %d", b.Token, a.Token)
	}
	mustBeCurrent(t, c, room, at(ttl), b)
}

func reclaimKeepsToken(t *testing.T, c coord.Coordinator) {
	first, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	const moved = "10.0.0.9:9090" // the holder re-publishes a new address on its next serve
	again, ok := mustClaim(t, c, room, ownA, moved, at(5*time.Second), ttl)
	mustHold(t, "re-claim by the holder", again, ok, ownA, moved, at(5*time.Second))
	if again.Token != first.Token {
		t.Fatalf("re-claim by the holder changed the token %d -> %d; only a takeover may", first.Token, again.Token)
	}
	// Past the FIRST expiry: the re-claim extended the lease, it did not just answer yes.
	mustBeCurrent(t, c, room, at(ttl+time.Second), again)
}

func reclaimAfterLapseIsTakeover(t *testing.T, c coord.Coordinator) {
	first, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	// The same owner, but ownership lapsed in between: anyone could have written under a newer
	// token in that gap, so this is a fresh ownership and must be fenced like one.
	again, ok := mustClaim(t, c, room, ownA, addrA, at(ttl), ttl)
	mustHold(t, "re-claim after the holder's own lease lapsed", again, ok, ownA, addrA, at(ttl))
	if again.Token <= first.Token {
		t.Fatalf("re-claim after a lapse kept token %d (was %d); a lapse is a takeover", again.Token, first.Token)
	}
}

func tokenMonotonicAcrossRelease(t *testing.T, c coord.Coordinator) {
	var last uint64
	step := func(what, owner, addr string, now time.Time) {
		t.Helper()
		l, ok := mustClaim(t, c, room, owner, addr, now, ttl)
		mustHold(t, what, l, ok, owner, addr, now)
		if l.Token <= last {
			t.Fatalf("%s: token %d did not increase past %d — a release must not reset fencing", what, l.Token, last)
		}
		last = l.Token
		mustRelease(t, c, room, owner)
	}
	// Every claim lands well inside the previous holder's ttl, so only the release frees the room.
	// They all happen at the SAME instant, and the last at an earlier one (a claimant whose clock is
	// behind): an implementation must not get monotonic tokens from the passage of time — e.g. by
	// dropping the row on Release and re-deriving the token from the clock — only from the stored
	// token itself. The token is the room's fencing epoch; it has to rise per term, not per second.
	step("A claims", ownA, addrA, at(0))
	step("B claims after A released", ownB, addrB, at(0))
	step("A claims after B released", ownA, addrA, at(0))
	step("A re-claims its own released room", ownA, addrA, at(0))
	step("B, with a clock an hour behind, claims after A released", ownB, addrB, at(-time.Hour))
}

func releaseFreesImmediately(t *testing.T, c coord.Coordinator) {
	mustClaim(t, c, room, ownA, addrA, at(0), 100*time.Second)
	mustRelease(t, c, room, ownA)
	mustBeFree(t, c, room, at(time.Second))
	b, ok := mustClaim(t, c, room, ownB, addrB, at(time.Second), ttl)
	mustHold(t, "claim right after a release", b, ok, ownB, addrB, at(time.Second))
}

func releaseByNonHolderIsNoOp(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	mustRelease(t, c, room, ownB)
	mustBeCurrent(t, c, room, at(time.Second), a)
	if _, ok := mustClaim(t, c, room, ownB, addrB, at(time.Second), ttl); ok {
		t.Fatal("B's release of A's room let B claim it")
	}
}

func releaseUnknownIsNoOp(t *testing.T, c coord.Coordinator) {
	mustRelease(t, c, "never-claimed", ownA)
	mustBeFree(t, c, "never-claimed", at(0))
	// And releasing did not create anything a later claim trips over.
	l, ok := mustClaim(t, c, "never-claimed", ownB, addrB, at(0), ttl)
	mustHold(t, "claim after a release of an unknown room", l, ok, ownB, addrB, at(0))
}

func releaseIsIdempotent(t *testing.T, c coord.Coordinator) {
	mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	mustRelease(t, c, room, ownA)
	mustRelease(t, c, room, ownA)
	mustBeFree(t, c, room, at(time.Second))
	if l, ok := mustRenew(t, c, room, ownA, at(time.Second)); ok {
		t.Fatalf("Renew after Release resurrected the lease: %+v", l)
	}
	mustBeFree(t, c, room, at(time.Second))
}

// zombieCannotDisturb is the frozen process: A holds, stops (GC pause, SIGSTOP, partition) past
// its ttl, B takes over, and A wakes believing it still owns the room. Every call A makes must
// learn otherwise, and none may disturb B — a zombie's Release freeing B's room would hand the room
// to a third node while B is still writing.
func zombieCannotDisturb(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	b, ok := mustClaim(t, c, room, ownB, addrB, at(ttl+time.Second), ttl)
	mustHold(t, "takeover from the frozen holder", b, ok, ownB, addrB, at(ttl+time.Second))
	if b.Token <= a.Token {
		t.Fatalf("takeover token %d does not fence the zombie's %d", b.Token, a.Token)
	}

	wake := at(ttl + 2*time.Second)
	if l, ok := mustRenew(t, c, room, ownA, wake); ok {
		t.Fatalf("zombie renewed B's room: %+v", l)
	}
	if l, ok := mustClaim(t, c, room, ownA, addrA, wake, ttl); ok {
		t.Fatalf("zombie re-claimed B's unexpired room: %+v", l)
	}
	mustRelease(t, c, room, ownA)
	mustBeCurrent(t, c, room, wake, b)
}

// clockAheadTakeover is skew, not a pause: B's clock runs ahead of A's by more than the ttl, so by
// B's reckoning A's lease has lapsed while A — correctly by its own clock — still holds it. The
// lease cannot prevent that (the package doc says so; the conditional Append is the hard guard),
// but it must leave the hard guard something to work with: B's token is higher, and A learns it
// lost at its very next call instead of continuing to act as owner.
func clockAheadTakeover(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	bClock := at(2 * ttl)
	b, ok := mustClaim(t, c, room, ownB, addrB, bClock, ttl)
	mustHold(t, "takeover by a clock-ahead node", b, ok, ownB, addrB, bClock)
	if b.Token <= a.Token {
		t.Fatalf("skewed takeover token %d does not fence A's %d", b.Token, a.Token)
	}

	aClock := at(time.Second) // A is still inside its own lease by its own clock
	if l, ok := mustRenew(t, c, room, ownA, aClock); ok {
		t.Fatalf("A renewed after B took over: %+v", l)
	}
	if l, ok := mustClaim(t, c, room, ownA, addrA, aClock, ttl); ok {
		t.Fatalf("A re-claimed after B took over: %+v", l)
	}
	mustRelease(t, c, room, ownA)
	mustBeCurrent(t, c, room, bClock, b)
}

// clockBehindClaimantWaits is skew the other way: the claimant's clock runs BEHIND the holder's.
// A's lease has lapsed by A's clock, but B evaluates it against B's own now, so B keeps being
// refused until its own clock passes the stored expiry. Failover is delayed by the skew — never
// hastened into an overlap.
func clockBehindClaimantWaits(t *testing.T, c coord.Coordinator) {
	const behind = 3 * time.Second
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)

	// A third node whose clock is far AHEAD talks to the same store about another room first. The
	// store must not carry that caller's now over to B's request: there is no store clock, only
	// each caller's.
	mustClaim(t, c, "room-elsewhere", "node-c", "10.0.0.3:9090", at(10*ttl), ttl)

	// True time ttl+1s: A's lease lapsed a second ago, by A's clock. B's clock reads 3s less.
	if l, ok := mustClaim(t, c, room, ownB, addrB, at(ttl+time.Second-behind), ttl); ok {
		t.Fatalf("B, whose clock reads before A's expiry, took the room over: %+v", l)
	}
	// B's view of the directory agrees with B's refusal: by B's clock A still holds.
	mustBeCurrent(t, c, room, at(ttl+time.Second-behind), a)

	// Once B's own clock passes the expiry, the takeover goes through and fences A.
	bNow := at(ttl) // B's clock reaches A's expiry instant (true time ttl+3s)
	b, ok := mustClaim(t, c, room, ownB, addrB, bNow, ttl)
	mustHold(t, "takeover once the claimant's own clock passes the expiry", b, ok, ownB, addrB, bNow)
	if b.Token <= a.Token {
		t.Fatalf("takeover token %d does not fence A's %d", b.Token, a.Token)
	}
}

// holderClockStepsBack: the holder's clock steps backwards (an NTP correction) and it renews and
// re-claims with the earlier now. Both are granted, and each returns the caller's own now+ttl
// (requirement 3), so the holder never believes in its lease for longer than its own clock says.
// But neither shortens the stored lease: the store keeps the expiry A secured before its clock
// stepped, and the addr published with it. A node with a correct clock is refused until that
// expiry; its takeover then is fenced, and A learns it lost at its very next call.
func holderClockStepsBack(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)

	stepped := at(-time.Hour)
	r, ok := mustRenew(t, c, room, ownA, stepped)
	mustHold(t, "renew with a clock that stepped back an hour", r, ok, ownA, addrA, stepped)
	if r.Token != a.Token {
		t.Fatalf("renew changed the token %d -> %d", a.Token, r.Token)
	}
	mustBeCurrent(t, c, room, at(time.Second), a) // the renew did not shorten the lease

	// A re-claim from the stepped clock is granted too, under the addr the store already holds:
	// the store keeps the longer lease AND the addr that went with it.
	rc, ok := mustClaim(t, c, room, ownA, "10.0.0.9:9090", stepped.Add(time.Second), ttl)
	mustHold(t, "re-claim with a clock that stepped back an hour", rc, ok, ownA, addrA, stepped.Add(time.Second))
	if rc.Token != a.Token {
		t.Fatalf("re-claim changed the token %d -> %d", a.Token, rc.Token)
	}
	mustBeCurrent(t, c, room, at(time.Second), a)

	// B's clock is right: by it, A holds until the expiry A secured at at(0).
	for _, d := range []time.Duration{time.Second, ttl - time.Millisecond} {
		if l, ok := mustClaim(t, c, room, ownB, addrB, at(d), ttl); ok {
			t.Fatalf("B took over at +%s a lease A holds until +%s: %+v", d, ttl, l)
		}
	}
	b, ok := mustClaim(t, c, room, ownB, addrB, at(ttl), ttl)
	mustHold(t, "takeover once the lease the store kept lapses", b, ok, ownB, addrB, at(ttl))
	if b.Token <= a.Token {
		t.Fatalf("takeover token %d does not fence A's %d", b.Token, a.Token)
	}
	if l, ok := mustRenew(t, c, room, ownA, stepped.Add(2*time.Second)); ok {
		t.Fatalf("A renewed after B took over: %+v", l)
	}
	mustBeCurrent(t, c, room, at(ttl), b)
}

// delayedCallNeverShortens: the holder's own calls land out of order. A renew or re-claim stamped
// with an earlier now reaches the store after one stamped later (a request that stalled on the
// network, an SDK retry of it, two renewals in flight from a background loop). The late call is
// granted, with its own now+ttl as Expiry, but the store keeps the further lease and the addr that
// went with it: a live holder cannot lose its room before the term it last secured.
func delayedCallNeverShortens(t *testing.T, c coord.Coordinator) {
	const addrLate = "10.0.0.9:9090"
	for _, late := range []struct {
		name string
		call func(roomID string, now time.Time) (coord.Lease, bool)
	}{
		{"Renew", func(roomID string, now time.Time) (coord.Lease, bool) {
			return mustRenew(t, c, roomID, ownA, now)
		}},
		{"Reclaim", func(roomID string, now time.Time) (coord.Lease, bool) {
			return mustClaim(t, c, roomID, ownA, addrLate, now, ttl)
		}},
	} {
		for _, extend := range []struct {
			name string
			call func(roomID string, now time.Time) (coord.Lease, bool)
		}{
			{"AfterRenew", func(roomID string, now time.Time) (coord.Lease, bool) {
				return mustRenew(t, c, roomID, ownA, now)
			}},
			{"AfterReclaim", func(roomID string, now time.Time) (coord.Lease, bool) {
				return mustClaim(t, c, roomID, ownA, addrA, now, ttl)
			}},
		} {
			roomID := room + "-late" + late.name + extend.name
			a, _ := mustClaim(t, c, roomID, ownA, addrA, at(0), ttl)
			fresh, ok := extend.call(roomID, at(5*time.Second))
			mustHold(t, extend.name+" at +5s", fresh, ok, ownA, addrA, at(5*time.Second))

			// The call stamped +2s lands now, after the one stamped +5s.
			l, ok := late.call(roomID, at(2*time.Second))
			mustHold(t, late.name+" stamped +2s landing after "+extend.name+" at +5s", l, ok, ownA, addrA, at(2*time.Second))
			if l.Token != a.Token {
				t.Fatalf("%s: late %s changed the token %d -> %d", roomID, late.name, a.Token, l.Token)
			}

			// The store still holds A until +15s. At +12s (where the late call's own lease ends)
			// and just before +15s, B is refused.
			mustBeCurrent(t, c, roomID, at(12*time.Second), fresh)
			for _, d := range []time.Duration{12 * time.Second, 15*time.Second - time.Millisecond} {
				if got, ok := mustClaim(t, c, roomID, ownB, addrB, at(d), ttl); ok {
					t.Fatalf("%s: B took over at +%s a lease A holds until +15s, after a late %s: %+v", roomID, d, late.name, got)
				}
			}
			b, ok := mustClaim(t, c, roomID, ownB, addrB, at(15*time.Second), ttl)
			mustHold(t, roomID+": takeover at +15s", b, ok, ownB, addrB, at(15*time.Second))
			if b.Token <= a.Token {
				t.Fatalf("%s: takeover token %d does not fence A's %d", roomID, b.Token, a.Token)
			}
		}
	}
}

// frozenHolderReclaims is the freeze with NO successor: A pauses past its ttl, nobody else wants
// the room, and A wakes. Its renew must fail (the lease lapsed — anything could have happened in
// the gap), and getting the room back must be a takeover under a strictly higher token, so a write
// A had in flight from before the freeze carries a token the new incarnation of its own ownership
// fences out.
func frozenHolderReclaims(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	wake := at(3 * ttl)
	if l, ok := mustRenew(t, c, room, ownA, wake); ok {
		t.Fatalf("frozen holder renewed a lease that lapsed %s ago: %+v", 2*ttl, l)
	}
	again, ok := mustClaim(t, c, room, ownA, addrA, wake, ttl)
	mustHold(t, "re-claim after waking", again, ok, ownA, addrA, wake)
	if again.Token <= a.Token {
		t.Fatalf("re-claim after a freeze kept token %d (was %d); pre-freeze writes would not be fenced", again.Token, a.Token)
	}
}

func renewExtends(t *testing.T, c coord.Coordinator) {
	first, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	l, ok := mustRenew(t, c, room, ownA, at(5*time.Second))
	mustHold(t, "renew by the holder", l, ok, ownA, addrA, at(5*time.Second))
	if l.Token != first.Token {
		t.Fatalf("renew changed the token %d -> %d", first.Token, l.Token)
	}
	// Past the first expiry, A still holds — the renewal was written, not just acknowledged.
	mustBeCurrent(t, c, room, at(ttl+time.Second), l)
}

func renewByNonHolderFails(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	if l, ok := mustRenew(t, c, room, ownB, at(time.Second)); ok {
		t.Fatalf("B renewed A's lease: %+v", l)
	}
	mustBeCurrent(t, c, room, at(time.Second), a) // A's expiry untouched
}

func renewAfterExpiryFails(t *testing.T, c coord.Coordinator) {
	mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	for _, d := range []time.Duration{ttl, ttl + time.Second} {
		if l, ok := mustRenew(t, c, room, ownA, at(d)); ok {
			t.Fatalf("Renew at +%s (lease lapsed at +%s) succeeded: %+v", d, ttl, l)
		}
		mustBeFree(t, c, room, at(d))
	}
}

func renewCannotTakeFreeRoom(t *testing.T, c coord.Coordinator) {
	if l, ok := mustRenew(t, c, "never-claimed", ownA, at(0)); ok {
		t.Fatalf("Renew took a room nobody held: %+v", l)
	}
	mustBeFree(t, c, "never-claimed", at(0))

	mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	mustRelease(t, c, room, ownA)
	if l, ok := mustRenew(t, c, room, ownA, at(time.Second)); ok {
		t.Fatalf("Renew took a released room: %+v", l)
	}
	mustBeFree(t, c, room, at(time.Second))
}

func currentHidesExpired(t *testing.T, c coord.Coordinator) {
	mustBeFree(t, c, "never-claimed", at(0))
	a, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)
	mustBeCurrent(t, c, room, at(ttl-time.Millisecond), a)
	mustBeFree(t, c, room, at(ttl))
	mustBeFree(t, c, room, at(100*ttl))
}

func roomsAreIndependent(t *testing.T, c coord.Coordinator) {
	a, _ := mustClaim(t, c, "room-x", ownA, addrA, at(0), ttl)
	b, ok := mustClaim(t, c, "room-y", ownB, addrB, at(0), ttl)
	mustHold(t, "B claims a different room", b, ok, ownB, addrB, at(0))
	if _, ok := mustClaim(t, c, "room-y", ownA, addrA, at(time.Second), ttl); ok {
		t.Fatal("A claimed room-y, which B holds")
	}
	mustBeCurrent(t, c, "room-x", at(time.Second), a) // B's claim elsewhere did not touch room-x

	mustRelease(t, c, "room-x", ownA)
	mustBeFree(t, c, "room-x", at(time.Second))
	mustBeCurrent(t, c, "room-y", at(time.Second), b) // nor did A's release
}

// cancelledContext pins requirement 2: a cancelled ctx is an error, never a silent success — and
// the call it cancelled has no effect. The second half is what makes the first worth having: an
// adapter that wrote and THEN noticed the dead context would return an error for a call that
// landed, and the caller (who reads err as "outcome unknown") would be right but unlucky.
func cancelledContext(t *testing.T, c coord.Coordinator) {
	held, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)

	dead, cancel := context.WithCancel(context.Background())
	cancel()
	expectCtxErr(dead, t, c, context.Canceled, held)
}

func expiredDeadline(t *testing.T, c coord.Coordinator) {
	held, _ := mustClaim(t, c, room, ownA, addrA, at(0), ttl)

	dead, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	expectCtxErr(dead, t, c, context.DeadlineExceeded, held)
}

func expectCtxErr(dead context.Context, t *testing.T, c coord.Coordinator, want error, held coord.Lease) {
	t.Helper()
	check := func(method string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s with a dead context returned nil error — a silent success", method)
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s with a dead context returned %v, want an error wrapping %v", method, err, want)
		}
	}

	_, _, err := c.Claim(dead, "fresh-room", ownB, addrB, at(time.Second), ttl)
	check("Claim of a free room", err)
	_, _, err = c.Claim(dead, room, ownA, "10.0.0.9:9090", at(time.Second), ttl)
	check("Claim (re-claim by the holder)", err)
	_, _, err = c.Renew(dead, room, ownA, at(time.Second), ttl)
	check("Renew", err)
	check("Release", c.Release(dead, room, ownA))
	_, _, err = c.Current(dead, room, at(time.Second))
	check("Current", err)

	// None of the cancelled calls took effect.
	mustBeFree(t, c, "fresh-room", at(time.Second))
	mustBeCurrent(t, c, room, at(time.Second), held)
}

// racingClaimers is the core safety property under real concurrency: many nodes claim one room at
// the same instant and exactly one wins, round after round, with the token strictly increasing
// each time ownership changes hands. Each round starts exactly at the previous lease's expiry (or
// right after a release), so every round is a genuine takeover contest.
func racingClaimers(t *testing.T, c coord.Coordinator) {
	const (
		racers = 16
		rounds = 24
	)
	var last uint64
	now := at(0)
	for r := range rounds {
		var (
			wg      sync.WaitGroup
			winners atomic.Int32
			leases  [racers]coord.Lease
			grants  [racers]bool
			errs    [racers]error
		)
		start := make(chan struct{})
		for i := range racers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				owner := fmt.Sprintf("node-%02d", i)
				leases[i], grants[i], errs[i] = c.Claim(context.Background(), room, owner, owner+":9090", now, ttl)
				if grants[i] {
					winners.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("round %d: racer %d: unexpected error: %v", r, i, err)
			}
		}
		if n := winners.Load(); n != 1 {
			t.Fatalf("round %d: %d racers won the same room at the same instant, want exactly 1", r, n)
		}
		var win coord.Lease
		for i := range racers {
			if grants[i] {
				win = leases[i]
				mustHold(t, fmt.Sprintf("round %d winner", r), win, true, fmt.Sprintf("node-%02d", i),
					fmt.Sprintf("node-%02d:9090", i), now)
			} else if leases[i] != (coord.Lease{}) {
				t.Fatalf("round %d: racer %d lost but got a non-zero lease %+v", r, i, leases[i])
			}
		}
		if win.Token <= last {
			t.Fatalf("round %d: winner's token %d did not increase past %d", r, win.Token, last)
		}
		last = win.Token
		mustBeCurrent(t, c, room, now, win)

		// Alternate the two ways a room becomes free again: the lease lapsing, and a release.
		if r%2 == 0 {
			now = now.Add(ttl)
		} else {
			mustRelease(t, c, room, win.Owner)
			now = now.Add(time.Millisecond)
		}
	}
}

// staleHolderRacesTakeover pins requirement 4 on coord.Coordinator: each store write is one atomic
// check-and-set, decided by the store on the lease it holds when the write lands. Holder A froze
// and wakes 1 ms before its lease lapses by its own clock. It Renews, re-Claims or Releases at the
// same moment as B, whose clock is 1 ms ahead, so for B the lease has just lapsed and B takes over.
// The store must put the two calls in an order, and the outcome must be one of the two serial
// orders:
//
//   - Renew or re-Claim: exactly one of A and B is granted, and Current names the winner. If B
//     won, its token is above A's.
//   - Release: B is always granted (A's release either freed the room first or found B there and
//     did nothing), and Current names B.
//
// A get-then-put adapter fails this. A reads its own live lease, B takes over, and then A writes
// its lease back: both are granted, and the directory's token goes DOWN. A get-then-update Release
// wipes B's new lease the same way.
//
// How often the race window is hit depends on the implementation. Against a real store, the gap
// between a read and a write is a network round trip, so many rounds land in it. Against an
// in-process fake the gap is a few instructions, and catching a get-then-put relies on goroutine
// scheduling under -race (#67's mutants K1–K3 also yield inside the gap). Run this suite with -race.
func staleHolderRacesTakeover(t *testing.T, c coord.Coordinator) {
	const (
		rounds   = 300 // per operation
		parallel = 8   // rounds in flight at once, each on its own room
	)
	ops := []string{"renew", "reclaim", "release"}
	const addrA2 = "10.0.0.3:9090"
	stale, takeover := at(ttl-time.Millisecond), at(ttl)

	same := func(a, b coord.Lease) bool {
		return a.Owner == b.Owner && a.Addr == b.Addr && a.Token == b.Token && a.Expiry.Equal(b.Expiry)
	}
	grant := func(l coord.Lease, owner, addr string, now time.Time) bool {
		return l.Owner == owner && l.Addr == addr && l.Expiry.Equal(now.Add(ttl)) && l.Token != 0
	}
	round := func(op string, r int) error {
		ctx := context.Background()
		roomID := fmt.Sprintf("stale-%s-%d", op, r)
		a, ok, err := c.Claim(ctx, roomID, ownA, addrA, at(0), ttl)
		if err != nil {
			return fmt.Errorf("%s round %d: A's first claim: %w", op, r, err)
		}
		if !ok {
			return fmt.Errorf("%s round %d: A's first claim of a fresh room was refused", op, r)
		}

		var (
			aL, bL     coord.Lease
			aOK, bOK   bool
			aErr, bErr error
			wg         sync.WaitGroup
		)
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			switch op {
			case "renew":
				aL, aOK, aErr = c.Renew(ctx, roomID, ownA, stale, ttl)
			case "reclaim":
				aL, aOK, aErr = c.Claim(ctx, roomID, ownA, addrA2, stale, ttl)
			case "release":
				aErr = c.Release(ctx, roomID, ownA)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			bL, bOK, bErr = c.Claim(ctx, roomID, ownB, addrB, takeover, ttl)
		}()
		close(start)
		wg.Wait()
		if err := errors.Join(aErr, bErr); err != nil {
			return fmt.Errorf("%s round %d: unexpected error (A's call, then B's claim): %w", op, r, err)
		}
		cur, held, err := c.Current(ctx, roomID, takeover)
		if err != nil {
			return fmt.Errorf("%s round %d: Current: %w", op, r, err)
		}

		bWon := bOK && grant(bL, ownB, addrB, takeover) && bL.Token > a.Token && held && same(cur, bL)
		if op == "release" {
			if !bWon {
				return fmt.Errorf("release round %d: A's release disturbed B's takeover: B granted=%v %+v, "+
					"Current held=%v %+v (A's lease %+v)", r, bOK, bL, held, cur, a)
			}
			return nil
		}
		aAddr := addrA
		if op == "reclaim" {
			aAddr = addrA2
		}
		aWon := aOK && grant(aL, ownA, aAddr, stale) && aL.Token == a.Token && held && same(cur, aL)
		switch {
		case aOK == bOK:
			return fmt.Errorf("%s round %d: A granted=%v and B granted=%v, want exactly one: A %+v, B %+v, Current %+v",
				op, r, aOK, bOK, aL, bL, cur)
		case bOK && (!bWon || aL != (coord.Lease{})):
			return fmt.Errorf("%s round %d: B won %+v over A's lease %+v, but Current held=%v %+v (A got %+v)",
				op, r, bL, a, held, cur, aL)
		case aOK && (!aWon || bL != (coord.Lease{})):
			return fmt.Errorf("%s round %d: A won %+v, but Current held=%v %+v (B got %+v)", op, r, aL, held, cur, bL)
		}
		return nil
	}

	type job struct {
		op string
		r  int
	}
	jobs := make(chan job)
	errs := make(chan error, parallel)
	var wg sync.WaitGroup
	for range parallel {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if err := round(j.op, j.r); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
feed:
	for r := range rounds {
		for _, op := range ops {
			select {
			case jobs <- job{op, r}:
			case err := <-errs:
				errs <- err
				break feed
			}
		}
	}
	close(jobs)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// addrPublishedAtomically pins the Claim doc's promise that the directory never names an owner
// together with an address that owner did not publish. One writer hands the room from node to node,
// each takeover starting exactly at the previous lease's expiry and publishing an address derived
// from the new owner's id, while several readers poll Current at the writer's own now — so every
// takeover is a window they can observe, not just the ones a racing clock happens to leave open.
// Every lease a reader sees must pair an owner with that owner's address. An adapter that wrote
// owner and addr in two steps shows up as a lease naming one node with another's address.
func addrPublishedAtomically(t *testing.T, c coord.Coordinator) {
	const (
		readers    = 4
		takeovers  = 200
		checkpoint = 20 // every this many takeovers, the writer waits for a reader to see a lease
		step       = 5 * time.Millisecond
	)
	var (
		clock    atomic.Int64 // the writer's now, in ms past base
		seen     atomic.Int64 // held leases the readers observed
		alive    atomic.Int32 // readers still polling
		reads    atomic.Int64 // Current calls the readers completed
		ready    sync.WaitGroup
		done     = make(chan struct{})
		readerWG sync.WaitGroup
		readErr  = make(chan error, readers)
	)
	ready.Add(readers)
	alive.Store(readers)
	for range readers {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			defer alive.Add(-1)
			first := true
			for {
				select {
				case <-done:
					return
				default:
				}
				now := base.Add(time.Duration(clock.Load()) * time.Millisecond)
				l, ok, err := c.Current(context.Background(), room, now)
				reads.Add(1)
				if first {
					first = false
					ready.Done()
				}
				if err != nil {
					readErr <- fmt.Errorf("Current: %w", err)
					return
				}
				if ok {
					seen.Add(1)
					if !strings.HasPrefix(l.Addr, l.Owner+"@") {
						readErr <- fmt.Errorf("directory named owner %q with address %q, which it never published", l.Owner, l.Addr)
						return
					}
				}
			}
		}()
	}
	ready.Wait() // every reader is polling before the first takeover

	var (
		writeErr    error
		checkpoints int64
	)
	for i := range takeovers {
		owner := fmt.Sprintf("node-%d", i%4)
		now := base.Add(time.Duration(clock.Add(int64(step/time.Millisecond))) * time.Millisecond)
		l, ok, err := c.Claim(context.Background(), room, owner, fmt.Sprintf("%s@%d", owner, i), now, step)
		if err != nil {
			writeErr = fmt.Errorf("takeover %d by %s: %w", i, owner, err)
			break
		}
		if !ok {
			writeErr = fmt.Errorf("takeover %d by %s at the previous lease's expiry was refused: %+v", i, owner, l)
			break
		}
		// So the case can never pass by having looked at nothing: at each checkpoint, wait until
		// a reader has seen a lease since the last one. The lease just granted is live at the
		// writer's now, so a polling reader sees it. This waits on the readers, not on a clock,
		// and it is bounded by their reads: if they poll Current 1000 times at the writer's now
		// and never see the lease just granted, the case FAILS instead of hanging. An adapter that
		// judges liveness on its own clock, or reads eventually, would otherwise spin here until
		// the package -timeout, and that panic would hide every other case's result.
		if (i+1)%checkpoint == 0 {
			const polls = 1000
			r0 := reads.Load()
			for seen.Load() <= checkpoints && reads.Load()-r0 < polls && alive.Load() > 0 {
				runtime.Gosched()
			}
			if seen.Load() <= checkpoints && alive.Load() > 0 {
				writeErr = fmt.Errorf("takeover %d: readers polled Current %d times at the writer's now and never saw the lease just granted", i, polls)
				break
			}
			checkpoints = seen.Load()
		}
	}
	if writeErr == nil && alive.Load() > 0 && seen.Load() < takeovers/checkpoint {
		writeErr = fmt.Errorf("readers saw %d leases during %d takeovers, want at least %d: the case checked too little",
			seen.Load(), takeovers, takeovers/checkpoint)
	}
	close(done)
	readerWG.Wait()
	close(readErr)
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	for err := range readErr {
		t.Fatal(err)
	}
}

// --- model-based property ----------------------------------------------------------------------

// model is the contract restated as the simplest thing that could satisfy it: per room, who holds
// it and until when. It tracks whether each operation should change the token, not the token's
// value — implementations are free to number tokens however they like as long as a takeover
// strictly raises it and nothing else changes it.
type model struct {
	rooms map[string]*modelRoom
}

type modelRoom struct {
	owner, addr string
	expiry      time.Time // zero = never claimed or released
	token       uint64    // the implementation's last observed token for this room (0 = none yet)
}

func (m *model) room(id string) *modelRoom {
	r, ok := m.rooms[id]
	if !ok {
		r = &modelRoom{}
		m.rooms[id] = r
	}
	return r
}

func (r *modelRoom) held(now time.Time) bool { return r.owner != "" && now.Before(r.expiry) }

// propertyAgainstModel drives a random interleaving of all four operations by three owners over
// two rooms and checks every answer against the model. One coordinator serves every check; each
// check gets room ids no other check uses.
//
// Every owner reads its OWN clock: true time moves forward in random millisecond steps, and each
// owner's now is true time plus a per-owner skew of up to ±6s — larger than the longest ttl drawn,
// so a caller can be far enough ahead to take over a lease its holder still believes in, or far
// enough behind to keep waiting on one that has lapsed. Skews are redrawn mid-check (op 4) to model
// a clock that steps, including backwards. The contract is stated purely in terms of the now each
// caller passes, so the model needs no notion of a "true" clock at all — which is exactly the
// property under test: the store never substitutes its own time for the caller's.
func propertyAgainstModel(t *testing.T, c coord.Coordinator) {
	var checkSeq atomic.Int64
	owners := []string{"node-a", "node-b", "node-c"}
	drawSkew := func(rt *rapid.T, owner string) time.Duration {
		return time.Duration(rapid.IntRange(-6000, 6000).Draw(rt, "skew_ms_"+owner)) * time.Millisecond
	}

	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		prefix := fmt.Sprintf("prop-%d-", checkSeq.Add(1))
		rooms := []string{prefix + "x", prefix + "y"}
		m := &model{rooms: map[string]*modelRoom{}}
		skew := map[string]time.Duration{}
		for _, o := range owners {
			skew[o] = drawSkew(rt, o)
		}
		trueNow := base

		steps := rapid.IntRange(1, 40).Draw(rt, "steps")
		for range steps {
			trueNow = trueNow.Add(time.Duration(rapid.IntRange(0, 4000).Draw(rt, "dt_ms")) * time.Millisecond)
			roomID := rapid.SampledFrom(rooms).Draw(rt, "room")
			owner := rapid.SampledFrom(owners).Draw(rt, "owner")
			now := trueNow.Add(skew[owner]) // the caller's clock, not the store's and not true time
			d := time.Duration(rapid.IntRange(1, 5000).Draw(rt, "ttl_ms")) * time.Millisecond
			mr := m.room(roomID)

			switch op := rapid.IntRange(0, 4).Draw(rt, "op"); op {
			case 4: // the caller's clock steps (NTP correction, VM migration) — forwards or backwards
				skew[owner] = drawSkew(rt, owner)
			case 0: // Claim
				addr := fmt.Sprintf("%s@%d", owner, now.Sub(base).Milliseconds())
				l, ok, err := c.Claim(ctx, roomID, owner, addr, now, d)
				if err != nil {
					rt.Fatalf("Claim: unexpected error: %v", err)
				}
				switch {
				case !mr.held(now): // takeover
					checkGrant(rt, "Claim takeover", l, ok, owner, addr, now.Add(d))
					if l.Token <= mr.token {
						rt.Fatalf("takeover token %d did not increase past %d", l.Token, mr.token)
					}
					*mr = modelRoom{owner: owner, addr: addr, expiry: now.Add(d), token: l.Token}
				case mr.owner == owner && now.Add(d).Before(mr.expiry): // re-claim that would shorten
					// Granted, with the caller's own now+d, but the store keeps the lease it had:
					// the further expiry and the addr published with it.
					checkGrant(rt, "Claim re-claim short of the stored expiry", l, ok, owner, mr.addr, now.Add(d))
					if l.Token != mr.token {
						rt.Fatalf("re-claim changed token %d -> %d", mr.token, l.Token)
					}
				case mr.owner == owner: // re-claim
					checkGrant(rt, "Claim re-claim", l, ok, owner, addr, now.Add(d))
					if l.Token != mr.token {
						rt.Fatalf("re-claim changed token %d -> %d", mr.token, l.Token)
					}
					mr.addr, mr.expiry = addr, now.Add(d)
				default:
					if ok || l != (coord.Lease{}) {
						rt.Fatalf("Claim by %s granted %+v while %s holds until %s", owner, l, mr.owner, mr.expiry.Sub(base))
					}
				}
			case 1: // Renew
				l, ok, err := c.Renew(ctx, roomID, owner, now, d)
				if err != nil {
					rt.Fatalf("Renew: unexpected error: %v", err)
				}
				if mr.held(now) && mr.owner == owner {
					checkGrant(rt, "Renew", l, ok, owner, mr.addr, now.Add(d))
					if l.Token != mr.token {
						rt.Fatalf("renew changed token %d -> %d", mr.token, l.Token)
					}
					if now.Add(d).After(mr.expiry) { // a renew never shortens the stored lease
						mr.expiry = now.Add(d)
					}
				} else if ok || l != (coord.Lease{}) {
					rt.Fatalf("Renew by %s granted %+v; model: owner %q until %s", owner, l, mr.owner, mr.expiry.Sub(base))
				}
			case 2: // Release
				if err := c.Release(ctx, roomID, owner); err != nil {
					rt.Fatalf("Release: unexpected error: %v", err)
				}
				if mr.owner == owner { // the holder of record, live or lapsed, may always release
					mr.owner, mr.addr, mr.expiry = "", "", time.Time{}
				}
			case 3: // Current
				l, ok, err := c.Current(ctx, roomID, now)
				if err != nil {
					rt.Fatalf("Current: unexpected error: %v", err)
				}
				if mr.held(now) {
					if !ok || l.Owner != mr.owner || l.Addr != mr.addr || l.Token != mr.token || !l.Expiry.Equal(mr.expiry) {
						rt.Fatalf("Current = %+v, %v; model holds %+v", l, ok, *mr)
					}
				} else if ok || l != (coord.Lease{}) {
					rt.Fatalf("Current = %+v for a room the model says is free", l)
				}
			}
		}
	})
}

func checkGrant(rt *rapid.T, what string, l coord.Lease, ok bool, owner, addr string, expiry time.Time) {
	rt.Helper()
	if !ok || l.Owner != owner || l.Addr != addr || !l.Expiry.Equal(expiry) || l.Token == 0 {
		rt.Fatalf("%s = %+v, %v; want owner %q addr %q expiry %s and a non-zero token", what, l, ok, owner, addr, expiry.Sub(base))
	}
}
