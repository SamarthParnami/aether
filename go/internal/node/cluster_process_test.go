package node

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// The whole stack as it runs in production, at REAL: three aether-node processes on one set of
// DynamoDB tables (DynamoDB Local) and one Redis (a private redis-server with AUTH). Rooms are
// spread over the fleet, and every room has one client on the node that claims it and one on
// another node. Then, mid-class:
//
//   - Redis is SIGKILLed and comes back empty (W-row "Redis wiped"): commits keep being confirmed;
//   - the owner of one room is SIGKILLed (W1): every client on that node resumes on a survivor from
//     its cursor, the room moves to a live node with a higher fencing token, and the other rooms'
//     tokens never go back.
//
// At the end the DynamoDB log is checked room by room: every confirmed commit is there exactly
// once, and room_seq is gap-free.
func TestProcessClusterOnDynamoDBAndRedis(t *testing.T) {
	s := newDDBStore(t)
	pwFile, pw := redisPasswordFile(t)
	srv := startRedis(t, pw)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	base := map[string]string{
		"AETHER_REDIS_ADDR": srv.addr(), "AETHER_REDIS_PASSWORD_FILE": pwFile,
		"AETHER_LEASE_TTL": "2s",
	}
	nodes := map[string]*child{}
	for i := range 3 {
		name := fmt.Sprintf("n%d", i)
		env := s.with(base)
		env["AETHER_NODE_ID"] = name
		nodes[name] = spawnDDB(t, env, "-dev")
	}
	names := slices.Sorted(maps.Keys(nodes))
	for _, name := range names {
		waitMetric(t, nodes[name], "aether_redis_up", "1", 15*time.Second)
	}

	type member struct {
		principal, nonce, node string
		cl                     *wsClient
		seq, cursor            uint64
	}
	rooms := []string{"r0", "r1", "r2", "r3", "r4", "r5"}
	members := map[string][]*member{}
	join := func(m *member, room string) {
		t.Helper()
		m.cl = dialAddr(ctx, t, nodes[m.node].addrs["http"], m.principal)
		m.cl.join(ctx, room, m.nonce, m.cursor)
		for {
			msg := m.cl.mustRecv(ctx)
			if msg.GetJoined() != nil {
				return
			}
			if msg.GetError() != nil {
				t.Fatalf("%s joining %s on %s: %v", m.principal, room, m.node, msg)
			}
		}
	}
	commit := func(m *member, room string) {
		t.Helper()
		m.seq++
		ev := commitAndConfirm(ctx, t, m.cl, room, m.seq, fmt.Sprintf("%s-%d", m.principal, m.seq), "v")
		m.cursor = max(m.cursor, ev.GetRoomSeq())
	}
	round := func(n int) {
		t.Helper()
		for range n {
			for _, room := range rooms {
				for _, m := range members[room] {
					commit(m, room)
				}
			}
		}
	}

	for i, room := range rooms {
		a := &member{principal: room + "-a", nonce: "na", node: names[i%3]}
		b := &member{principal: room + "-b", nonce: "nb", node: names[(i+1)%3]}
		members[room] = []*member{a, b}
		join(a, room)
		commit(a, room)
		join(b, room)
	}
	round(3)

	// Redis dies, then comes back empty: nothing confirmed depends on it.
	srv.kill()
	round(2)
	srv.start()
	admin := srv.client()
	defer func() { _ = admin.Close() }()
	if err := admin.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		waitMetric(t, nodes[name], "aether_redis_up", "1", 20*time.Second)
	}
	round(1)

	// SIGKILL the owner of r0; every client on that node resumes on a survivor.
	ids := map[string]string{}
	for _, name := range names {
		ids[nodeID(t, nodes[name])] = name
	}
	deadID, deadToken := s.leaseRow(ctx, t, "r0")
	dead, ok := ids[deadID]
	if !ok {
		t.Fatalf("r0's lease names %q, not one of the running nodes %v", deadID, ids)
	}
	before := map[string]uint64{}
	for _, room := range rooms {
		_, before[room] = s.leaseRow(ctx, t, room)
	}
	if err := nodes[dead].cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	nodes[dead].wait(t, 10*time.Second)
	survivor := names[(slices.Index(names, dead)+1)%3]
	for _, room := range rooms {
		for _, m := range members[room] {
			if m.node == dead {
				m.node = survivor
				join(m, room)
			}
		}
	}
	round(2)

	newOwner, newToken := s.leaseRow(ctx, t, "r0")
	if newOwner == deadID || ids[newOwner] == "" || newToken <= deadToken {
		t.Fatalf("after the kill r0's lease names %q with token %d; want a live node other than %s, token above %d",
			newOwner, newToken, deadID, deadToken)
	}

	for _, room := range rooms {
		keys := map[string]int{}
		for _, m := range members[room] {
			for i := uint64(1); i <= m.seq; i++ {
				keys[fmt.Sprintf("%s-%d", m.principal, i)] = 0
			}
		}
		evs := s.events(ctx, t, room)
		if len(evs) != len(keys) {
			t.Errorf("%s: the DynamoDB log holds %d events, want %d (every confirmed commit once)", room, len(evs), len(keys))
		}
		for i, ev := range evs {
			if ev.GetRoomSeq() != uint64(i+1) {
				t.Fatalf("%s: log position %d holds room_seq %d", room, i, ev.GetRoomSeq())
			}
			k, _, _ := strings.Cut(kv(ev), "=")
			if _, ok := keys[k]; !ok {
				t.Fatalf("%s: unexpected event %s at %d", room, kv(ev), ev.GetRoomSeq())
			}
			keys[k]++
		}
		for k, n := range keys {
			if n != 1 {
				t.Errorf("%s: commit %s is in the log %d times, want once", room, k, n)
			}
		}
		if _, tok := s.leaseRow(ctx, t, room); room != "r0" && tok < before[room] {
			t.Errorf("%s: fencing token went back from %d to %d", room, before[room], tok)
		}
	}
	for _, name := range names {
		if name != dead {
			noSecret(t, nodes[name], pw)
		}
	}
}
