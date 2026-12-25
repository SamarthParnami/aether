#!/bin/bash
# Builds aether-node binaries with one load-bearing guarantee broken on purpose, to prove the REAL
# scenarios can fail. Run from a THROWAWAY checkout (it edits go/ in place and restores each file):
#
#   test/chaos/mutants/node-mutants.sh <out-dir>
#   AETHER_NODE_BIN=<out-dir>/NM1-dedup-off AETHER_CHAOS_SEEDS=2 go test -run TestW06 ./test/chaos/scenario/
#
# Every mutant must make some scenario fail (see the PR4 mutation table). Never run this in a
# checkout with work you care about.
set -u
out=${1:?usage: node-mutants.sh <out-dir>}
mkdir -p "$out"
root=$(git rev-parse --show-toplevel) || exit 1
cd "$root" || exit 1
buf generate --template "${AETHER_BUF_TEMPLATE:-buf.gen.yaml}" || exit 1
mut() { # name file old new
  local name=$1 f=$2
  cp "$f" "$f.orig"
  if ! python3 - "$f" "$3" "$4" <<'PY'
import sys
p, old, new = sys.argv[1:4]
s = open(p).read()
assert s.count(old) == 1, "anchor not found once: " + old
open(p, "w").write(s.replace(old, new, 1))
PY
  then
    mv "$f.orig" "$f"
    echo "$name: ANCHOR MISSING (the code moved: update this mutant)"
    return
  fi
  if (cd go && go build -tags chaos -o "$out/$name" ./cmd/aether-node); then echo "$name: built"; else echo "$name: BUILD FAILED"; fi
  mv "$f.orig" "$f"
}
# I2 exactly-once: the owner forgets its (client_id, client_seq) high-water mark.
mut NM1-dedup-off go/internal/roomcore/roomcore.go \
  '	if clientSeq <= r.dedup[clientID] {' '	if false && clientSeq <= r.dedup[clientID] {'
# I5 gap-free delivery: the gateway relay silently skips every room_seq ending in 5.
mut NM2-relay-skips go/internal/gateway/server.go \
  '		c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: ev}})
		cursor = ev.GetRoomSeq()' '		if ev.GetRoomSeq()%10 == 5 {
			cursor = ev.GetRoomSeq()
			continue
		}
		c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: ev}})
		cursor = ev.GetRoomSeq()'
# Snapshot consistency: GetSnapshot reports a room_seq one past the state it carries.
mut NM3-snapshot-seq-off-by-one go/internal/ownerrpc/server.go \
  '		RoomSeq:       snap.GetRoomSeq(),' '		RoomSeq:       snap.GetRoomSeq() + 1,'
git status --short go/
