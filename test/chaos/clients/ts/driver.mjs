#!/usr/bin/env node
// Chaos-harness TypeScript client driver: runs the REAL @aether-rt/client Room against a gateway and
// prints, as JSON lines on stdout, everything it observes — in the history.Record format of
// test/chaos/history (same field names; []byte fields as base64). The Go harness drives it over
// stdin with JSON-line commands. Diagnostics go to stderr.
//
// The SDK is loaded from built output by absolute path (--sdk <root>: a repo checkout or a cached
// old-revision build), so the same driver runs the current SDK and a pinned old one:
//   <root>/packages/client/dist/esm/index.js
//   <root>/packages/protocol/dist/esm/index.js
//   <root>/node_modules/@bufbuild/protobuf/dist/esm/index.js   (the instance the SDK itself uses)
//
// Usage:
//   node driver.mjs --sdk <root> --url ws://h:p/v1/ws [--url ...] --room R --name N
//     [--header 'K: V' ...] [--seed N] [--commit-retry-ms N]
//     [--commit-max-attempts N] [--reconnect-base-ms N] [--reconnect-max-ms N]
//
// stdin commands (one JSON object per line):
//   {"op":"commit","key":"k","value":"<base64>"}     commit a KeyValueSet (client_seq = 1, 2, ...)
//   {"op":"commit","body":"<base64 EventBody>"}       commit any EventBody (e.g. a classroom event)
//   {"op":"broadcast","key":"k","value":"<base64>"}  ephemeral KeyValueSet
//   {"op":"auth","headers":{"Authorization":"Bearer ..."}}  headers for SUBSEQUENT dials
//   {"op":"ping","id":"p1"}
//   {"op":"final"}                                    print a final record (cursor + state, and
//                                                     rs = the full RoomState when the SDK has the
//                                                     classroom reducer)
//   {"op":"close"}                                    close the room, print final, exit 0
//
// stdout: history records, plus {"k":"note","note":"ready"} once connect() resolves (or a
// {"k":"fatal",...} if it rejects). The recording wraps the SDK's transport, so it sees every
// frame the SDK sees, and reads room.currentSeq() around each delivery to learn whether the SDK
// applied an event.
import { pathToFileURL } from 'node:url';
import path from 'node:path';
import readline from 'node:readline';

const args = parseArgs(process.argv.slice(2));
const sdkRoot = path.resolve(required(args, 'sdk'));
const client = await import(
  pathToFileURL(path.join(sdkRoot, 'packages/client/dist/esm/index.js')).href
);
const protocol = await import(
  pathToFileURL(path.join(sdkRoot, 'packages/protocol/dist/esm/index.js')).href
);
const protobuf = await import(
  pathToFileURL(path.join(sdkRoot, 'node_modules/@bufbuild/protobuf/dist/esm/index.js')).href
);
// Whether this SDK has the classroom reducer (Room.getClassroom); older ones fold key/values only.
const hasClassroom =
  typeof client.Room.prototype.getClassroom === 'function' &&
  typeof protocol.classroomToRoomState === 'function';

const urls = args.url ?? [];
if (urls.length === 0) die('at least one --url is required');
const roomId = required(args, 'room');
const name = required(args, 'name');
const rand = mulberry32(Number(one(args, 'seed') ?? '1'));
const commitRetryMs = num(args, 'commit-retry-ms', 500);
const commitMaxAttempts = num(args, 'commit-max-attempts', 0);
const backoffBase = num(args, 'reconnect-base-ms', 50);
const backoffMax = num(args, 'reconnect-max-ms', 2000);
let headers = parseHeaders(args.header ?? []);

const t0 = process.hrtime.bigint();
const enc = (bytes) => Buffer.from(bytes).toString('base64');
const dec = (b64) => new Uint8Array(Buffer.from(b64 ?? '', 'base64'));

function emit(rec) {
  const out = { k: rec.k, room: rec.room ?? roomId, at: Number(process.hrtime.bigint() - t0) };
  for (const [key, v] of Object.entries(rec)) {
    if (key === 'k' || key === 'room') continue;
    if (v === undefined || v === null || v === 0 || v === false) continue;
    if (v === '' && key !== 'rs') continue; // an empty rs is the state of an empty room, none is "cannot say"
    out[key] = typeof v === 'bigint' ? Number(v) : v;
  }
  process.stdout.write(`${JSON.stringify(out)}\n`);
}

function stateOf(entries) {
  const out = {};
  for (const [k, v] of entries) out[k] = enc(v);
  return out;
}

function kv(key, value) {
  return protobuf.create(protocol.KeyValueSetSchema, { key, value });
}

// ===== the transport wrapper: records every frame the SDK sees =====

let room;
let dials = 0;
let pendingSocketCtx; // handed to the WebSocket subclass constructed synchronously inside open()
const sentCommits = new Set(); // client_seqs seen on the wire, to tell a resend from a first send
// Outgoing frames are decoded too: Join (its from_seq is what the checker judges reload/rewind by)
// and Commit (first send vs resend).
const confirmedAt = new Map(); // client_seq → room_seq of its own event, for Confirm records

class HeaderedWebSocket extends globalThis.WebSocket {
  constructor(url) {
    super(url, { headers }); // Node's WebSocket (undici) accepts handshake headers here
    const ctx = pendingSocketCtx;
    if (ctx) {
      this.addEventListener('close', (ev) => {
        ctx.closeCode = ev.code;
        ctx.closeReason = ev.reason;
      });
    }
  }
}

function dial() {
  const url = dials === 0 ? urls[0] : urls[Math.floor(rand() * urls.length)];
  dials++;
  const inner = client.webSocketTransport(url, { WebSocketCtor: HeaderedWebSocket });
  const ctx = { url, closeCode: 0, closeReason: '' };
  return {
    open: async (h) => {
      emit({ k: 'dial', note: url });
      pendingSocketCtx = ctx;
      try {
        await inner.open({
          ...h,
          onMessage: (data) => deliver(data, h.onMessage),
          onClose: (reason, close) => {
            emit({
              k: 'drop',
              code: ctx.closeCode ? String(ctx.closeCode) : '',
              msg: ctx.closeReason,
              note: reason?.message ?? 'closed',
            });
            h.onClose(reason, close);
          },
        });
      } catch (err) {
        // The browser WebSocket API hides the HTTP status of a refused upgrade; probe the same
        // URL with the same headers over plain HTTP to learn whether it was an auth refusal.
        const status = await probeStatus(url);
        emit({ k: 'drop', code: status ? String(status) : '', note: `dial: ${err?.message}` });
        throw err;
      } finally {
        pendingSocketCtx = undefined;
      }
    },
    send: (data) => {
      observeSent(data);
      inner.send(data);
    },
    close: () => inner.close(),
  };
}

async function probeStatus(url) {
  try {
    const res = await fetch(url.replace(/^ws/, 'http'), { headers });
    await res.body?.cancel();
    return res.status;
  } catch {
    return 0;
  }
}

function observeSent(data) {
  let m;
  try {
    m = protobuf.fromBinary(protocol.ClientMessageSchema, data);
  } catch {
    return;
  }
  if (m.body.case === 'join') {
    emit({ k: 'join', room: m.body.value.roomId, seq: m.body.value.fromSeq });
    return;
  }
  if (m.body.case !== 'commit') return;
  const seq = m.body.value.clientSeq;
  if (sentCommits.has(seq)) emit({ k: 'resend', cseq: seq });
  sentCommits.add(seq);
}

function deliver(data, onMessage) {
  let m;
  try {
    m = client.decodeServerMessage(data);
  } catch (err) {
    emit({ k: 'note', note: `undecodable server frame: ${err?.message}` });
    onMessage(data);
    return;
  }
  const before = room ? room.currentSeq() : 0n;
  const v = m.body.value;
  switch (m.body.case) {
    case 'joined': {
      const rec = { k: 'joined', cid: v.clientId, head: v.currentSeq };
      if (v.snapshot) {
        rec.snap = true;
        rec.seq = v.snapshot.roomSeq;
        rec.state = stateOf(Object.entries(v.snapshot.state?.entries ?? {}));
        // The SDK adopts the snapshot whole, so it is the materialized state, classroom included —
        // but only an SDK with the classroom reducer keeps the classroom part, so only it records rs.
        if (hasClassroom && v.snapshot.state) {
          rec.rs = enc(protobuf.toBinary(protocol.RoomStateSchema, v.snapshot.state));
        }
      }
      emit(rec);
      break;
    }
    case 'event':
      if (room && v.originClientId === room.clientId()) {
        confirmedAt.set(v.originClientSeq, v.roomSeq);
      }
      break;
    case 'nack':
      emit({
        k: 'nack',
        room: v.roomId,
        cseq: v.clientSeq,
        reason: `NACK_REASON_${protocol.NackReason[v.reason] ?? v.reason}`,
      });
      break;
    case 'roomStatus':
      emit({
        k: 'status',
        live: v.status === protocol.RoomStatus_Status.LIVE,
        note: `STATUS_${protocol.RoomStatus_Status[v.status] ?? v.status}`,
      });
      break;
    case 'error':
      emit({ k: 'error', code: v.code, msg: v.message });
      break;
    case 'ephemeral':
      emit({ k: 'eph', cid: v.originClientId });
      break;
    default:
      break;
  }
  onMessage(data); // the SDK handles the frame synchronously
  if (m.body.case === 'event' && v.roomId === roomId) {
    const after = room ? room.currentSeq() : 0n;
    const applied = after === v.roomSeq && after === before + 1n;
    emit({
      k: 'event',
      seq: v.roomSeq,
      cid: v.originClientId,
      cseq: v.originClientSeq,
      body: v.body ? enc(protobuf.toBinary(protocol.EventBodySchema, v.body)) : '',
      applied,
    });
    if (v.roomSeq > before + 1n) emit({ k: 'gap', seq: v.roomSeq, head: before + 1n });
  }
}

// ===== the Room =====

room = new client.Room({
  dial,
  roomId,
  commitRetryMs,
  commitMaxAttempts,
  reconnectDelayMs: (n) => {
    const d = Math.min(backoffMax, backoffBase * 2 ** Math.min(n, 16));
    return d / 2 + rand() * d;
  },
  onError: (code, message) => {
    if (code === 'seq_gap') emit({ k: 'note', note: `sdk: ${message}` });
  },
  onStatus: (live) => emit({ k: 'note', note: `sdk status live=${live}` }),
  onEphemeral: () => {},
});

let clientSeq = 0n;
let closing = false;

room
  .connect()
  .then(() => emit({ k: 'note', note: 'ready' }))
  .catch((err) => emit({ k: 'fatal', msg: `connect: ${err?.message}` }));

function commit(cmd) {
  if (!closing) clientSeq += 1n; // mirrors the SDK's own client_seq assignment
  const seq = clientSeq;
  const body =
    cmd.body !== undefined
      ? protobuf.fromBinary(protocol.EventBodySchema, dec(cmd.body))
      : protobuf.create(protocol.EventBodySchema, {
          kind: { case: 'kvSet', value: kv(cmd.key, dec(cmd.value)) },
        });
  emit({ k: 'commit', cseq: seq, body: enc(protobuf.toBinary(protocol.EventBodySchema, body)) });
  room.commit(body).then(
    () => emit({ k: 'confirm', cseq: seq, seq: confirmedAt.get(seq) ?? 0n }),
    (err) => {
      if (err?.name === 'NackError') {
        emit({ k: 'note', cseq: seq, note: `commit rejected: ${err.message}` });
      } else {
        emit({ k: 'unconfirmed', cseq: seq, note: `${err?.name}: ${err?.message}` });
      }
    },
  );
}

function final() {
  const rec = { k: 'final', seq: room.currentSeq(), state: stateOf(room.getState().entries()) };
  const rs = roomState();
  if (rs) rec.rs = enc(protobuf.toBinary(protocol.RoomStateSchema, rs));
  emit(rec);
}

// The SDK's full materialized state as an aether.v1.RoomState: the classroom fields plus the
// key/value entries. Undefined for an SDK that predates the classroom reducer.
function roomState() {
  if (!hasClassroom) return undefined;
  const rs = protocol.classroomToRoomState(room.getClassroom());
  rs.entries = Object.fromEntries(room.getState());
  return rs;
}

const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  let cmd;
  try {
    cmd = JSON.parse(line);
  } catch {
    process.stderr.write(`driver: bad command line: ${line}\n`);
    return;
  }
  switch (cmd.op) {
    case 'commit':
      commit(cmd);
      break;
    case 'broadcast':
      room.broadcast(
        protobuf.create(protocol.EphemeralBodySchema, {
          kind: { case: 'kvSet', value: kv(cmd.key, dec(cmd.value)) },
        }),
      );
      break;
    case 'auth':
      headers = { ...cmd.headers };
      emit({ k: 'note', note: 'auth headers replaced' });
      break;
    case 'ping':
      room.ping(cmd.id).then(
        () => emit({ k: 'note', note: `pong ${cmd.id}` }),
        (err) => emit({ k: 'note', note: `ping ${cmd.id} failed: ${err?.message}` }),
      );
      break;
    case 'final':
      final();
      break;
    case 'close':
      shutdown();
      break;
    default:
      process.stderr.write(`driver: unknown op ${cmd.op}\n`);
  }
});
rl.on('close', shutdown); // the harness went away: stop rather than linger

function shutdown() {
  if (closing) return;
  closing = true;
  room.close();
  final();
  process.exit(0);
}

// ===== helpers =====

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith('--')) die(`unexpected argument ${a}`);
    const key = a.slice(2);
    const val = argv[++i];
    if (val === undefined) die(`--${key} needs a value`);
    (out[key] ??= []).push(val);
  }
  return out;
}

function one(a, key) {
  return a[key]?.at(-1);
}

function required(a, key) {
  const v = one(a, key);
  if (v === undefined) die(`--${key} is required`);
  return v;
}

function num(a, key, dflt) {
  const v = one(a, key);
  return v === undefined ? dflt : Number(v);
}

function parseHeaders(list) {
  const out = {};
  for (const h of list) {
    const i = h.indexOf(':');
    if (i <= 0) die(`bad --header ${h} (want 'Name: value')`);
    out[h.slice(0, i).trim()] = h.slice(i + 1).trim();
  }
  return out;
}

function die(msg) {
  process.stderr.write(`driver: ${msg}\n`);
  process.exit(2);
}

// mulberry32: a tiny seeded PRNG so URL rotation and backoff jitter replay from --seed.
function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
