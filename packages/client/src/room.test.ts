import {
  type ClientMessage,
  ClientMessageSchema,
  EphemeralBodySchema,
  EventBodySchema,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether/protocol';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { MAX_BODY_BYTES, MAX_BROADCAST_BYTES, Room, type RoomOptions } from './room.js';
import { memoryTransportPair, type ServerEnd } from './transport.js';

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array | undefined) =>
  b === undefined ? undefined : new TextDecoder().decode(b);

function sendServer(server: ServerEnd, msg: ServerMessage): void {
  server.send(toBinary(ServerMessageSchema, msg));
}

async function recvClient(server: ServerEnd): Promise<ClientMessage> {
  const frame = await server.recv();
  if (frame === null) throw new Error('expected a client frame, got EOF');
  return fromBinary(ClientMessageSchema, frame);
}

function joinedMsg(): ServerMessage {
  return create(ServerMessageSchema, {
    body: {
      case: 'joined',
      value: {
        roomId: 'r',
        clientId: 'c1',
        currentSeq: 2n,
        snapshot: { roomSeq: 2n, state: { entries: { slide: enc('7') } } },
      },
    },
  });
}

function eventMsg(roomSeq: bigint, key: string, value: string, roomId = 'r'): ServerMessage {
  return create(ServerMessageSchema, {
    body: {
      case: 'event',
      value: {
        roomId,
        roomSeq,
        originClientId: 'other',
        originClientSeq: 0n,
        body: { kind: { case: 'kvSet', value: { key, value: enc(value) } } },
      },
    },
  });
}

/** Dial a Room and complete the Join handshake at cursor 2 with state {slide: "7"}. */
async function joinedRoom(opts?: Partial<RoomOptions>): Promise<{ room: Room; server: ServerEnd }> {
  const { transport, server } = memoryTransportPair();
  const room = new Room({ dial: () => transport, roomId: 'r', sessionNonce: 'n', ...opts });
  const connected = room.connect();
  await recvClient(server); // consume the Join
  sendServer(server, joinedMsg());
  await connected;
  return { room, server };
}

describe('Room', () => {
  it('joins fresh (from_seq 0, session nonce) and materializes the snapshot', async () => {
    const { transport, server } = memoryTransportPair();
    const room = new Room({ dial: () => transport, roomId: 'r', sessionNonce: 'n' });
    const connected = room.connect();

    const join = await recvClient(server);
    expect(join.body.case).toBe('join');
    if (join.body.case === 'join') {
      expect(join.body.value.roomId).toBe('r');
      expect(join.body.value.fromSeq).toBe(0n);
      expect(join.body.value.sessionNonce).toBe('n');
    }

    sendServer(server, joinedMsg());
    await connected;

    expect(room.clientId()).toBe('c1');
    expect(room.currentSeq()).toBe(2n);
    expect(dec(room.getState().get('slide'))).toBe('7');
  });

  it('generates a session nonce when none is supplied', async () => {
    const { transport, server } = memoryTransportPair();
    const room = new Room({ dial: () => transport, roomId: 'r' });
    void room.connect();
    const join = await recvClient(server);
    if (join.body.case !== 'join') throw new Error('expected join');
    expect(join.body.value.sessionNonce).not.toBe('');
  });

  it('folds a live Event into state and notifies subscribers once', async () => {
    const { room, server } = await joinedRoom();
    let notifications = 0;
    room.subscribe(() => notifications++);
    const versionBefore = room.getVersion();

    sendServer(server, eventMsg(3n, 'slide', '9'));

    await vi.waitFor(() => expect(room.currentSeq()).toBe(3n));
    expect(dec(room.getState().get('slide'))).toBe('9');
    expect(notifications).toBe(1);
    expect(room.getVersion()).toBe(versionBefore + 1);
  });

  it('applies an Event without a room id, which is how the server sends them', async () => {
    const { room, server } = await joinedRoom();
    sendServer(server, eventMsg(3n, 'slide', 'other room', 'r2')); // someone else's: ignored
    sendServer(server, eventMsg(3n, 'slide', '8', ''));
    await vi.waitFor(() => expect(room.currentSeq()).toBe(3n));
    expect(dec(room.getState().get('slide'))).toBe('8');
  });

  it('ignores an already-applied Event (room_seq ≤ cursor) — idempotent replay', async () => {
    const { room, server } = await joinedRoom();
    let notifications = 0;
    room.subscribe(() => notifications++);

    sendServer(server, eventMsg(2n, 'slide', 'STALE')); // cursor is already 2
    sendServer(server, eventMsg(3n, 'slide', '9')); // a real one, to prove the stream still flows

    await vi.waitFor(() => expect(room.currentSeq()).toBe(3n));
    expect(dec(room.getState().get('slide'))).toBe('9'); // never 'STALE'
    expect(notifications).toBe(1); // only the seq-3 apply notified
  });

  it('surfaces a room_seq gap instead of applying out of order', async () => {
    const gaps: string[] = [];
    const { room, server } = await joinedRoom({
      onError: (code) => gaps.push(code),
    });

    sendServer(server, eventMsg(5n, 'slide', 'ahead')); // cursor 2, expected 3 — a gap

    await vi.waitFor(() => expect(gaps).toContain('seq_gap'));
    expect(room.currentSeq()).toBe(2n); // unchanged
    expect(dec(room.getState().get('slide'))).toBe('7'); // unchanged
  });

  it('resolves ping() when the matching Pong returns', async () => {
    const { room, server } = await joinedRoom();
    const ponged = room.ping('probe');

    const msg = await recvClient(server);
    expect(msg.body.case).toBe('ping');
    if (msg.body.case === 'ping') expect(msg.body.value.id).toBe('probe');

    sendServer(
      server,
      create(ServerMessageSchema, { body: { case: 'pong', value: { id: 'probe' } } }),
    );
    await expect(ponged).resolves.toBeUndefined();
  });

  it('rejects an in-flight ping when the connection drops (RTT probes are transient)', async () => {
    const { room, server } = await joinedRoom();
    const ponged = room.ping('probe');
    await recvClient(server); // consume the ping
    server.close(new Error('dropped'));
    await expect(ponged).rejects.toThrow(/dropped/);
    room.close(); // stop the reconnect loop this drop kicked off (see recovery.test.ts)
  });

  it('refuses a write that could never be delivered, so it cannot block the ones after it', async () => {
    const { room, server } = await joinedRoom();
    const kv = (value: Uint8Array) =>
      create(EventBodySchema, { kind: { case: 'kvSet', value: { key: 'k', value } } });
    const overhead = toBinary(EventBodySchema, kv(new Uint8Array(MAX_BODY_BYTES - 100))).length;
    const largest = MAX_BODY_BYTES - 100 + (MAX_BODY_BYTES - overhead);
    expect(toBinary(EventBodySchema, kv(new Uint8Array(largest)))).toHaveLength(MAX_BODY_BYTES);

    await expect(room.commit(kv(new Uint8Array(largest + 1)))).rejects.toThrow(RangeError);
    await expect(room.commit(kv('text' as never))).rejects.toThrow(TypeError);
    expect(room.pendingCommits()).toBe(0);

    void room.commit(kv(new Uint8Array(largest))).catch(() => undefined);
    const msg = await recvClient(server); // the first frame since the Join
    expect(msg.body.case === 'commit' && msg.body.value.clientSeq).toBe(1n);
    room.close();
  });

  it('has the limits agreed with the server', () => {
    expect([MAX_BODY_BYTES, MAX_BROADCAST_BYTES]).toEqual([65_536, 16_384]);
  });

  it('drops a broadcast over the limit and says so', async () => {
    const onError = vi.fn();
    const { room, server } = await joinedRoom({ onError });
    const kv = (size: number) =>
      create(EphemeralBodySchema, {
        kind: { case: 'kvSet', value: { key: 'k', value: new Uint8Array(size) } },
      });
    const overhead = toBinary(EphemeralBodySchema, kv(MAX_BROADCAST_BYTES - 100)).length;
    const largest = MAX_BROADCAST_BYTES - 100 + (MAX_BROADCAST_BYTES - overhead);
    expect(toBinary(EphemeralBodySchema, kv(largest))).toHaveLength(MAX_BROADCAST_BYTES);

    room.broadcast(kv(largest + 1));
    expect(onError).toHaveBeenCalledExactlyOnceWith(
      'bad_broadcast',
      expect.stringContaining('limit'),
    );
    room.broadcast(kv(largest));
    const { body } = await recvClient(server); // the first frame since the Join
    const sent = body.case === 'broadcast' ? body.value.body?.kind : undefined;
    expect(sent?.case === 'kvSet' && sent.value.value.length).toBe(largest);
    expect(onError).toHaveBeenCalledOnce();
    room.close();
  });

  it('sends what was committed, even if the caller changes the object meanwhile', async () => {
    const { room, server } = await joinedRoom({ commitRetryMs: 5 });
    const payload = enc('a');
    const body = create(EventBodySchema, {
      kind: { case: 'kvSet', value: { key: 'k', value: payload } },
    });
    void room.commit(body).catch(() => undefined);
    payload[0] = 'b'.charCodeAt(0); // the bytes in place…
    if (body.kind.case === 'kvSet') body.kind.value.key = 'other'; // …and the object
    const sent: string[] = [];
    while (sent.length < 2) {
      const { body: m } = await recvClient(server);
      if (m.case === 'ping')
        sendServer(
          server,
          create(ServerMessageSchema, { body: { case: 'pong', value: { id: m.value.id } } }),
        );
      if (m.case === 'commit' && m.value.body?.kind.case === 'kvSet')
        sent.push(`${m.value.body.kind.value.key}=${dec(m.value.body.kind.value.value)}`);
    }
    expect(sent).toEqual(['k=a', 'k=a']);
    room.close();
  });
});
