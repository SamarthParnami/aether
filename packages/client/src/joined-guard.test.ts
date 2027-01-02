import {
  type ClientMessage,
  ClientMessageSchema,
  type EventBody,
  EventBodySchema,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { Room } from './room.js';
import {
  type Dialer,
  memoryTransportPair,
  type ServerEnd,
  type Transport,
  type TransportHandlers,
} from './transport.js';

// Which Joined a Room may act on. Only the answer to this connection's own Join counts: a second
// copy (a duplicated or delayed frame) must not rewind what is already applied. The answer itself
// may still be behind the cursor — the room's log was lost or restored — and then the Room starts
// over from it, visibly (onError `snapshot_rewind`), keeping what the snapshot says about our writes.

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array | undefined) =>
  b === undefined ? undefined : new TextDecoder().decode(b);
const kvBody = (key: string, value: string): EventBody =>
  create(EventBodySchema, { kind: { case: 'kvSet', value: { key, value: enc(value) } } });

function joined(
  roomSeq: bigint,
  entries: Record<string, string>,
  lastClientSeq = 0n,
): ServerMessage {
  const e: Record<string, Uint8Array> = {};
  for (const [k, v] of Object.entries(entries)) e[k] = enc(v);
  return create(ServerMessageSchema, {
    body: {
      case: 'joined',
      value: {
        roomId: 'r',
        clientId: 'c1',
        currentSeq: roomSeq,
        snapshot: { roomSeq, state: { entries: e } },
        lastClientSeq,
      },
    },
  });
}
function event(roomSeq: bigint, origin: string, originSeq: bigint, value: string): ServerMessage {
  return create(ServerMessageSchema, {
    body: {
      case: 'event',
      value: {
        roomId: 'r',
        roomSeq,
        originClientId: origin,
        originClientSeq: originSeq,
        body: kvBody('slide', value),
      },
    },
  });
}

function harness(): { dial: Dialer; servers: ServerEnd[] } {
  const servers: ServerEnd[] = [];
  const dial: Dialer = () => {
    const { transport, server } = memoryTransportPair();
    servers.push(server);
    return transport;
  };
  return { dial, servers };
}
const at = (servers: ServerEnd[], i: number): ServerEnd => {
  const s = servers[i];
  if (s === undefined) throw new Error(`no server[${i}] yet`);
  return s;
};
const send = (s: ServerEnd, m: ServerMessage) => s.send(toBinary(ServerMessageSchema, m));
async function recv(s: ServerEnd): Promise<ClientMessage> {
  const f = await s.recv();
  if (f === null) throw new Error('expected a client frame, got EOF');
  return fromBinary(ClientMessageSchema, f);
}
const fromSeqOf = (m: ClientMessage) => (m.body.case === 'join' ? m.body.value.fromSeq : -1n);
const commitSeqOf = (m: ClientMessage) => (m.body.case === 'commit' ? m.body.value.clientSeq : -1n);

/** A Room joined on the first dial at an empty room, then moved to `cursor` by another client's events. */
async function liveAt(cursor: bigint) {
  const h = harness();
  const errors: string[] = [];
  const room = new Room({
    dial: h.dial,
    roomId: 'r',
    reconnectDelayMs: () => 0,
    onError: (code, message) => errors.push(`${code}: ${message}`),
  });
  const connected = room.connect();
  await vi.waitFor(() => expect(h.servers.length).toBe(1));
  expect(fromSeqOf(await recv(at(h.servers, 0)))).toBe(0n);
  send(at(h.servers, 0), joined(0n, {}));
  await connected;
  for (let s = 1n; s <= cursor; s++) send(at(h.servers, 0), event(s, 'c2', s, String(s)));
  await vi.waitFor(() => expect(room.currentSeq()).toBe(cursor));
  return { ...h, room, errors };
}

/** A Joined without a snapshot, for another client_id and presence interval: one nobody asked for. */
function strayResume(clientId: string): ServerMessage {
  return create(ServerMessageSchema, {
    body: {
      case: 'joined',
      value: { roomId: 'r', clientId, currentSeq: 4n, presenceIntervalSeconds: 77 },
    },
  });
}

describe('Joined guard', () => {
  it('drops a second copy of the Joined: no rewind, no reconnect, no error', async () => {
    const { room, servers, errors } = await liveAt(4n);
    // The first Joined again (cursor 0, empty state), as a duplicated or delayed frame would bring it.
    send(at(servers, 0), joined(0n, {}));
    send(at(servers, 0), event(5n, 'c2', 5n, '5'));
    await vi.waitFor(() => expect(room.currentSeq()).toBe(5n));
    expect(dec(room.getState().get('slide'))).toBe('5');
    expect(errors).toEqual([]);
    expect(servers).toHaveLength(1);
    room.close();
  });

  it('drops a stale snapshot nobody asked for, whatever its seq', async () => {
    const { room, servers, errors } = await liveAt(4n);
    send(at(servers, 0), joined(2n, { slide: 'old' })); // behind the cursor, and not an answer
    send(at(servers, 0), event(5n, 'c2', 5n, '5'));
    await vi.waitFor(() => expect(room.currentSeq()).toBe(5n));
    expect(dec(room.getState().get('slide'))).toBe('5');
    expect(errors).toEqual([]);
    expect(servers).toHaveLength(1);
    room.close();
  });

  it('starts over from a snapshot behind the cursor when it answers our Join, and says so', async () => {
    const { room, servers, errors } = await liveAt(4n);
    at(servers, 0).close(new Error('drop'));
    await vi.waitFor(() => expect(servers.length).toBe(2));
    expect(fromSeqOf(await recv(at(servers, 1)))).toBe(4n); // resume from what we applied
    // The room's log came back shorter: its snapshot is at 2, below our cursor 4.
    send(at(servers, 1), joined(2n, { slide: 'restored' }));
    await vi.waitFor(() => expect(errors).toHaveLength(1));
    expect(errors[0]).toMatch(/^snapshot_rewind: .*room_seq 2.*cursor 4/);
    expect(room.currentSeq()).toBe(2n);
    expect(dec(room.getState().get('slide'))).toBe('restored');
    // The room goes on from the snapshot: its next event applies, with no gap.
    send(at(servers, 1), event(3n, 'c2', 9n, 'after'));
    await vi.waitFor(() => expect(room.currentSeq()).toBe(3n));
    expect(dec(room.getState().get('slide'))).toBe('after');
    expect(errors).toHaveLength(1);
    expect(servers).toHaveLength(2);
    room.close();
  });

  it('a Joined nobody asked for changes nothing on a live room: id, presence, status, writes', async () => {
    const { room, servers, errors } = await liveAt(4n);
    const before = { id: room.clientId(), pi: room.presenceIntervalSeconds(), st: room.status() };
    void room.commit(kvBody('hand', 'up')).catch(() => undefined);
    expect(commitSeqOf(await recv(at(servers, 0)))).toBe(1n);
    send(at(servers, 0), strayResume('cX')); // no snapshot: nothing to rewind, and still not ours
    send(at(servers, 0), event(5n, 'c2', 5n, '5'));
    await vi.waitFor(() => expect(room.currentSeq()).toBe(5n));
    expect({ id: room.clientId(), pi: room.presenceIntervalSeconds(), st: room.status() }).toEqual(
      before,
    );
    // Write 1 was not re-sent: once it is acked, the next frame on the wire is write 2.
    void room.commit(kvBody('hand', 'down')).catch(() => undefined);
    send(at(servers, 0), event(6n, 'c1', 1n, 'up'));
    expect(commitSeqOf(await recv(at(servers, 0)))).toBe(2n);
    expect(errors).toEqual([]);
    room.close();
  });

  describe('our writes across a snapshot behind the cursor', () => {
    /** Live at 4, one write sent, then the link drops before its ack. */
    async function rejoinBehind(lastClientSeq: bigint) {
      const h = await liveAt(4n);
      let outcome = 'pending';
      void h.room.commit(kvBody('hand', 'up')).then(
        () => (outcome = 'saved'),
        (e: Error) => (outcome = e.name),
      );
      expect(commitSeqOf(await recv(at(h.servers, 0)))).toBe(1n);
      at(h.servers, 0).close(new Error('drop'));
      await vi.waitFor(() => expect(h.servers.length).toBe(2));
      expect(fromSeqOf(await recv(at(h.servers, 1)))).toBe(4n);
      send(at(h.servers, 1), joined(3n, { slide: 'restored', hand: 'up' }, lastClientSeq));
      await vi.waitFor(() => expect(h.errors).toHaveLength(1));
      return { ...h, outcome: () => outcome };
    }

    it('are confirmed by its last_client_seq', async () => {
      const { room, servers, errors, outcome } = await rejoinBehind(1n);
      expect(errors[0]).toMatch(/^snapshot_rewind:/);
      await vi.waitFor(() => expect(outcome()).toBe('saved'));
      expect(room.pendingCommits()).toBe(0);
      // Not re-sent: the next frame on the wire is the next write.
      void room.commit(kvBody('hand', 'down')).catch(() => undefined);
      expect(commitSeqOf(await recv(at(servers, 1)))).toBe(2n);
      room.close();
    });

    it('are re-sent when it does not hold them', async () => {
      const { room, servers, errors, outcome } = await rejoinBehind(0n);
      expect(errors[0]).toMatch(/^snapshot_rewind:/);
      expect(commitSeqOf(await recv(at(servers, 1)))).toBe(1n);
      expect(outcome()).toBe('pending');
      send(at(servers, 1), event(4n, 'c1', 1n, 'up'));
      await vi.waitFor(() => expect(outcome()).toBe('saved'));
      room.close();
    });
  });
});

/** A transport whose dial settles only when the test says so, and which can talk before that. */
class HeldTransport implements Transport {
  handlers: TransportHandlers | undefined;
  readonly sent: ClientMessage[] = [];
  closed = false;
  private settle: (() => void) | undefined;
  open(h: TransportHandlers): Promise<void> {
    this.handlers = h;
    return new Promise((resolve) => (this.settle = resolve));
  }
  send(data: Uint8Array): void {
    this.sent.push(fromBinary(ClientMessageSchema, data));
  }
  close(): void {
    this.closed = true;
  }
  deliver(m: ServerMessage): void {
    this.handlers?.onMessage(toBinary(ServerMessageSchema, m));
  }
  async accept(): Promise<void> {
    this.settle?.();
    await vi.advanceTimersByTimeAsync(0);
  }
}

describe('Joined guard: the handshake', () => {
  it('a Joined that answers no Join neither completes connect() nor stops the handshake timeout', async () => {
    vi.useFakeTimers();
    try {
      const dials: HeldTransport[] = [];
      const errors: string[] = [];
      const room = new Room({
        dial: () => {
          const t = new HeldTransport();
          dials.push(t);
          return t;
        },
        roomId: 'r',
        responseTimeoutMs: 1000,
        reconnectDelayMs: () => 100,
        onError: (code) => errors.push(code),
      });
      let connected = false;
      void room.connect().then(() => (connected = true));
      await vi.advanceTimersByTimeAsync(0);
      const first = dials[0];
      if (!first) throw new Error('no dial');
      // The only Joined this connection ever sees arrives before our Join is even on the wire.
      first.deliver(joined(5n, { slide: 'stray' }));
      await first.accept();
      expect(first.sent.map((m) => m.body.case)).toEqual(['join']);
      expect(connected).toBe(false);
      expect(room.status()).not.toBe('live');
      expect(room.currentSeq()).toBe(0n);
      expect(room.getState().size).toBe(0);

      // Unanswered, the Join times out exactly as before: the connection is replaced.
      await vi.advanceTimersByTimeAsync(999);
      expect(dials).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(200);
      expect(first.closed).toBe(true);
      expect(dials).toHaveLength(2);

      const second = dials[1];
      if (!second) throw new Error('no redial');
      await second.accept();
      second.deliver(joined(0n, {}));
      await vi.advanceTimersByTimeAsync(0);
      expect(connected).toBe(true);
      expect(room.status()).toBe('live');
      expect(errors).toEqual([]);
      room.close();
    } finally {
      vi.useRealTimers();
    }
  });
  it('a snapshot-less Joined before our Join neither connects nor changes status or identity', async () => {
    vi.useFakeTimers();
    try {
      const dials: HeldTransport[] = [];
      const room = new Room({
        dial: () => {
          const t = new HeldTransport();
          dials.push(t);
          return t;
        },
        roomId: 'r',
        responseTimeoutMs: 1000,
        reconnectDelayMs: () => 100,
      });
      let connected = false;
      void room.connect().then(
        () => (connected = true),
        () => undefined,
      );
      await vi.advanceTimersByTimeAsync(0);
      const first = dials[0];
      if (!first) throw new Error('no dial');
      const status = room.status();
      first.deliver(strayResume('cX'));
      await first.accept();
      expect(connected).toBe(false);
      expect(room.status()).toBe(status);
      expect(room.clientId()).toBeUndefined();
      expect(first.sent.map((m) => m.body.case)).toEqual(['join']);
      await vi.advanceTimersByTimeAsync(1200); // the unanswered Join still times out
      expect(first.closed).toBe(true);
      room.close();
    } finally {
      vi.useRealTimers();
    }
  });
});
