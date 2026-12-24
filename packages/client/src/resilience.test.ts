import {
  type ClientMessage,
  ClientMessageSchema,
  type EventBody,
  EventBodySchema,
  NackReason,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether/protocol';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { CommitUnconfirmedError, Room, type RoomOptions } from './room.js';
import type { Transport, TransportHandlers } from './transport.js';

// The failures that produce NO event: a socket that hangs, goes silent, or settles late. The
// in-memory pair always behaves, so these run on a transport whose every callback is fired by hand,
// under fake timers (minutes of being offline take no time, and "nothing happened" is exact).

const enc = (s: string) => new TextEncoder().encode(s);
const kvBody = (key: string, value: string): EventBody =>
  create(EventBodySchema, { kind: { case: 'kvSet', value: { key, value: enc(value) } } });

class ManualTransport implements Transport {
  handlers: TransportHandlers | undefined;
  readonly sent: ClientMessage[] = [];
  closed = false;
  lifetimeMs: number | undefined; // dial → our own close()
  private readonly dialedAt = Date.now();
  private settle: { resolve: () => void; reject: (e: Error) => void } | undefined;

  open(h: TransportHandlers): Promise<void> {
    this.handlers = h;
    return new Promise((resolve, reject) => {
      this.settle = { resolve, reject };
    });
  }
  send(data: Uint8Array): void {
    this.sent.push(fromBinary(ClientMessageSchema, data));
  }
  close(): void {
    this.closed = true;
    this.lifetimeMs ??= Date.now() - this.dialedAt;
  }

  async accept(): Promise<void> {
    this.settle?.resolve();
    await vi.advanceTimersByTimeAsync(0);
  }
  async refuse(): Promise<void> {
    this.settle?.reject(new Error('refused'));
    await vi.advanceTimersByTimeAsync(0);
  }
  deliver(body: NonNullable<Parameters<typeof frame>[0]>): void {
    this.handlers?.onMessage(toBinary(ServerMessageSchema, frame(body)));
  }
  joined(cursor: bigint): void {
    this.deliver({
      case: 'joined',
      value: { roomId: 'r', clientId: 'c1', currentSeq: cursor, snapshot: { roomSeq: cursor } },
    });
  }
  event(roomSeq: bigint, origin: string, originSeq: bigint, value = 'v'): void {
    this.deliver({
      case: 'event',
      value: {
        roomId: 'r',
        roomSeq,
        originClientId: origin,
        originClientSeq: originSeq,
        body: kvBody('k', value),
      },
    });
  }
  of(kind: ClientMessage['body']['case']): ClientMessage[] {
    return this.sent.filter((m) => m.body.case === kind);
  }
}

type Init = NonNullable<Parameters<typeof create<typeof ServerMessageSchema>>[1]>;
function frame(body: Init extends { body?: infer B } ? B : never): ServerMessage {
  return create(ServerMessageSchema, { body });
}

function setup(opts: Partial<RoomOptions> = {}) {
  const dials: ManualTransport[] = [];
  const errors: string[] = [];
  const room = new Room({
    dial: () => {
      const t = new ManualTransport();
      dials.push(t);
      return t;
    },
    roomId: 'r',
    sessionNonce: 'n',
    reconnectDelayMs: () => 100,
    onError: (code) => errors.push(code),
    ...opts,
  });
  const at = (i: number): ManualTransport => {
    const t = dials[i];
    if (!t) throw new Error(`dial ${i} has not happened (have ${dials.length})`);
    return t;
  };
  return { room, dials, at, errors };
}

/** Connect and join on the first dial, at cursor 2. */
async function live(opts: Partial<RoomOptions> = {}) {
  const h = setup(opts);
  const connected = h.room.connect();
  await h.at(0).accept();
  h.at(0).joined(2n);
  await connected;
  return h;
}

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

describe('Room under failures that raise no event', () => {
  it('keeps a write through ten minutes offline and delivers it on return', async () => {
    const { room, dials, at } = await live();
    let outcome = 'pending';
    at(0).handlers?.onClose(); // wifi gone
    void room.commit(kvBody('hand', 'up')).then(
      () => (outcome = 'acked'),
      (e: Error) => (outcome = e.name),
    );

    // Offline: every dial is refused, for far longer than commitMaxAttempts × commitRetryMs (50s).
    for (let ms = 0; ms < 600_000; ms += 5000) {
      await dials.at(-1)?.refuse();
      await vi.advanceTimersByTimeAsync(5000);
    }
    expect(outcome).toBe('pending');

    const back = dials.at(-1);
    await back?.accept();
    back?.deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1', currentSeq: 2n } });
    expect(back?.of('commit')).toHaveLength(1);
    back?.event(3n, 'c1', 1n);
    await vi.advanceTimersByTimeAsync(0);
    expect(outcome).toBe('acked');
    room.close();
  });

  it('keeps a write through a long re-home that answers UNAVAILABLE every time', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3 });
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).then(
      () => (outcome = 'acked'),
      (e: Error) => (outcome = e.name),
    );
    for (let i = 0; i < 20; i++) {
      at(0).deliver({
        case: 'nack',
        value: { roomId: 'r', clientSeq: 1n, reason: NackReason.UNAVAILABLE },
      });
      await vi.advanceTimersByTimeAsync(1000);
    }
    expect(outcome).toBe('pending');
    at(0).event(3n, 'c1', 1n);
    await vi.advanceTimersByTimeAsync(0);
    expect(outcome).toBe('acked');
    room.close();
  });

  it('still gives up on a commit the server answers with silence', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    const done = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(
      CommitUnconfirmedError,
    );
    await vi.advanceTimersByTimeAsync(3000);
    await done;
    expect(at(0).of('commit')).toHaveLength(3);
    room.close();
  });

  it('replaces a connection that went silent without closing', async () => {
    const statuses: boolean[] = [];
    const { room, dials, at } = await live({ onStatus: (l) => statuses.push(l) });
    await vi.advanceTimersByTimeAsync(15_000);
    expect(at(0).of('ping')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(9_999);
    expect(dials).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(at(0).closed).toBe(true);
    expect(room.isLive()).toBe(false);
    expect(statuses).toEqual([true, false]);
    await vi.advanceTimersByTimeAsync(100);
    expect(dials).toHaveLength(2);

    // It resumes from the cursor.
    await at(1).accept();
    const join = at(1).of('join')[0];
    expect(join?.body.case === 'join' && join.body.value.fromSeq).toBe(2n);
    room.close();
  });

  it('any frame answers a probe, and a talking connection is never probed', async () => {
    const { room, dials, at } = await live();
    await vi.advanceTimersByTimeAsync(15_000);
    expect(at(0).of('ping')).toHaveLength(1);
    at(0).event(3n, 'peer', 1n); // not a Pong, but proof of life
    for (let i = 0; i < 10; i++) {
      await vi.advanceTimersByTimeAsync(10_000);
      at(0).event(BigInt(4 + i), 'peer', BigInt(2 + i));
    }
    expect(at(0).of('ping')).toHaveLength(1);
    expect(dials).toHaveLength(1);

    // Silence that starts late in the connection's life is still noticed.
    await vi.advanceTimersByTimeAsync(40_000 + 100);
    expect(at(0).closed).toBe(true);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it('keepAliveMs: 0 never probes', async () => {
    const { room, dials, at } = await live({ keepAliveMs: 0 });
    await vi.advanceTimersByTimeAsync(3_600_000);
    expect(at(0).of('ping')).toHaveLength(0);
    expect(dials).toHaveLength(1);
    room.close();
  });

  it('re-dials when the dial hangs, and when the Join is never answered', async () => {
    const { room, dials, at } = setup();
    const connected = room.connect();
    await vi.advanceTimersByTimeAsync(10_000); // open() never settles
    expect(at(0).closed).toBe(true);
    await vi.advanceTimersByTimeAsync(100);
    expect(dials).toHaveLength(2);

    await at(1).accept(); // socket opens, Join goes out, nothing comes back
    expect(at(1).of('join')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(20_000); // the deadline doubles per failed attempt
    expect(at(1).closed).toBe(true);
    await vi.advanceTimersByTimeAsync(100);

    await at(2).accept();
    at(2).joined(0n);
    await expect(connected).resolves.toBeUndefined();
    room.close();
  });

  it('gives a slow link longer on each failed attempt, up to a ceiling', async () => {
    const { room, dials } = setup({ reconnectDelayMs: () => 0 });
    void room.connect().catch(() => undefined);
    while (dials.length < 6) await vi.advanceTimersByTimeAsync(1000);
    expect(dials.slice(0, 5).map((t) => t.lifetimeMs)).toEqual([
      10_000, 20_000, 40_000, 60_000, 60_000,
    ]);
    room.close();
  });

  it('ignores a connection it already gave up on, however late it speaks', async () => {
    const { room, dials, at } = setup();
    const connected = room.connect();
    await vi.advanceTimersByTimeAsync(10_100); // dial 0 timed out, dial 1 under way
    await at(1).accept();
    at(1).joined(2n);
    await connected;

    await at(0).refuse(); // the abandoned dial finally fails…
    at(0).event(3n, 'peer', 1n, 'stale'); // …speaks…
    at(0).handlers?.onClose(); // …and closes
    await vi.advanceTimersByTimeAsync(1000);
    expect(room.isLive()).toBe(true);
    expect(room.currentSeq()).toBe(2n);
    expect(dials).toHaveLength(2);
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    expect(at(1).of('commit')).toHaveLength(1);
    room.close();
  });

  it('does not Join on a socket that opens after it was abandoned', async () => {
    const { room, at } = setup();
    void room.connect().catch(() => undefined);
    await vi.advanceTimersByTimeAsync(10_100);
    await at(0).accept();
    expect(at(0).sent).toHaveLength(0);
    expect(at(1).sent).toHaveLength(0); // nor on its replacement, which has not opened yet
    room.close();
  });

  it('survives a dialer that throws', async () => {
    let calls = 0;
    const good = new ManualTransport();
    const room = new Room({
      dial: () => {
        if (calls++ === 0) throw new Error('no url yet');
        return good;
      },
      roomId: 'r',
      reconnectDelayMs: () => 100,
    });
    const connected = room.connect();
    await vi.advanceTimersByTimeAsync(100);
    await good.accept();
    good.joined(0n);
    await expect(connected).resolves.toBeUndefined();
    room.close();
  });

  it('repairs a room_seq gap by re-joining from the cursor', async () => {
    const { room, dials, at, errors } = await live();
    at(0).event(5n, 'peer', 1n, 'ahead');
    at(0).event(6n, 'peer', 2n, 'ahead'); // still queued on the old socket: must not count twice
    expect(errors).toEqual(['seq_gap']);
    expect(room.currentSeq()).toBe(2n);

    await vi.advanceTimersByTimeAsync(100);
    await at(1).accept();
    const join = at(1).of('join')[0];
    expect(join?.body.case === 'join' && join.body.value.fromSeq).toBe(2n);
    at(1).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1', currentSeq: 2n } });
    for (let s = 3n; s <= 6n; s++) at(1).event(s, 'peer', s);
    expect(room.currentSeq()).toBe(6n);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it('backs off when every re-join leads straight back to a gap', async () => {
    const attempts: number[] = [];
    const { room, dials } = await live({
      reconnectDelayMs: (n) => {
        attempts.push(n);
        return 1;
      },
    });
    for (let i = 0; i < 4; i++) {
      dials.at(-1)?.event(9n, 'peer', 1n);
      await vi.advanceTimersByTimeAsync(1);
      await dials.at(-1)?.accept();
      dials.at(-1)?.deliver({
        case: 'joined',
        value: { roomId: 'r', clientId: 'c1', currentSeq: 2n },
      });
    }
    expect(attempts).toEqual([0, 1, 2, 3]);

    // Progress ends the streak: the next drop starts from the shortest delay again.
    dials.at(-1)?.event(3n, 'peer', 2n);
    dials.at(-1)?.event(9n, 'peer', 3n);
    expect(attempts.at(-1)).toBe(4); // this connection had been charged for the streak at its join
    await vi.advanceTimersByTimeAsync(1);
    await dials.at(-1)?.accept();
    dials.at(-1)?.deliver({
      case: 'joined',
      value: { roomId: 'r', clientId: 'c1', currentSeq: 3n },
    });
    dials.at(-1)?.handlers?.onClose();
    expect(attempts.at(-1)).toBe(1);
    room.close();
  });

  it('checkConnection() dials at once instead of waiting out the backoff', async () => {
    const { room, dials, at } = await live({
      reconnectDelayMs: () => 3_600_000,
      keepAliveMs: 0,
    });
    at(0).handlers?.onClose();
    await vi.advanceTimersByTimeAsync(1000);
    expect(dials).toHaveLength(1);
    room.checkConnection();
    room.checkConnection(); // `online` and `visibilitychange` arrive together: one dial
    expect(dials).toHaveLength(2);
    await at(1).accept();
    at(1).joined(2n);
    expect(room.isLive()).toBe(true);
    await vi.advanceTimersByTimeAsync(7_200_000);
    expect(dials).toHaveLength(2); // the abandoned backoff did not fire as well
    room.close();
  });

  it('checkConnection() finds a socket that died during sleep within seconds', async () => {
    const { room, dials, at } = await live();
    room.checkConnection();
    expect(at(0).of('ping')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(3000 + 100);
    expect(at(0).closed).toBe(true);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it('checkConnection() leaves a healthy connection alone', async () => {
    const { room, dials, at } = await live();
    room.checkConnection();
    at(0).deliver({ case: 'pong', value: { id: 'aether-keepalive-1' } });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(dials).toHaveLength(1);
    expect(room.isLive()).toBe(true);
    room.close();
  });

  it('a refused Join (PERMISSION_DENIED) is final, not retried', async () => {
    const { room, dials, at } = setup();
    const connected = expect(room.connect()).rejects.toThrow(/PERMISSION_DENIED/);
    await at(0).accept();
    at(0).deliver({ case: 'error', value: { code: 'PERMISSION_DENIED', message: 'not in class' } });
    await connected;
    await vi.advanceTimersByTimeAsync(600_000);
    expect(dials).toHaveLength(1);
  });

  it('close() leaves no timer behind, whatever state the room was in', async () => {
    const idle = setup();
    idle.room.close();

    const dialing = setup();
    void dialing.room.connect().catch(() => undefined);
    dialing.room.close();

    const waiting = await live();
    waiting.at(0).handlers?.onClose();
    waiting.room.close();

    const probing = await live();
    void probing.room.commit(kvBody('a', '1')).catch(() => undefined);
    probing.room.checkConnection();
    probing.room.close();

    expect(vi.getTimerCount()).toBe(0);
    for (const h of [dialing, waiting, probing]) {
      h.room.checkConnection();
      expect(h.dials).toHaveLength(1);
    }
    await vi.advanceTimersByTimeAsync(0);
  });
});
