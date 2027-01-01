import {
  type ClientMessage,
  ClientMessageSchema,
  ErrorReason,
  type EventBody,
  EventBodySchema,
  NackReason,
  RoomStatus_Status,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { CommitUnconfirmedError, NackError, RemovedError, Room, type RoomOptions } from './room.js';
import {
  CLOSE_REMOVED,
  SignInRefusedError,
  type Transport,
  type TransportHandlers,
} from './transport.js';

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
  answersPings = false; // a healthy gateway does; most tests here want a dead one
  rttMs = 0; // how long an answered Ping takes
  uploadMs: ((m: ClientMessage) => number) | undefined; // a slow uplink: frames queue one after another
  onRead: ((m: ClientMessage) => void) | undefined; // the server has the whole frame
  private uplinkFreeAt = 0;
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
    const m = fromBinary(ClientMessageSchema, data);
    this.sent.push(m);
    this.uplinkFreeAt = Math.max(this.uplinkFreeAt, Date.now()) + (this.uploadMs?.(m) ?? 0);
    const wait = this.uplinkFreeAt - Date.now();
    if (wait > 0) setTimeout(() => this.read(m), wait);
    else queueMicrotask(() => this.read(m));
  }
  private read(m: ClientMessage): void {
    if (this.closed) return;
    this.onRead?.(m);
    if (!this.answersPings || m.body.case !== 'ping') return;
    const pong = { case: 'pong', value: { id: m.body.value.id } } as const;
    if (this.rttMs > 0) setTimeout(() => this.deliver(pong), this.rttMs);
    else this.deliver(pong);
  }
  close(): void {
    this.closed = true;
    this.lifetimeMs ??= Date.now() - this.dialedAt;
  }

  async accept(): Promise<void> {
    this.settle?.resolve();
    await vi.advanceTimersByTimeAsync(0);
  }
  async refuse(err = new Error('refused')): Promise<void> {
    this.settle?.reject(err);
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

  it('stops for good when the first sign-in is refused', async () => {
    const { room, dials, at } = setup();
    const connected = room.connect();
    // As thrown by the other build of this package (ESM or CommonJS): not the same class.
    const refused = Object.assign(new Error('no'), { name: SignInRefusedError.name });
    void at(0).refuse(refused);
    await expect(connected).rejects.toBe(refused);
    expect(room.status()).toBe('closed');
    expect(room.closeError()).toBe(refused);
    await vi.advanceTimersByTimeAsync(3_600_000);
    expect(dials).toHaveLength(1);
  });

  it('stops for good, and says so to unsent writes, when a later sign-in is refused', async () => {
    const { room, dials, at } = await live();
    let changes = 0;
    room.subscribeConnection(() => changes++);
    at(0).handlers?.onClose();
    const write = room.commit(kvBody('a', '1'));
    await vi.advanceTimersByTimeAsync(100);
    await at(1).refuse(); // no network: that may pass
    expect(room.status()).toBe('reconnecting');
    await vi.advanceTimersByTimeAsync(100);
    const before = changes;
    const refused = new SignInRefusedError('signed out');
    void at(2).refuse(refused);
    await expect(write).rejects.toBe(refused);
    expect(room.closeError()).toBe(refused);
    expect(room.pendingCommits()).toBe(0);
    expect(changes).toBeGreaterThan(before);
    await vi.advanceTimersByTimeAsync(3_600_000);
    expect(dials).toHaveLength(3);
  });

  it('ignores a refusal of a dial it has already given up on', async () => {
    const { room, at } = setup({ responseTimeoutMs: 1000 });
    const connected = room.connect();
    await vi.advanceTimersByTimeAsync(1100); // the first dial hung; the second is out
    await at(0).refuse(new SignInRefusedError());
    await at(1).accept();
    at(1).joined(0n);
    await connected;
    expect(room.status()).toBe('live');
    room.close();
  });

  it('still gives up on a commit that a live server keeps ignoring', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    at(0).answersPings = true;
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).catch((e: unknown) => (outcome = (e as Error).name));
    await vi.advanceTimersByTimeAsync(3000);
    expect(outcome).toBe('pending');
    await vi.advanceTimersByTimeAsync(2000);
    expect(outcome).toBe(CommitUnconfirmedError.name);
    expect(at(0).closed).toBe(false);
    room.close();
  });

  // Ten minutes of replay, far beyond 3 × 1s. Our event comes after it, so the silence means nothing.
  it('a long replay does not use up the attempts of a commit made during it', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    at(0).handlers?.onClose();
    await vi.advanceTimersByTimeAsync(100);
    await at(1).accept();
    at(1).answersPings = true;
    at(1).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1', currentSeq: 0n } });
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).then(
      () => (outcome = 'saved'),
      (e: unknown) => (outcome = (e as Error).name),
    );
    for (let seq = 1n; seq <= 600n; seq++) {
      await vi.advanceTimersByTimeAsync(1000);
      at(1).event(seq, 'other', seq);
    }
    expect(outcome).toBe('pending');
    at(1).event(601n, 'c1', 1n);
    await vi.advanceTimersByTimeAsync(0);
    expect(outcome).toBe('saved');

    // Caught up: from here on, silence counts.
    void room.commit(kvBody('a', '2')).catch((e: unknown) => (outcome = (e as Error).name));
    await vi.advanceTimersByTimeAsync(5000);
    expect(outcome).toBe(CommitUnconfirmedError.name);
    room.close();
  });

  it('a commit the server refuses as invalid is rejected and does not block the next', async () => {
    const { room, at } = await live();
    const refused = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(NackError);
    const next = room.commit(kvBody('a', '2'));
    at(0).deliver({
      case: 'nack',
      value: { roomId: 'r', clientSeq: 1n, reason: NackReason.INVALID },
    });
    await refused;
    expect(at(0).of('commit').at(-1)?.body.value).toMatchObject({ clientSeq: 2n });
    at(0).event(1n, 'c1', 2n);
    await next;
    room.close();
  });

  it('an ignored commit fails in a busy room too, once there are enough quiet moments', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    at(0).answersPings = true;
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).catch((e: unknown) => (outcome = (e as Error).name));
    for (let seq = 3n; seq <= 22n; seq++) {
      await vi.advanceTimersByTimeAsync(2000);
      at(0).event(seq, 'other', seq);
    }
    expect(outcome).toBe(CommitUnconfirmedError.name);
    room.close();
  });

  // The owner has already deduped commit 1, so it stays silent for good; commit 2 must still go out.
  it.each<[string, Partial<RoomOptions>, number, number]>([
    ['a round trip longer than the retry', { commitRetryMs: 500 }, 600, 0],
    ['the default retry and a 6s round trip', {}, 6000, 0],
    ['no response deadline', { responseTimeoutMs: 0 }, 50, 0],
    ['an app that checks the connection on every tick', {}, 50, 5000],
  ])('an ignored commit never blocks the queue: %s', async (_, opts, rttMs, checkEveryMs) => {
    const { room, at } = await live({ commitMaxAttempts: 3, keepAliveMs: 0, ...opts });
    at(0).answersPings = true;
    at(0).rttMs = rttMs;
    const checks = checkEveryMs
      ? setInterval(() => room.checkConnection(), checkEveryMs)
      : undefined;
    const ignored = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(
      CommitUnconfirmedError,
    );
    void room.commit(kvBody('a', '2')).catch(() => undefined);
    await vi.advanceTimersByTimeAsync(120_000);
    await ignored;
    expect(
      at(0)
        .of('commit')
        .some((m) => m.body.case === 'commit' && m.body.value.clientSeq === 2n),
    ).toBe(true);
    expect(at(0).closed).toBe(false);
    clearInterval(checks);
    room.close();
  });

  it('gets a write through an uplink that needs longer than the deadline', async () => {
    const { room, dials, at } = await live();
    const wire = (t: ManualTransport): void => {
      t.answersPings = true;
      t.uploadMs = (m) => (m.body.case === 'commit' ? 35_000 : 0);
      t.onRead = (m) => {
        if (m.body.case === 'commit') t.event(3n, 'c1', m.body.value.clientSeq);
      };
    };
    wire(at(0));
    let outcome = 'pending';
    void room.commit(kvBody('a', 'big')).then(() => (outcome = 'acked'));
    for (let i = 0; i < 200 && outcome === 'pending'; i++) {
      const n = dials.length;
      await vi.advanceTimersByTimeAsync(1000);
      if (dials.length > n) {
        wire(at(n));
        await at(n).accept();
        at(n).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1' } });
      }
    }
    expect(outcome).toBe('acked');
    expect(dials.length).toBeLessThanOrEqual(3); // 15s, 25s, then enough
    // One copy per connection: a second would only have queued behind the first.
    for (const t of dials) expect(t.of('commit')).toHaveLength(1);
    room.close();
  });

  it('finds every dead socket within seconds, however many there were before', async () => {
    const { room, dials, at } = await live();
    let seq = 2n;
    for (let i = 0; i < 7; i++) {
      // A lively class: frames keep arriving, so no keepalive probe is ever needed.
      for (let s = 0; s < 150; s += 10) {
        at(i).event(++seq, 'peer', seq);
        await vi.advanceTimersByTimeAsync(10_000);
      }
      expect(dials).toHaveLength(i + 1);
      room.checkConnection(); // woke up on a dead socket
      await vi.advanceTimersByTimeAsync(3100);
      expect(dials).toHaveLength(i + 2);
      await at(i + 1).accept();
      at(i + 1).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1' } });
    }
    room.close();
  });

  it.each(['acked', 'read', 'refused'])(
    'patience for a slow write ends once it is %s',
    async (how) => {
      const { room, dials, at } = await live({ keepAliveMs: 0 });
      void room.commit(kvBody('a', '1')).catch(() => undefined);
      await vi.advanceTimersByTimeAsync(15_100); // one miss: the next deadline is 20s
      await at(1).accept();
      at(1).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1' } });
      if (how === 'acked') {
        at(1).event(3n, 'c1', 1n);
        void room.commit(kvBody('a', '2')).catch(() => undefined);
        await vi.advanceTimersByTimeAsync(5000);
      } else if (how === 'refused') {
        at(1).deliver({
          case: 'nack',
          value: { roomId: 'r', clientSeq: 1n, reason: NackReason.UNSPECIFIED },
        });
        void room.commit(kvBody('a', '2')).catch(() => undefined);
        await vi.advanceTimersByTimeAsync(5000);
      } else {
        at(1).answersPings = true;
        await vi.advanceTimersByTimeAsync(5000);
        at(1).answersPings = false;
        await vi.advanceTimersByTimeAsync(5000); // re-sent, and nobody answers this time
      }
      await vi.advanceTimersByTimeAsync(9900);
      expect(dials).toHaveLength(2);
      await vi.advanceTimersByTimeAsync(300);
      expect(dials).toHaveLength(3);
      room.close();
    },
  );

  it('a hung owner that then answers UNAVAILABLE does not use up the attempts', async () => {
    const { room, at } = await live({ keepAliveMs: 0, commitMaxAttempts: 3 });
    at(0).answersPings = true;
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).catch((e: unknown) => (outcome = (e as Error).name));
    for (let i = 0; i < 20; i++) {
      await vi.advanceTimersByTimeAsync(12_000);
      at(0).deliver({
        case: 'nack',
        value: { roomId: 'r', clientSeq: 1n, reason: NackReason.UNAVAILABLE },
      });
    }
    expect(outcome).toBe('pending');
    room.close();
  });

  it('a deduped write in a FROZEN quiet room still makes way for the next one', async () => {
    const { room, at } = await live({ keepAliveMs: 0, commitMaxAttempts: 3 });
    at(0).answersPings = true;
    at(0).deliver({
      case: 'roomStatus',
      value: { roomId: 'r', status: RoomStatus_Status.FROZEN },
    });
    // The new owner dedups commit 1 in silence. The gateway reports LIVE only when an event flows,
    // and the only event left to come is commit 2.
    at(0).onRead = (m) => {
      if (m.body.case === 'commit' && m.body.value.clientSeq === 2n) at(0).event(3n, 'c1', 2n);
    };
    const first = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(
      CommitUnconfirmedError,
    );
    let second = 'pending';
    void room.commit(kvBody('a', '2')).then(() => (second = 'acked'));
    await vi.advanceTimersByTimeAsync(60_000);
    await first;
    expect(second).toBe('acked');
    room.close();
  });

  it('commitRetryMs: Infinity means never, not constantly', async () => {
    const { room, at } = await live({ keepAliveMs: 0, commitRetryMs: Infinity });
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(at(0).of('commit')).toHaveLength(1);
    expect(at(0).of('ping')).toHaveLength(0);
    room.close();
  });

  it('holds a write back until the Join is answered', async () => {
    const { room, at } = setup();
    void room.connect();
    await at(0).accept();
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    await vi.advanceTimersByTimeAsync(5000);
    expect(at(0).of('commit')).toHaveLength(0);
    at(0).joined(2n);
    expect(at(0).of('commit')).toHaveLength(1);
    room.close();
  });

  it('a wake-up during a slow upload does not cut the upload off', async () => {
    const { room, at } = await live();
    at(0).answersPings = true;
    at(0).uploadMs = (m) => (m.body.case === 'commit' ? 6000 : 0);
    void room.commit(kvBody('a', 'big')).catch(() => undefined);
    room.checkConnection();
    await vi.advanceTimersByTimeAsync(7000);
    expect(at(0).closed).toBe(false);
    room.close();
  });

  it('does not take other traffic as proof that the server read the commit', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).catch((e: unknown) => (outcome = (e as Error).name));
    for (let i = 0; i < 20; i++) {
      at(0).deliver({ case: 'pong', value: { id: 'sent-before-the-commit' } });
      at(0).event(BigInt(3 + i), 'peer', BigInt(1 + i));
      await vi.advanceTimersByTimeAsync(1000);
    }
    expect(outcome).toBe('pending');
    room.close();
  });

  it('counts each unanswered send once, not every tick after a single Pong', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    at(0).answersPings = true;
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).catch((e: unknown) => (outcome = (e as Error).name));
    await vi.advanceTimersByTimeAsync(1500); // one probe answered…
    at(0).answersPings = false; // …then the link dies
    await vi.advanceTimersByTimeAsync(9000);
    expect(outcome).toBe('pending');
    room.close();
  });

  it('gives up on a room that keeps answering NOT_JOINED after a Joined', async () => {
    const { room, at } = await live({ commitRetryMs: 1000, commitMaxAttempts: 3, keepAliveMs: 0 });
    const refused = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(
      CommitUnconfirmedError,
    );
    for (let i = 0; i < 3; i++) {
      at(0).deliver({
        case: 'nack',
        value: { roomId: 'r', clientSeq: 1n, reason: NackReason.NOT_JOINED },
      });
      await vi.advanceTimersByTimeAsync(1000);
    }
    await refused;
    room.close();
  });

  it('never rejects a write because connections keep dying under it', async () => {
    // Default options. Each connection joins, talks once, takes the commit, and then dies silently.
    const { room, dials, at } = await live();
    let outcome = 'pending';
    void room.commit(kvBody('a', '1')).then(
      () => (outcome = 'acked'),
      (e: Error) => (outcome = e.name),
    );
    for (let i = 0; i < 20; i++) {
      at(i).event(3n + BigInt(i), 'peer', BigInt(i + 1));
      while (dials.length === i + 1) await vi.advanceTimersByTimeAsync(1000);
      await at(i + 1).accept();
      at(i + 1).deliver({ case: 'joined', value: { roomId: 'r', clientId: 'c1' } });
    }
    expect(outcome).toBe('pending');
    at(20).event(23n, 'c1', 1n);
    await vi.advanceTimersByTimeAsync(0);
    expect(outcome).toBe('acked');
    room.close();
  });

  it('replaces a connection that went silent without closing', async () => {
    const statuses: boolean[] = [];
    const { room, dials, at } = await live({ onStatus: (l) => statuses.push(l) });
    await vi.advanceTimersByTimeAsync(30_000);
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
    await vi.advanceTimersByTimeAsync(30_000);
    expect(at(0).of('ping')).toHaveLength(1);
    at(0).event(3n, 'peer', 1n); // not a Pong, but proof of life
    for (let i = 0; i < 10; i++) {
      await vi.advanceTimersByTimeAsync(10_000);
      at(0).event(BigInt(4 + i), 'peer', BigInt(2 + i));
    }
    expect(at(0).of('ping')).toHaveLength(1);
    expect(dials).toHaveLength(1);

    // Silence that starts late in the connection's life is still noticed.
    await vi.advanceTimersByTimeAsync(70_000 + 100);
    expect(at(0).closed).toBe(true);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it('finds a dead socket soon after a write goes unanswered, without waiting for keepalive', async () => {
    const { room, dials, at } = await live({ keepAliveMs: 0 });
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    await vi.advanceTimersByTimeAsync(5000);
    expect(at(0).of('ping')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(10_000 + 100);
    expect(at(0).closed).toBe(true);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it.each([
    ['keepalive ticks faster than the timeout', { keepAliveMs: 2000, responseTimeoutMs: 9000 }],
    ['a raised timeout', { responseTimeoutMs: 60_000 }],
    ['write retries faster than the timeout', { keepAliveMs: 0, commitRetryMs: 500 }],
  ])('repeated probes never postpone the verdict: %s', async (_, opts) => {
    const { room, dials } = await live(opts);
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(dials.length).toBeGreaterThan(1);
    room.close();
  });

  it('repeated wake-ups never postpone it either, and one answer settles them all', async () => {
    const { room, dials, at } = await live({ keepAliveMs: 0 });
    room.checkConnection();
    await vi.advanceTimersByTimeAsync(1000);
    room.checkConnection();
    at(0).deliver({ case: 'pong', value: { id: 'x' } });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(dials).toHaveLength(1); // no orphaned deadline shot a healthy connection

    for (let i = 0; i < 4; i++) {
      room.checkConnection();
      await vi.advanceTimersByTimeAsync(1000);
    }
    expect(at(0).closed).toBe(true);
    room.close();
  });

  it('an answer to a shortened probe also cancels the longer one it replaced', async () => {
    const { room, dials, at } = await live();
    await vi.advanceTimersByTimeAsync(30_000);
    room.checkConnection();
    at(0).deliver({ case: 'pong', value: { id: 'x' } });
    await vi.advanceTimersByTimeAsync(20_000);
    expect(dials).toHaveLength(1);
    room.close();
  });

  it('a wake-up shortens a keepalive probe already waiting', async () => {
    const { room, at } = await live();
    await vi.advanceTimersByTimeAsync(30_000);
    room.checkConnection();
    await vi.advanceTimersByTimeAsync(3000);
    expect(at(0).closed).toBe(true);
    room.close();
  });

  it.each([Infinity, NaN, 2 ** 40])(
    'treats a timeout of %s as disabled, not as zero',
    async (ms) => {
      const { room, dials } = setup({ responseTimeoutMs: ms, keepAliveMs: ms });
      void room.connect().catch(() => undefined);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(dials).toHaveLength(1);
      room.close();
    },
  );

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
    at(0).deliver({ case: 'pong', value: { id: 'aether-probe-1' } });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(dials).toHaveLength(1);
    expect(room.isLive()).toBe(true);
    room.close();
  });

  it('checkConnection() on every drop does not become a dial loop', async () => {
    const ref: { room?: Room } = {};
    const h = setup({
      onStatus: (l) => !l && ref.room?.checkConnection(),
      reconnectDelayMs: () => 5000,
    });
    const room = (ref.room = h.room);
    void room.connect();
    for (let ms = 0; ms < 10_000; ms += 10) {
      const t = h.dials.at(-1);
      if (t && !t.closed && !t.of('join').length) {
        await t.accept();
        t.joined(2n);
        t.closed = true;
        t.handlers?.onClose(); // accepted, then dropped
      }
      await vi.advanceTimersByTimeAsync(10);
    }
    expect(h.dials.length).toBeGreaterThan(5); // sooner than the 5s backoff…
    expect(h.dials.length).toBeLessThan(12); // …but about once a second
    room.close();
  });

  it('checkConnection() never postpones a dial that is due sooner', async () => {
    const { room, dials, at } = await live({ reconnectDelayMs: () => 200 });
    at(0).handlers?.onClose();
    room.checkConnection();
    await vi.advanceTimersByTimeAsync(200);
    expect(dials).toHaveLength(2);
    room.close();
  });

  it.each([-3_600_000, 3_600_000])(
    'checkConnection() survives a clock change of %d ms',
    async (by) => {
      const { room, dials, at } = await live({ reconnectDelayMs: () => 60_000 });
      at(0).handlers?.onClose();
      vi.setSystemTime(Date.now() + by);
      room.checkConnection();
      await vi.advanceTimersByTimeAsync(1000);
      expect(dials).toHaveLength(2);
      await at(1).accept();
      at(1).joined(2n);
      await vi.advanceTimersByTimeAsync(30_000); // keepalive probe pending
      vi.setSystemTime(Date.now() + by);
      room.checkConnection();
      await vi.advanceTimersByTimeAsync(3000);
      expect(at(1).closed).toBe(true);
      room.close();
    },
  );

  it('checkConnection() finds a dead socket under a write with no response deadline', async () => {
    const { room, at } = await live({ responseTimeoutMs: 0 });
    void room.commit(kvBody('a', '1')).catch(() => undefined);
    room.checkConnection();
    await vi.advanceTimersByTimeAsync(3000);
    expect(at(0).closed).toBe(true);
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

  it('somebody who is removed in mid-class does not come back', async () => {
    const onStatus = vi.fn();
    const { room, dials, at } = await live({ onStatus });
    const statuses: string[] = [];
    room.subscribeConnection(() => statuses.push(room.status()));
    const write = expect(room.commit(kvBody('a', '1'))).rejects.toBeInstanceOf(RemovedError);
    const ping = expect(room.ping('p')).rejects.toBeInstanceOf(RemovedError);
    at(0).handlers?.onClose(undefined, { code: CLOSE_REMOVED, reason: 'removed from the room' });
    await write;
    await ping;
    await vi.advanceTimersByTimeAsync(600_000);
    expect(dials).toHaveLength(1);
    expect(room.status()).toBe('closed');
    expect(room.closeError()).toBeInstanceOf(RemovedError);
    expect(room.lastClose()?.code).toBe(CLOSE_REMOVED);
    expect(statuses.at(-1)).toBe('closed');
    expect(onStatus.mock.calls).toEqual([[true], [false]]);
    await expect(room.commit(kvBody('a', '2'))).rejects.toThrow();
  });

  it('somebody who was removed while away hears it on coming back, and stays out', async () => {
    const { room, dials, at } = await live();
    at(0).handlers?.onClose(undefined, { code: 1006, reason: '' });
    await vi.advanceTimersByTimeAsync(100);
    await at(1).accept();
    at(1).deliver({
      case: 'error',
      value: {
        code: 'PERMISSION_DENIED',
        message: 'removed from this room',
        reason: ErrorReason.REMOVED,
      },
    });
    await vi.advanceTimersByTimeAsync(600_000);
    expect(dials).toHaveLength(2);
    expect(at(1).closed).toBe(true);
    expect(room.closeError()).toBeInstanceOf(RemovedError);
  });

  it('a first connect() of somebody who was removed fails with a RemovedError', async () => {
    const { room, at } = setup();
    const connected = expect(room.connect()).rejects.toMatchObject({ name: 'RemovedError' });
    await at(0).accept();
    at(0).deliver({
      case: 'error',
      value: { code: 'PERMISSION_DENIED', reason: ErrorReason.REMOVED },
    });
    await connected;
  });

  it('recovers even if every app callback throws, and still reports the errors', async () => {
    const uncaught: unknown[] = [];
    const onUncaught = (e: unknown): void => void uncaught.push(e);
    const others = process.listeners('uncaughtException');
    process.removeAllListeners('uncaughtException');
    process.on('uncaughtException', onUncaught);
    try {
      const boom = (): never => {
        throw new Error('app bug');
      };
      const h = setup({ onStatus: boom, onError: boom });
      h.room.subscribe(boom);
      const connected = h.room.connect();
      await h.at(0).accept();
      h.at(0).joined(2n);
      await connected;
      h.at(0).handlers?.onClose();
      await vi.advanceTimersByTimeAsync(100);
      await h.at(1).accept();
      h.at(1).joined(2n);
      expect(h.room.isLive()).toBe(true);
      h.at(1).event(9n, 'peer', 1n);
      await vi.advanceTimersByTimeAsync(100);
      expect(h.dials).toHaveLength(3);
      h.room.close();
      vi.useRealTimers();
      await new Promise((r) => setTimeout(r, 5));
      expect(uncaught.length).toBeGreaterThan(0);
    } finally {
      process.removeListener('uncaughtException', onUncaught);
      for (const l of others) process.on('uncaughtException', l);
    }
  });

  it('spreads the default backoff so a class does not re-dial in one instant', async () => {
    const delays = new Set<number>();
    for (let i = 0; i < 20; i++) {
      const dials: number[] = [];
      const room = new Room({
        dial: () => {
          dials.push(Date.now());
          throw new Error('down');
        },
        roomId: 'r',
      });
      void room.connect().catch(() => undefined);
      while (dials.length < 2) await vi.advanceTimersByTimeAsync(1);
      const [a = 0, b = 0] = dials;
      expect(b - a).toBeGreaterThanOrEqual(50);
      expect(b - a).toBeLessThanOrEqual(101);
      delays.add(b - a);
      room.close();
    }
    expect(delays.size).toBeGreaterThan(5);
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
