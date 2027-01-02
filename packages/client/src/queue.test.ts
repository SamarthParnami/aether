import {
  type ClassroomState,
  classroomToRoomState,
  ClientMessageSchema,
  emptyClassroom,
  type Event,
  type EventBody,
  EventBodySchema,
  EventSchema,
  foldClassroom,
  NackReason,
  RoomStatus_Status,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, equals, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  CommitUnconfirmedError,
  MAX_WAITING_COMMITS,
  NackError,
  QueueFullError,
  Room,
  type RoomOptions,
} from './room.js';
import type { Transport, TransportHandlers } from './transport.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
type Kind = NonNullable<MessageInitShape<typeof EventBodySchema>['kind']>;
const body = (kind: Kind): EventBody => create(EventBodySchema, { kind });

const slide = (slideIndex: number) =>
  body({ case: 'slideSet', value: { deckId: 'd', slideIndex } });
const mute = (participantId: string, muted: boolean) =>
  body({ case: 'muteSet', value: { participantId, muted } });
const hand = (participantId: string, raised: boolean) =>
  body({ case: 'handRaise', value: { participantId, raised } });
const removal = (participantId: string, removed: boolean) =>
  body({ case: 'removalSet', value: { participantId, removed } });
const kv = (key: string, value: string) =>
  body({ case: 'kvSet', value: { key, value: new TextEncoder().encode(value) } });
const pin = (muted: boolean, reason: string) =>
  body({
    case: 'adminOverride',
    value: { reason, action: { case: 'mute', value: { participantId: 'sam', muted } } },
  });

/** One write, readable: `slide 3`, `mute sam true`, `kv topic x`, `pin noisy`. */
function say({ kind }: EventBody): string {
  switch (kind.case) {
    case 'slideSet':
      return `slide ${kind.value.slideIndex}`;
    case 'muteSet':
      return `mute ${kind.value.participantId} ${kind.value.muted}`;
    case 'handRaise':
      return `hand ${kind.value.participantId} ${kind.value.raised}`;
    case 'removalSet':
      return `removal ${kind.value.participantId} ${kind.value.removed}`;
    case 'kvSet':
      return `kv ${kind.value.key} ${new TextDecoder().decode(kind.value.value)}`;
    case 'adminOverride':
      return `pin ${kind.value.reason}`;
    default:
      return 'nothing';
  }
}

/** One room's server: a log, the owner's dedup by highest number, and connections that can be lost. */
class Server {
  readonly log: Event[] = [];
  /** Every Commit that arrived, resends too. */
  readonly arrived: { seq: bigint; what: string }[] = [];
  up = true;
  /** While true, whatever arrives is lost, and nobody says so. */
  silent = false;
  acks = true;
  refuse: ((b: EventBody) => NackReason | undefined) | undefined;
  private mark = 0n;
  private handlers: TransportHandlers | undefined;

  dial = (): Transport => {
    let mine: TransportHandlers | undefined;
    return {
      open: (h) => {
        if (!this.up) return Promise.reject(new Error('no network'));
        this.handlers = mine = h;
        return Promise.resolve();
      },
      send: (data) => queueMicrotask(() => mine === this.handlers && this.receive(data)),
      close: () => {
        if (mine === this.handlers) this.handlers = undefined;
      },
    };
  };

  /** Lose the network until `restore`. */
  drop(): void {
    this.up = false;
    const h = this.handlers;
    this.handlers = undefined;
    h?.onClose();
  }
  restore(): void {
    this.up = true;
  }
  status(status: RoomStatus_Status): void {
    this.push({ case: 'roomStatus', value: { roomId: 'r', status } });
  }
  push(reply: Reply): void {
    const m = create(ServerMessageSchema, { body: reply });
    this.handlers?.onMessage(toBinary(ServerMessageSchema, m));
  }
  written(): string[] {
    return this.log.map((e) => (e.body ? say(e.body) : ''));
  }
  private receive(data: Uint8Array): void {
    if (this.silent) return;
    const m = fromBinary(ClientMessageSchema, data).body;
    const value = { roomId: 'r', clientId: 'me', currentSeq: BigInt(this.log.length) };
    if (m.case === 'ping') this.push({ case: 'pong', value: { id: m.value.id } });
    if (m.case === 'join' && m.value.fromSeq === 0n) {
      const state = classroomToRoomState(foldAll(this.log.map((e) => e.body)));
      const snapshot = { roomSeq: value.currentSeq, state };
      this.push({ case: 'joined', value: { ...value, snapshot, lastClientSeq: this.mark } });
    } else if (m.case === 'join') {
      this.push({ case: 'joined', value });
      for (const e of this.log.slice(Number(m.value.fromSeq))) this.event(e);
    }
    if (m.case !== 'commit' || !m.value.body) return;
    const { clientSeq, body: written } = m.value;
    this.arrived.push({ seq: clientSeq, what: say(written) });
    const reason = this.refuse?.(written);
    if (reason !== undefined)
      return this.push({ case: 'nack', value: { roomId: 'r', clientSeq, reason } });
    if (clientSeq <= this.mark) return;
    this.mark = clientSeq;
    const e = create(EventSchema, {
      roomSeq: BigInt(this.log.length + 1),
      originClientId: 'me',
      originClientSeq: clientSeq,
      body: written,
    });
    this.log.push(e);
    if (this.acks) this.event(e);
  }
  private event(value: Event): void {
    this.push({ case: 'event', value });
  }
}

const foldAll = (bodies: (EventBody | undefined)[]): ClassroomState =>
  bodies.reduce((s, b) => (b ? foldClassroom(s, b) : s), emptyClassroom());

async function setup(options: Partial<RoomOptions> = {}) {
  const server = new Server();
  const room = new Room({
    dial: server.dial,
    roomId: 'r',
    reconnectDelayMs: () => 100,
    ...options,
  });
  /** How each write ended, in the order in which they did. */
  const ended: string[] = [];
  const write = (...bodies: EventBody[]): void => {
    for (const b of bodies)
      room.commit(b).then(
        () => ended.push(say(b)),
        (e: Error) => ended.push(`${say(b)}: ${e.name}`),
      );
  };
  await room.connect();
  return { server, room, ended, write };
}

describe('of the writes made while the room is not live', () => {
  it('only the newest slide is sent, and every caller hears', async () => {
    const { server, room, ended, write } = await setup();
    server.drop();
    write(slide(1), slide(2), slide(3), slide(4), slide(5));
    expect(room.pendingCommits()).toBe(1);
    await settle(500);
    expect(ended).toEqual([]);
    server.restore();
    await settle(100);
    expect(server.arrived).toEqual([{ seq: 5n, what: 'slide 5' }]);
    expect(ended).toEqual(['slide 1', 'slide 2', 'slide 3', 'slide 4', 'slide 5']);
    expect(room.pendingCommits()).toBe(0);
    room.close();
  });

  it('that goes for each person and each key by itself', async () => {
    const { server, room, write } = await setup();
    server.drop();
    write(removal('sam', true), removal('ada', true), removal('sam', false));
    write(mute('sam', true), mute('ada', true), hand('sam', true), hand('ada', true));
    write(kv('sam', '1'), kv('ada', '1'), kv('slideSet', '1'), slide(1));
    write(mute('sam', false), hand('ada', false), kv('sam', '2'));
    server.restore();
    await settle(100);
    expect(server.written()).toEqual([
      ...[
        'removal ada true',
        'removal sam false',
        'mute ada true',
        'hand sam true',
        'kv ada 1',
        'kv slideSet 1',
        'slide 1',
      ],
      ...['mute sam false', 'hand ada false', 'kv sam 2'],
    ]);
    room.close();
  });

  it('the newest goes to the back, so the order between different things holds', async () => {
    const { server, room, write } = await setup();
    server.drop();
    write(slide(1), hand('sam', true), slide(2), kv('topic', 'x'));
    server.restore();
    await settle(100);
    expect(server.arrived).toEqual([
      { seq: 2n, what: 'hand sam true' },
      { seq: 3n, what: 'slide 2' },
      { seq: 4n, what: 'kv topic x' },
    ]);
    room.close();
  });

  it('one that was sent even once is never replaced: it may be in the log', async () => {
    const { server, room, ended, write } = await setup();
    server.acks = false;
    write(slide(1));
    await settle();
    server.drop();
    server.acks = true;
    write(slide(2), slide(3));
    expect(room.pendingCommits()).toBe(2);
    server.restore();
    await settle(100);
    expect(server.arrived.map((a) => a.seq)).toEqual([1n, 3n]);
    expect(server.written()).toEqual(['slide 1', 'slide 3']);
    expect(ended).toEqual(['slide 1', 'slide 2', 'slide 3']);
    room.close();
  });

  it('nor one that was sent and lost on the way, which goes out again under its own number', async () => {
    const { server, room, write } = await setup();
    server.silent = true;
    write(slide(1));
    await settle();
    server.drop();
    server.silent = false;
    write(slide(2));
    server.restore();
    await settle(100);
    expect(server.arrived).toEqual([
      { seq: 1n, what: 'slide 1' },
      { seq: 2n, what: 'slide 2' },
    ]);
    room.close();
  });

  it('nor one that the server answered with "not now": the owner may have stored it', async () => {
    const { server, room, write } = await setup();
    server.refuse = () => NackReason.UNAVAILABLE;
    write(slide(1));
    await settle();
    server.drop();
    write(slide(2));
    server.refuse = undefined;
    server.restore();
    await settle(100);
    expect(server.arrived.map((a) => a.seq)).toEqual([1n, 1n, 2n]);
    expect(server.written()).toEqual(['slide 1', 'slide 2']);
    room.close();
  });

  it('admin overrides are all sent, because each has its reason', async () => {
    const { server, room, write } = await setup();
    server.drop();
    write(pin(true, 'noisy'), mute('sam', false), pin(true, 'still noisy'), pin(false, 'quiet'));
    server.restore();
    await settle(100);
    expect(server.written()).toEqual([
      ...['pin noisy', 'mute sam false', 'pin still noisy', 'pin quiet'],
    ]);
    room.close();
  });

  it('so are kinds of write that this version does not know', async () => {
    const { server, room, write } = await setup();
    server.drop();
    write(create(EventBodySchema), create(EventBodySchema));
    server.restore();
    await settle(100);
    expect(server.arrived).toHaveLength(2);
    room.close();
  });

  it('before the first join too', async () => {
    const server = new Server();
    const room = new Room({ dial: server.dial, roomId: 'r' });
    const written = [slide(1), slide(2)].map((b) => room.commit(b));
    await room.connect();
    await Promise.all(written);
    expect(server.arrived).toEqual([{ seq: 2n, what: 'slide 2' }]);
    room.close();
  });

  it('what queued up before anyone noticed the silence counts as well', async () => {
    const { server, room, ended, write } = await setup({ responseTimeoutMs: 1000 });
    server.silent = true;
    write(slide(1), slide(2), slide(3), slide(4));
    expect(room.pendingCommits(), 'still live, as far as anyone knows').toBe(4);
    const shown: number[] = [];
    room.subscribeConnection(() => shown.push(room.pendingCommits()));
    server.up = false;
    await settle(8000);
    expect(room.status()).toBe('reconnecting');
    expect(shown.at(-1), 'the page hears of the shorter queue').toBe(2);
    server.silent = false;
    server.restore();
    await settle(200);
    expect(server.written()).toEqual(['slide 1', 'slide 4']);
    expect(ended).toHaveLength(4);
    room.close();
  });

  it('while the room has no owner, the one on the wire stays and the rest are merged', async () => {
    const { server, room, write } = await setup();
    server.refuse = () => NackReason.UNAVAILABLE;
    write(slide(1), slide(2));
    server.status(RoomStatus_Status.FROZEN);
    write(slide(3), slide(4));
    await settle();
    expect(room.pendingCommits()).toBe(2);
    server.refuse = undefined;
    server.status(RoomStatus_Status.LIVE);
    await settle();
    expect(server.written()).toEqual(['slide 1', 'slide 4']);
    room.close();
  });
});

it('while the room is live, every write is sent', async () => {
  const { server, room, write } = await setup();
  write(slide(1), slide(2), slide(3));
  await settle();
  expect(server.written()).toEqual(['slide 1', 'slide 2', 'slide 3']);
  room.close();
});

describe('a write that was replaced ends as the newest does', () => {
  it('refused', async () => {
    const { server, room, ended, write } = await setup();
    server.refuse = () => NackReason.PERMISSION_DENIED;
    server.drop();
    write(slide(1), hand('sam', true), slide(2));
    const last = room.commit(slide(3)).catch((e: unknown) => e);
    server.restore();
    await settle(100);
    expect(ended).toEqual(['hand sam true: NackError', 'slide 1: NackError', 'slide 2: NackError']);
    expect(await last).toBeInstanceOf(NackError);
    room.close();
  });

  it('never confirmed', async () => {
    const { server, room, ended, write } = await setup({ commitMaxAttempts: 1, commitRetryMs: 10 });
    server.acks = false;
    server.drop();
    write(slide(1), slide(2));
    server.restore();
    await settle(1000);
    const { name } = new CommitUnconfirmedError(1n);
    expect(ended).toEqual([`slide 1: ${name}`, `slide 2: ${name}`]);
    room.close();
  });

  it('closed', async () => {
    const { server, room, ended, write } = await setup();
    server.drop();
    write(slide(1), slide(2));
    room.close();
    await settle();
    expect(ended).toEqual(['slide 1: Error', 'slide 2: Error']);
  });

  it('confirmed by the snapshot we rejoin with', async () => {
    const { server, room, ended, write } = await setup();
    server.drop();
    write(slide(1), slide(2));
    server.acks = false;
    server.restore();
    await settle(100);
    expect(server.written()).toEqual(['slide 2']);
    server.drop();
    server.restore();
    await settle(100);
    expect(ended).toEqual(['slide 1', 'slide 2']);
    room.close();
  });

  it('even after thousands of them', async () => {
    const { server, room, ended, write } = await setup();
    server.drop();
    for (let i = 0; i < 20_000; i++) write(slide(i));
    expect(room.pendingCommits()).toBe(1);
    server.restore();
    await settle(100);
    expect(server.written()).toEqual(['slide 19999']);
    expect(ended).toHaveLength(20_000);
    room.close();
  });
});

describe('the limit', () => {
  const fill = (n: number): EventBody[] => Array.from({ length: n }, (_, i) => kv(`k${i}`, 'x'));

  it('refuses the write after the 500th, and keeps those that wait', async () => {
    const { server, room, ended, write } = await setup();
    server.drop();
    write(...fill(MAX_WAITING_COMMITS));
    const refused = room.commit(slide(1));
    await expect(refused).rejects.toBeInstanceOf(QueueFullError);
    await expect(room.commit(pin(true, 'x'))).rejects.toThrow('500 writes are waiting');
    expect(room.pendingCommits()).toBe(500);
    expect(ended).toEqual([]);

    write(kv('k7', 'newer')); // takes the place of one that waits, so it adds nothing
    expect(room.pendingCommits()).toBe(500);
    server.restore();
    await settle(100);
    write(slide(2));
    await settle();
    expect(server.log).toHaveLength(501);
    expect(server.written().slice(-2)).toEqual(['kv k7 newer', 'slide 2']);
    expect(server.arrived.at(-1)?.seq, 'a refused write uses up no number').toBe(502n);
    expect(ended).toHaveLength(502);
    room.close();
  });

  it('a sent write takes a place, and does not make room for one like it', async () => {
    const { server, room, write } = await setup();
    server.silent = true;
    write(slide(1));
    await settle();
    server.drop();
    write(...fill(MAX_WAITING_COMMITS - 1));
    await expect(room.commit(slide(2))).rejects.toBeInstanceOf(QueueFullError);
    room.close();
  });

  it('counts in a room that has lost its owner, though it is connected', async () => {
    const { server, room, write } = await setup();
    server.silent = true;
    server.status(RoomStatus_Status.FROZEN);
    write(...fill(MAX_WAITING_COMMITS));
    expect(room.status()).toBe('frozen');
    await expect(room.commit(slide(1))).rejects.toBeInstanceOf(QueueFullError);
    room.close();
  });

  it('does not count while the room is live, and drops nothing when it stops being so', async () => {
    const { server, room, ended, write } = await setup();
    write(...fill(MAX_WAITING_COMMITS + 100));
    server.drop();
    await expect(room.commit(slide(1))).rejects.toBeInstanceOf(QueueFullError);
    expect(room.pendingCommits()).toBe(600);
    server.restore();
    await settle(100);
    expect(server.log).toHaveLength(600);
    expect(ended).toHaveLength(600);
    room.close();
  });
});

it('at random: nothing repeats, nobody is left waiting, and the class ends where it would have', async () => {
  for (let seed = 1; seed <= 40; seed++) {
    let x = seed;
    const pick = (n: number): number => (x = (x * 48271) % 2147483647) % n;
    const { server, room, ended, write } = await setup();
    const asked: EventBody[] = [];
    // No hands: raised twice, a hand keeps its first place, and merged it takes the second.
    for (let step = 0; step < 60; step++) {
      const who = ['sam', 'ada'][pick(2)] ?? '';
      const next = [
        slide(step),
        mute(who, pick(2) === 1),
        kv(who, String(step)),
        pin(pick(2) === 1, `r${step}`),
      ][pick(4)];
      if (next) {
        asked.push(next);
        write(next);
      }
      const event = pick(12);
      if (event === 0) server.drop();
      if (event === 1) server.restore();
      if (event === 2) server.acks = !server.acks;
      if (event < 6) await settle(pick(200));
    }
    server.acks = true;
    server.drop();
    server.restore();
    await settle(20_000);
    expect(ended, `seed ${seed}`).toHaveLength(asked.length);
    expect(ended.join()).not.toContain('Error');
    const seqs = server.log.map((e) => e.originClientSeq);
    expect(seqs).toEqual([...new Set(seqs)].sort((a, b) => Number(a - b)));
    const wanted = foldAll(asked);
    expect(room.getClassroom(), `seed ${seed}`).toEqual(wanted);
    for (const e of server.log)
      expect(asked.some((b) => e.body && equals(EventBodySchema, b, e.body))).toBe(true);
    // Overrides are all there, in order.
    expect(server.written().filter((w) => w.startsWith('pin'))).toEqual(
      asked.map(say).filter((w) => w.startsWith('pin')),
    );
    room.close();
  }
}, 30_000); // it takes half a second, but the machine may be busy
