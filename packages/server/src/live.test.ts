import {
  type ClientMessage,
  ClientMessageSchema,
  ErrorReason,
  type EventBodySchema,
  NackReason,
  Role,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { checksum } from './aether.js';
import {
  Aether,
  AetherError,
  type LiveRoom,
  type LiveStatus,
  type RoomEvent,
  type RoomSignal,
} from './index.js';

type Say = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
type Body = ClientMessage['body'];
type Kind = NonNullable<MessageInitShape<typeof EventBodySchema>['kind']>;

const secret = ((): string => {
  const body = `aether_sk_${'aB3'.repeat(15).slice(0, 43)}`;
  return body + checksum(body);
})();

/** Aether, as far as a backend in a room sees it: the address for its token, and the WebSocket. */
class FakeAether {
  readonly frames: Body[] = [];
  readonly dials: { url: string; authorization: string | undefined }[] = [];
  tokens = 0;
  /** What the token address says: an error, or nothing for a token. */
  refusal: { status: number; code: string; message: string } | undefined;
  /** Nobody gets a connection. */
  down = false;
  /** What a Join is answered with in place of Joined. */
  joinError: { code: string; message: string; reason?: ErrorReason } | undefined;
  nack: NackReason | undefined;
  deaf = false;
  readonly log: { from: string; kind: Kind }[] = [];
  private socket: FakeSocket | undefined;

  fetch = (url: string): Promise<Response> => {
    expect(url).toBe('http://aether.test/v1/service-token');
    const { refusal } = this;
    const [status, body] = refusal
      ? [refusal.status, refusal]
      : [200, { token: `token-${++this.tokens}`, expiresInSeconds: 300 }];
    return Promise.resolve(new Response(JSON.stringify(body), { status }));
  };

  connect(socket: FakeSocket, url: string, authorization: string | undefined): void {
    this.dials.push({ url, authorization });
    queueMicrotask(() => {
      if (this.down) return socket.onclose?.({ code: 1006, reason: '' });
      this.socket = socket;
      socket.onopen?.({});
    });
  }

  closed(socket: FakeSocket): void {
    if (this.socket === socket) this.socket = undefined;
  }

  get connected(): boolean {
    return this.socket !== undefined;
  }

  drop(): void {
    const { socket } = this;
    this.socket = undefined;
    socket?.onclose?.({ code: 1006, reason: '' });
  }

  say(body: Say): void {
    const data = toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })).slice();
    const { socket } = this;
    queueMicrotask(() => {
      if (this.socket === socket) socket?.onmessage?.({ data: data.buffer });
    });
  }

  /** Somebody writes into the room `r`. */
  write(kind: Kind, from = 'ola', seq = 0n): void {
    this.log.push({ from, kind });
    this.event(this.log.length, seq);
  }

  private event(nth: number, originClientSeq = 0n): void {
    const { from: originClientId, kind } = this.log[nth - 1]!;
    const value = { roomId: 'r', roomSeq: BigInt(nth), originClientId, originClientSeq };
    this.say({ case: 'event', value: { ...value, body: { kind } } });
  }

  of<K extends Body['case']>(what: K): unknown[] {
    return this.frames.filter((f) => f.case === what).map((f) => f.value);
  }

  receive(body: Body): void {
    this.frames.push(body);
    if (this.deaf) return;
    if (body.case === 'ping') this.say({ case: 'pong', value: { id: body.value.id } });
    if (body.case === 'join') {
      const { roomId, fromSeq } = body.value;
      if (this.joinError) return this.say({ case: 'error', value: { ...this.joinError, roomId } });
      const head = BigInt(this.log.length);
      this.say({
        case: 'joined',
        value: {
          roomId,
          clientId: 'me',
          currentSeq: head,
          snapshot: fromSeq === 0n ? { roomSeq: head, state: this.state } : undefined,
        },
      });
      if (fromSeq > 0n) for (let n = Number(fromSeq) + 1; n <= this.log.length; n++) this.event(n);
    }
    if (body.case === 'commit') {
      const { clientSeq, roomId, body: event } = body.value;
      if (this.nack !== undefined)
        return this.say({ case: 'nack', value: { roomId, clientSeq, reason: this.nack } });
      this.write(event!.kind, 'me', clientSeq);
    }
  }

  state: NonNullable<Extract<Say, { case: 'joined' }>['value']['snapshot']>['state'] = {};
}

class FakeSocket {
  binaryType = '';
  onopen?: (e: object) => void;
  onclose?: (e: object) => void;
  onmessage?: (e: object) => void;
  onerror?: (e: object) => void;

  constructor(url: string, options?: { headers?: Record<string, string> }) {
    fake.connect(this, url, options?.headers?.Authorization);
  }
  send(data: Uint8Array): void {
    fake.receive(fromBinary(ClientMessageSchema, data).body);
  }
  close(): void {
    fake.closed(this);
  }
}

let fake: FakeAether;
let aether: Aether;

beforeEach(() => {
  vi.useFakeTimers();
  fake = new FakeAether();
  vi.stubGlobal('WebSocket', FakeSocket);
  vi.stubGlobal('fetch', fake.fetch);
  aether = new Aether({ url: 'http://aether.test', secret });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);

/** What a promise comes to while time passes. */
async function within<T>(ms: number, promise: Promise<T>): Promise<T> {
  promise.catch(() => undefined);
  await settle(ms);
  return Promise.race([
    promise,
    new Promise<never>((_, fail) => queueMicrotask(() => fail(new Error('still waiting')))),
  ]);
}
const join = (options?: { signals?: boolean }, id = 'r'): Promise<LiveRoom> =>
  within(10, aether.room(id).join(options));

async function failure(call: Promise<unknown>): Promise<AetherError> {
  const err = await call.then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(err).toBeInstanceOf(AetherError);
  return err as AetherError;
}

function heard(room: LiveRoom): { events: RoomEvent[]; status: [LiveStatus, AetherError?][] } {
  const events: RoomEvent[] = [];
  const status: [LiveStatus, AetherError?][] = [];
  room.on('event', (e) => events.push(e));
  room.on('status', (now, error) => status.push(error ? [now, error] : [now]));
  return { events, status };
}

describe('join', () => {
  it('connects where the calls go, with a token of its own, and without the signals', async () => {
    const room = await join();
    expect(room.id).toBe('r');
    expect(room.status()).toBe('live');
    expect(fake.dials).toEqual([
      { url: 'ws://aether.test/v1/ws', authorization: 'Bearer token-1' },
    ]);
    expect(fake.of('join')).toMatchObject([{ roomId: 'r', withoutSignals: true, shared: true }]);
  });

  it('asks for the signals if told to', async () => {
    await join({ signals: true });
    expect(fake.of('join')).toMatchObject([{ withoutSignals: false }]);
  });

  it('goes over https as wss', async () => {
    vi.stubGlobal('fetch', () =>
      Promise.resolve(Response.json({ token: 'token-1', expiresInSeconds: 300 })),
    );
    await within(10, new Aether({ url: 'https://aether.test/in/', secret }).room('r').join());
    expect(fake.dials[0]?.url).toBe('wss://aether.test/in/v1/ws');
  });

  it('has all rooms on one connection, which ends with the last of them', async () => {
    const a = await join({}, 'a');
    const b = await join({}, 'b');
    expect(fake.dials).toHaveLength(1);
    a.leave();
    expect(fake.of('leave')).toMatchObject([{ roomId: 'a' }]);
    expect(fake.connected).toBe(true);
    b.leave();
    expect(fake.connected).toBe(false);
    expect(vi.getTimerCount()).toBe(0); // or the process would not end
  });

  it.each([
    ['nothing', ''],
    ['half a character', '\ud83d'],
    // The server would hang up on a frame of that size, and so on all rooms, again and again.
    ['far too long', 'x'.repeat(200_000)],
  ])('refuses a room id that is %s, and sends nothing of it', async (_, id) => {
    await join();
    const before = fake.frames.length;
    expect(await failure(within(10, aether.room(id).join()))).toMatchObject({
      code: 'INVALID_REQUEST',
    });
    expect(fake.frames).toHaveLength(before);
  });

  it('is refused for a room that it is in, and works again after leave', async () => {
    const room = await join();
    expect(await failure(join())).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
    room.leave();
    expect((await join()).status()).toBe('live');
  });

  it.each(['', undefined, 7])('needs the id of a room, and %j is none', async (id) => {
    const joining = aether.room(id as string).join();
    expect(await failure(joining)).toMatchObject({ code: 'INVALID_REQUEST' });
    expect(fake.dials).toEqual([]);
  });

  it('fails at once if Aether does not let this backend in', async () => {
    fake.joinError = { code: 'PERMISSION_DENIED', message: 'not this room' };
    const err = await failure(join());
    expect(err).toMatchObject({ code: 'NOT_ALLOWED', retryable: false });
    expect(err.message).toContain('not this room');
    fake.joinError = undefined;
    await join(); // it holds nothing against the room
  });

  it('fails at once for somebody who was removed', async () => {
    const reason = ErrorReason.REMOVED;
    fake.joinError = { code: 'PERMISSION_DENIED', message: 'removed', reason };
    expect(await failure(join())).toMatchObject({
      code: 'NOT_ALLOWED',
      message: 'removed from the room',
    });
  });

  it('fails at once if Aether has no use for the request', async () => {
    fake.joinError = { code: 'INVALID', message: 'as many rooms as it can' };
    expect(await failure(join())).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
  });

  it('fails at once if the secret is refused, and says so', async () => {
    fake.refusal = { status: 401, code: 'SECRET_REFUSED', message: 'unknown secret' };
    expect(await failure(join())).toMatchObject({
      code: 'SECRET_REFUSED',
      message: 'unknown secret',
      retryable: false,
    });
  });

  describe('gives up after half a minute, and says why:', () => {
    const late = async (): Promise<AetherError> => {
      const joining = aether.room('r').join();
      joining.catch(() => undefined);
      await settle(29_900);
      await expect(within(0, joining)).rejects.toThrow('still waiting');
      const err = await failure(within(200, joining));
      expect(err).toMatchObject({ code: 'UNAVAILABLE', retryable: true });
      await settle(60_000);
      expect(vi.getTimerCount()).toBe(0); // it has really stopped
      return err;
    };

    it('no token', async () => {
      fake.refusal = { status: 503, code: 'UNAVAILABLE', message: 'no key to sign with' };
      expect((await late()).message).toContain('no key to sign with');
    });

    it('no connection, though there are tokens', async () => {
      fake.down = true;
      expect((await late()).message).toContain('WebSockets');
    });

    it('no connection, once there are tokens again', async () => {
      fake.down = true;
      fake.refusal = { status: 503, code: 'UNAVAILABLE', message: 'no key to sign with' };
      setTimeout(() => (fake.refusal = undefined), 10_000);
      expect((await late()).message).toContain('WebSockets');
    });

    it('no answer from the room', async () => {
      fake.joinError = { code: 'UNAVAILABLE', message: 'the room has no server now' };
      expect((await late()).message).toContain('the room has no server now');
    });
  });

  it('gets in late if Aether comes back in that time', async () => {
    fake.down = true;
    const joining = aether.room('r').join();
    await settle(20_000);
    fake.down = false;
    expect((await within(9_000, joining)).status()).toBe('live');
  });
});

describe('what happens in the room', () => {
  const slideSet = (slideIndex: number): Kind => ({
    case: 'slideSet',
    value: { deckId: 'd', slideIndex },
  });
  const value = new Uint8Array([1, 2]);

  it.each<[string, Kind, object]>([
    ['slide', slideSet(3), { deckId: 'd', slideIndex: 3 }],
    [
      'muted',
      { case: 'muteSet', value: { participantId: 'u', muted: true } },
      { participantId: 'u', muted: true },
    ],
    [
      'hand',
      { case: 'handRaise', value: { participantId: 'u', raised: true } },
      { participantId: 'u', raised: true },
    ],
    ['value', { case: 'kvSet', value: { key: 'k', value } }, { key: 'k', value }],
    [
      'removed',
      { case: 'removalSet', value: { participantId: 'u', removed: true } },
      { participantId: 'u', removed: true },
    ],
    [
      'slidePinned',
      {
        case: 'adminOverride',
        value: { reason: 'why', action: { case: 'slide', value: { deckId: 'd', slideIndex: 1 } } },
      },
      { deckId: 'd', slideIndex: 1, reason: 'why' },
    ],
    [
      'slideUnpinned',
      {
        case: 'adminOverride',
        value: {
          reason: 'why',
          action: { case: 'release', value: { target: { case: 'slide', value: true } } },
        },
      },
      { reason: 'why' },
    ],
    [
      'mutePinned',
      {
        case: 'adminOverride',
        value: {
          reason: 'why',
          action: { case: 'mute', value: { participantId: 'u', muted: false } },
        },
      },
      { participantId: 'u', muted: false, reason: 'why' },
    ],
    [
      'muteUnpinned',
      {
        case: 'adminOverride',
        value: {
          reason: 'why',
          action: { case: 'release', value: { target: { case: 'muteParticipantId', value: 'u' } } },
        },
      },
      { participantId: 'u', reason: 'why' },
    ],
  ])('comes as %s', async (type, kind, rest) => {
    const { events } = heard(await join());
    fake.write(kind);
    await settle();
    expect(events).toEqual([{ type, seq: 1, own: false, ...rest }]);
  });

  it('leaves out what this version does not know, and counts on', async () => {
    const { events } = heard(await join());
    fake.write({ case: undefined });
    fake.write({ case: 'adminOverride', value: { reason: 'a new action' } });
    fake.write(slideSet(1));
    await settle();
    expect(events.map((e) => e.seq)).toEqual([3]);
  });

  it('is in the state by the time it is told', async () => {
    const room = await join();
    const seen: unknown[] = [];
    room.on('event', () => seen.push(room.state().slide));
    fake.write(slideSet(1));
    fake.write(slideSet(2));
    await settle();
    expect(seen).toEqual([
      { deckId: 'd', slideIndex: 1 },
      { deckId: 'd', slideIndex: 2 },
    ]);
  });

  it('is told once and in order, also what was missed while the connection was gone', async () => {
    const room = await join();
    const { events, status } = heard(room);
    fake.write(slideSet(1));
    await settle();
    fake.drop();
    expect(room.status()).toBe('waiting');
    fake.write(slideSet(2));
    fake.write(slideSet(3));
    await settle(1_000);
    expect(events.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(status).toEqual([['waiting'], ['live']]);
  });

  it('says when it was away for too long, and has the state', async () => {
    const room = await join();
    let resets = 0;
    room.on('reset', () => resets++);
    fake.write(slideSet(1));
    await settle();
    const snapshot = { roomSeq: 40n, state: { slide: { deckId: 'd', slideIndex: 9 } } };
    fake.deaf = true;
    fake.drop();
    await settle(1_000);
    fake.say({ case: 'joined', value: { roomId: 'r', clientId: 'me', currentSeq: 40n, snapshot } });
    await settle();
    expect(resets).toBe(1);
    expect(room.state().slide).toEqual({ deckId: 'd', slideIndex: 9 });
  });

  it('brings a value that does not hold on to the whole message', async () => {
    const { events } = heard(await join());
    fake.write({ case: 'kvSet', value: { key: 'k', value } });
    await settle();
    const [event] = events;
    expect(event?.type === 'value' && event.value.buffer.byteLength).toBe(value.length);
  });

  it('is no longer told to who has stopped listening', async () => {
    const room = await join();
    const seen: number[] = [];
    const stop = room.on('event', (e) => seen.push(e.seq));
    fake.write(slideSet(1));
    await settle();
    stop();
    fake.write(slideSet(2));
    await settle();
    expect(seen).toEqual([1]);
  });

  it('refuses a listener for something that there is not', async () => {
    const room = await join();
    for (const what of ['events', 'toString'])
      expect(() => room.on(what as 'event', () => undefined)).toThrow(AetherError);
  });

  it('brings signals: where somebody points, who is there, and values', async () => {
    const room = await join({ signals: true });
    const signals: RoomSignal[] = [];
    room.on('signal', (s) => signals.push(s));
    const say = (kind: object): void =>
      fake.say({
        case: 'ephemeral',
        value: { roomId: 'r', originClientId: 'c1', body: { kind } },
      } as Say);
    const cursor = { participantId: 'u', x: 0.5, y: 0.25, slideIndex: 2, hidden: false };
    say({ case: 'cursor', value: cursor });
    const who = { participantId: 'u', leaving: false };
    say({ case: 'presence', value: { ...who, displayName: 'Ola', role: Role.TEACHER } });
    say({ case: 'kvSet', value: { key: 'k', value } });
    say({ case: undefined });
    await settle();
    expect(signals).toEqual([
      { type: 'cursor', clientId: 'c1', ...cursor },
      { type: 'presence', clientId: 'c1', ...who, name: 'Ola', role: 'tutor' },
      { type: 'value', clientId: 'c1', key: 'k', value },
    ]);
  });
});

describe('state', () => {
  it('counts in what an admin has pinned', async () => {
    fake.state = {
      entries: { title: new TextEncoder().encode('Fractions') },
      slide: { deckId: 'd', slideIndex: 4 },
      mutes: { a: true, b: true, c: false },
      raisedHands: ['c', 'a'],
      removed: ['z'],
      overrides: {
        slide: { slide: { deckId: 'pinned', slideIndex: 0 }, reason: 'x' },
        mutes: { b: { muted: false, reason: 'x' }, d: { muted: true, reason: 'x' } },
      },
    };
    const room = await join();
    expect(room.state()).toEqual({
      slide: { deckId: 'pinned', slideIndex: 0 },
      muted: ['a', 'd'],
      raisedHands: ['c', 'a'],
      removed: ['z'],
    });
    expect(Buffer.from(room.value('title')!).toString()).toBe('Fractions');
    expect(room.value('nothing')).toBeUndefined();
    room.value('title')!.fill(0); // theirs to do with as they like
    expect(Buffer.from(room.value('title')!).toString()).toBe('Fractions');
  });

  it('of a new room is empty', async () => {
    expect((await join()).state()).toEqual({
      slide: undefined,
      muted: [],
      raisedHands: [],
      removed: [],
    });
  });
});

describe('a write', () => {
  it('is done when the room has it, and comes back as your own', async () => {
    const room = await join();
    const { events } = heard(room);
    const bytes = new Uint8Array([7]);
    await within(
      10,
      Promise.all([
        room.setSlide({ deckId: 'd', slideIndex: 1 }),
        room.setMuted('u', true),
        room.setHand('u', true),
        room.setValue('title', 'é'),
        room.setValue('raw', bytes),
        room.removeParticipant('u'),
        room.readmitParticipant('u'),
      ]),
    );
    expect(events).toEqual([
      { seq: 1, own: true, type: 'slide', deckId: 'd', slideIndex: 1 },
      { seq: 2, own: true, type: 'muted', participantId: 'u', muted: true },
      { seq: 3, own: true, type: 'hand', participantId: 'u', raised: true },
      { seq: 4, own: true, type: 'value', key: 'title', value: new TextEncoder().encode('é') },
      { seq: 5, own: true, type: 'value', key: 'raw', value: bytes },
      { seq: 6, own: true, type: 'removed', participantId: 'u', removed: true },
      { seq: 7, own: true, type: 'removed', participantId: 'u', removed: false },
    ]);
  });

  it('is checked before it goes out', async () => {
    const room = await join();
    const wrong = [
      room.setSlide({ deckId: 'd', slideIndex: -1 }),
      room.setMuted('', true),
      room.setValue('big', 'x'.repeat(65 * 1024)),
    ];
    for (const call of wrong)
      expect(await failure(call)).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
    expect((await failure(room.setValue('big', 'x'.repeat(65 * 1024)))).message).toContain('limit');
    expect(fake.of('commit')).toEqual([]);
  });

  it.each([
    [NackReason.PERMISSION_DENIED, 'NOT_ALLOWED', false],
    [NackReason.OVERRIDDEN, 'NOT_ALLOWED', false],
    [NackReason.INVALID, 'INVALID_REQUEST', false],
    [NackReason.RATE_LIMITED, 'UNAVAILABLE', true],
  ])('that Aether answers with Nack %i fails with %s', async (nack, code, retryable) => {
    const room = await join();
    fake.nack = nack;
    expect(await failure(within(10, room.setHand('u', true)))).toMatchObject({ code, retryable });
  });

  it('waits while the connection is gone, and then counts once', async () => {
    const room = await join();
    fake.down = true;
    fake.drop();
    const write = room.setHand('u', true);
    await settle(2_000);
    expect(fake.log).toHaveLength(0);
    fake.down = false;
    await within(6_000, write);
    expect(fake.log).toHaveLength(1);
  });

  it('is refused if too many wait already, and may be tried again', async () => {
    const room = await join();
    fake.down = true;
    fake.drop();
    const waiting = Array.from({ length: 500 }, (_, n) => room.setValue(`k${n}`, ''));
    for (const write of waiting) write.catch(() => undefined);
    await settle();
    expect(await failure(room.setValue('one more', ''))).toMatchObject({
      code: 'UNAVAILABLE',
      retryable: true,
    });
  });

  it('that never gets an answer fails, and may be tried again', async () => {
    const room = await join();
    fake.receive = (body) => {
      if (body.case === 'ping') fake.say({ case: 'pong', value: { id: body.value.id } });
    };
    expect(await failure(within(120_000, room.setHand('u', true)))).toMatchObject({
      code: 'UNAVAILABLE',
      retryable: true,
    });
  });

  it('fails once you have left, also one that is under way', async () => {
    const room = await join();
    const { status } = heard(room);
    fake.deaf = true;
    const under = room.setHand('u', true);
    room.leave();
    for (const write of [under, room.setHand('u', true)])
      expect(await failure(write)).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
    expect(status).toEqual([['closed']]); // and no error, since it was you
    expect(room.status()).toBe('closed');
  });
});

describe('a room that ends for good', () => {
  it('says why, and so does each write', async () => {
    const room = await join();
    const { status } = heard(room);
    fake.refusal = { status: 401, code: 'SECRET_REFUSED', message: 'leaked' };
    fake.deaf = true;
    const under = room.setHand('u', true);
    under.catch(() => undefined);
    await settle(200_000); // the token in hand is past its half by then
    fake.drop();
    await settle(1_000);
    expect(status.at(-1)).toEqual(['closed', expect.objectContaining({ code: 'SECRET_REFUSED' })]);
    for (const write of [under, room.setHand('u', true)])
      expect(await failure(write)).toMatchObject({ code: 'SECRET_REFUSED', message: 'leaked' });
    fake.refusal = undefined;
    fake.deaf = false;
    expect((await join()).status()).toBe('live'); // with a new object, once the cause is gone
  });
});

it('shows neither the secret nor a token when it is printed', async () => {
  const { inspect } = await import('node:util');
  const room = await join();
  for (const it of [room, aether, aether.room('r')]) {
    const text = inspect(it, { depth: 20, showHidden: true });
    expect(text).not.toContain(secret);
    expect(text).not.toContain('token-1');
  }
});
