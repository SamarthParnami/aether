import { ClientMessageSchema, RefreshRefusal, ServerMessageSchema } from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { type ClientOptions, createClient, type TokenAnswer } from './client.js';
import { Room, type RoomOptions } from './room.js';
import { CLOSE_TOKEN_ENDED } from './transport.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => vi.useRealTimers());
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);
const MIN = 60_000;
const HOUR = 60 * MIN;

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;

/**
 * A server as far as tokens go: it says how long the one that counts has left, closes the connection
 * when that is over, and takes a new one unless told to refuse it.
 */
class Server {
  /** When each token ends. One that is not in here is not good. */
  readonly ends = new Map<string, number>();
  /** The tokens of every dial, and those that were handed over on an open connection. */
  readonly dialled: string[] = [];
  readonly handed: { token: string; at: number }[] = [];
  refusal: RefreshRefusal | 'says nothing' = RefreshRefusal.UNSPECIFIED;
  /** Too old to take a new token, or to say when one ends. */
  old = false;
  private socket: WebSocket | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;

  openSocket = (_: string, headers?: Record<string, string>): WebSocket => {
    const token = headers?.Authorization?.replace('Bearer ', '') ?? '';
    this.dialled.push(token);
    const socket = {
      send: (data: Uint8Array) => this.receive(data, token),
      close: () => this.forget(),
    } as unknown as WebSocket;
    queueMicrotask(() => {
      if ((this.ends.get(token) ?? 0) <= Date.now())
        return void socket.onclose?.({ code: 1006 } as CloseEvent);
      this.socket = socket;
      this.count(token);
      socket.onopen?.({} as Event);
    });
    return socket;
  };

  drop(code = 1006): void {
    const { socket } = this;
    this.forget();
    socket?.onclose?.({ code, reason: '' } as CloseEvent);
  }

  private forget(): void {
    clearTimeout(this.timer);
    this.socket = undefined;
  }

  private left = (token: string): number =>
    this.old ? 0 : Math.max(1, Math.floor(((this.ends.get(token) ?? 0) - Date.now()) / 1000));

  private count(token: string): void {
    clearTimeout(this.timer);
    const ms = (this.ends.get(token) ?? 0) - Date.now();
    if (ms < 0x7fffffff) this.timer = setTimeout(() => this.drop(CLOSE_TOKEN_ENDED), ms);
  }

  private receive(data: Uint8Array, first: string): void {
    const { body } = fromBinary(ClientMessageSchema, data);
    if (body.case === 'join')
      this.say({
        case: 'joined',
        value: { clientId: 'me', snapshot: {}, tokenExpiresInSeconds: this.left(first) },
      });
    if (body.case !== 'refresh') return;
    const { token } = body.value;
    this.handed.push({ token, at: Date.now() });
    if (this.refusal === 'says nothing') return;
    if (this.refusal === RefreshRefusal.UNSPECIFIED) this.count(token);
    this.say({
      case: 'refreshed',
      value: { refusal: this.refusal, tokenExpiresInSeconds: this.left(token) },
    });
  }

  private say(body: Reply): void {
    const data = toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })).slice();
    const { socket } = this;
    queueMicrotask(() => void socket?.onmessage?.({ data: data.buffer } as MessageEvent));
  }
}

interface World {
  /** What a token lasts, in ms. */
  life?: number;
  /** Whether the backend says so, too. */
  says?: boolean;
  /** An older server. */
  old?: boolean;
  options?: Partial<RoomOptions>;
}

/** One person in a room, whose backend answers t1, t2, … */
async function setup({ life = HOUR, says = true, old = false, options = {} }: World = {}) {
  const server = new Server();
  server.old = old;
  let n = 0;
  const mint = (): TokenAnswer => {
    const token = `t${++n}`;
    server.ends.set(token, Date.now() + life);
    return says ? { token, expiresInSeconds: life / 1000 } : token;
  };
  const asked: number[] = []; // when, since the start
  const start = Date.now();
  const answer = vi.fn<ClientOptions['getToken']>(mint);
  const client = createClient({
    url: 'wss://rt.example/v1/ws',
    getToken: (request) => {
      asked.push(Date.now() - start);
      return answer(request);
    },
    platform: { openSocket: server.openSocket, sendsHeaders: () => true },
  });
  const errors: string[] = [];
  const drops: number[] = [];
  const room = new Room({
    keepAliveMs: 0, // thousands of timers in the hours that pass here
    ...options,
    client,
    roomId: 'maths',
    onError: (code, message) => void errors.push(`${code}: ${message}`),
  });
  room.subscribeConnection(() => {
    if (room.status() === 'reconnecting') drops.push(Date.now() - start);
  });
  await room.connect();
  return { server, client, room, answer, mint, asked, errors, drops };
}

describe('a new token on the open connection', () => {
  it('comes before the old one ends, again and again, and nobody is dropped', async () => {
    const { server, room, asked, drops, errors } = await setup();
    await settle(20 * HOUR);
    expect(server.dialled).toEqual(['t1']);
    expect([room.status(), drops, errors]).toEqual(['live', [], []]);
    // Each one after 70% to 85% of an hour.
    expect(asked.length).toBeGreaterThanOrEqual(20 / 0.85);
    asked.slice(1).forEach((at, i) => {
      const after = (at - (asked[i] ?? 0)) / HOUR;
      expect(after).toBeGreaterThan(0.69);
      expect(after).toBeLessThan(0.86);
    });
    expect(server.handed.map(({ token }) => token)).toEqual(
      asked.slice(1).map((_, i) => `t${i + 2}`),
    );
    room.close();
  });

  it('a class that came together does not ask together', async () => {
    const people = await Promise.all(Array.from({ length: 200 }, () => setup()));
    await settle(0.9 * HOUR);
    const at = people.map(({ asked }) => (asked[1] ?? NaN) / MIN).sort((a, b) => a - b);
    expect(at[0]).toBeGreaterThanOrEqual(42);
    expect(at.at(-1)).toBeLessThanOrEqual(51);
    // Nine minutes, and a fifth of the class in each fifth of them: 40, with a standard deviation of 5.7.
    for (let fifth = 0; fifth < 5; fifth++) {
      const from = 42 + fifth * 1.8;
      const count = at.filter((t) => t >= from && t < from + 1.8).length;
      expect(count).toBeGreaterThan(12);
      expect(count).toBeLessThan(68);
    }
    for (const { room } of people) room.close();
  });

  it('serves the next reconnect too', async () => {
    const { server, room } = await setup();
    await settle(55 * MIN); // t2 is less than a quarter of an hour old
    server.drop();
    await settle(1000);
    expect(server.dialled).toEqual(['t1', 't2']);
    room.close();
  });

  it('counts the time that a token was used before a reconnect', async () => {
    const { server, room, asked } = await setup();
    await settle(25 * MIN);
    server.drop();
    await settle(1000);
    expect(server.dialled).toEqual(['t1', 't1']);
    await settle(0.69 * HOUR - 25 * MIN);
    expect(asked).toHaveLength(1);
    await settle(0.17 * HOUR);
    expect(asked).toHaveLength(2);
    room.close();
  });

  it('comes soon, but not for a whole class at once, when a token is old already', async () => {
    // Nobody said how long it lasts, so it is used again for as long as it is good.
    const people = await Promise.all(Array.from({ length: 100 }, () => setup({ says: false })));
    await settle(41 * MIN);
    for (const { room } of people) room.pause();
    await settle(13 * MIN);
    for (const { room } of people) room.resume();
    await settle(3 * MIN + 1000); // half of the six minutes that are left
    const waits = people.map(({ asked }) => (asked[1] ?? NaN) / MIN - 54).sort((a, b) => a - b);
    expect(waits[0]).toBeGreaterThanOrEqual(0);
    expect(waits[0]).toBeLessThan(0.5);
    expect(waits.at(-1)).toBeGreaterThan(2.5);
    for (const { server, room } of people) {
      expect(server.dialled).toEqual(['t1', 't1']);
      expect(server.handed).toHaveLength(1);
      room.close();
    }
  });
});

describe('when the new token does not come', () => {
  it('the old one serves, and it is asked again now and then until one does', async () => {
    const { server, room, answer, mint, asked, drops, errors } = await setup();
    answer.mockRejectedValue(new Error('503'));
    await settle(0.89 * HOUR);
    const tries = asked.length - 1;
    expect(tries).toBeGreaterThanOrEqual(1);
    expect(tries).toBeLessThanOrEqual(4); // at least 5% of its life apart
    answer.mockImplementation(mint);
    await settle(0.1 * HOUR);
    expect(server.handed).toHaveLength(1);
    await settle(0.5 * HOUR);
    expect([server.dialled, room.status(), drops, errors]).toEqual([['t1'], 'live', [], []]);
    room.close();
  });

  it('at all, the connection ends with the old one, as it always did', async () => {
    const { server, room, answer, mint, drops } = await setup();
    answer.mockRejectedValue(new Error('503'));
    await settle(HOUR);
    expect(drops).toEqual([HOUR]);
    expect(room.lastClose()?.code).toBe(CLOSE_TOKEN_ENDED);
    answer.mockImplementation(mint);
    await settle(10_000);
    expect([server.dialled, room.status()]).toEqual([['t1', 't2'], 'live']);
    room.close();
  });

  it('because nobody answers: it asks again, and takes what comes first', async () => {
    const { server, room, answer, mint, asked } = await setup();
    let late: (token: TokenAnswer) => void = () => undefined;
    answer.mockReturnValueOnce(new Promise((resolve) => (late = resolve)));
    answer.mockReturnValueOnce(new Promise(() => undefined));
    while (asked.length < 3) await settle(MIN);
    late(mint());
    await settle();
    expect(server.handed.map(({ token }) => token)).toEqual(['t2']);
    room.close();
  });

  it('because nobody answers in time: what the old question brings no longer matters', async () => {
    const { server, room, answer, mint } = await setup();
    for (const [handed, late] of [
      [1, () => null], // signed out, it said, before the user signed in again
      [2, mint], // nor may an old token take the place of a newer one
    ] as const) {
      let say: (answer: TokenAnswer) => void = () => undefined;
      answer.mockReturnValueOnce(new Promise((resolve) => (say = resolve)));
      while (server.handed.length < handed) await settle(MIN);
      say(late());
      await settle(1000);
      expect(room.status()).toBe('live');
      expect(server.handed).toHaveLength(handed);
    }
    room.close();
  });

  it('because the user is signed out: the room closes at once', async () => {
    const { room, answer } = await setup();
    answer.mockResolvedValue(null);
    await settle(0.86 * HOUR);
    expect(room.status()).toBe('closed');
    expect(room.closeError()).toMatchObject({ name: 'SignInRefusedError' });
  });

  it('because the app made a mistake: it hears so once', async () => {
    const { room, answer, asked, errors } = await setup();
    answer.mockResolvedValue({} as TokenAnswer);
    await settle(0.99 * HOUR);
    expect(asked.length).toBeGreaterThan(2);
    expect(errors).toEqual([expect.stringMatching(/^no_token: /)]);
    room.close();
  });
});

describe('when the server refuses the new token', () => {
  it('the app hears why, the old one serves, and the refused one is not offered again', async () => {
    const { server, room, asked, errors, drops } = await setup();
    server.refusal = RefreshRefusal.OTHER_PERSON;
    while (server.handed.length === 0) await settle(MIN);
    expect(errors).toEqual(['token_refused: the server did not take the new token: OTHER_PERSON']);
    expect([room.status(), drops]).toEqual(['live', []]);
    server.drop();
    await settle(1000);
    expect(server.dialled).toEqual(['t1', 't3']);
    expect(asked).toHaveLength(3);
    room.close();
  });

  it('because it cannot tell just now: it is tried again, and nobody is alarmed', async () => {
    const { server, room, errors, drops } = await setup();
    server.refusal = RefreshRefusal.UNAVAILABLE;
    while (server.handed.length === 0) await settle(MIN);
    server.refusal = RefreshRefusal.UNSPECIFIED;
    await settle(HOUR);
    expect([errors, drops]).toEqual([[], []]);
    room.close();
  });

  it('for a reason that this version does not know', async () => {
    const { server, room, errors } = await setup();
    server.refusal = 99 as RefreshRefusal;
    while (server.handed.length === 0) await settle(MIN);
    expect(errors[0]).toMatch(/^token_refused: .*99$/);
    room.close();
  });

  it('without a word: it is tried again', async () => {
    const { server, room, drops } = await setup();
    server.refusal = 'says nothing';
    while (server.handed.length === 0) await settle(MIN);
    server.refusal = RefreshRefusal.UNSPECIFIED;
    await settle(HOUR);
    expect(drops).toEqual([]);
    room.close();
  });
});

describe('it does not ask', () => {
  it('an older server, which would not know what to do with a new token', async () => {
    const { server, room, asked, drops } = await setup({ old: true });
    await settle(0.99 * HOUR);
    expect([asked, server.handed, drops]).toEqual([[0], [], []]);
    await settle(0.1 * HOUR);
    expect([server.dialled, room.status()]).toEqual([['t1', 't2'], 'live']); // as before
    room.close();
  });

  it('with a dial of the app, which looks after its own tokens', async () => {
    const { server, client, room, asked } = await setup();
    room.close();
    const dial = client.dialer('maths');
    const own = new Room({
      roomId: 'maths',
      platform: client.platform,
      keepAliveMs: 0,
      dial: (context) => ({ ...dial(context), tokens: undefined }),
    });
    await own.connect();
    await settle(0.99 * HOUR);
    expect([asked.length, server.handed.length]).toEqual([2, 0]);
    own.close();
  });

  it('while it has no connection', async () => {
    const { room } = await setup();
    expect(vi.getTimerCount()).toBe(2); // ours, and the server's for the end of the token
    room.pause();
    expect(vi.getTimerCount()).toBe(0);
    room.close();
  });

  it.each([
    ['a token', 't9'],
    ['that they are signed out', null],
  ])('the next connection to take a late answer: %s', async (_, lateAnswer) => {
    const { server, room, answer, asked } = await setup();
    let late: (token: TokenAnswer) => void = () => undefined;
    answer.mockReturnValueOnce(new Promise((resolve) => (late = resolve)));
    while (asked.length < 2) await settle(MIN);
    server.drop();
    await settle(1000);
    expect(server.dialled).toEqual(['t1', 't2']);
    late(lateAnswer);
    await settle(1000);
    expect([server.handed, room.status()]).toEqual([[], 'live']);
    room.close();
  });

  it('after it was closed', async () => {
    const { room, asked } = await setup();
    await settle(30 * MIN);
    room.close();
    await settle(HOUR);
    expect(asked).toHaveLength(1);
  });

  it('at once for a token that lasts longer than a timer can wait', async () => {
    const { server, room, asked } = await setup({ life: 200 * 24 * HOUR });
    await settle(HOUR);
    expect([asked.length, server.handed.length]).toEqual([1, 0]);
    room.close();
  });
});
