import { ServerMessageSchema } from '@aether-rt/protocol';
import { create, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { type ClientOptions, createClient, type TokenAnswer } from './client.js';
import { defaultPlatform, type Platform, type SocketHeaders } from './platform.js';
import { Room } from './room.js';
import { CLOSE_TOKEN_ENDED, type DialContext, type Dialer, type Transport } from './transport.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);

const handlers = { onMessage: () => undefined, onClose: () => undefined };
const TOKEN_ENDED: DialContext = { lastClose: { code: CLOSE_TOKEN_ENDED, reason: '' } };

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;

/** The other end: writes down who comes, and lets them in or not. */
class Door {
  mode: 'open' | 'refuse' | 'silent' = 'open';
  readonly visits: { url: string; headers: SocketHeaders | undefined }[] = [];
  readonly sockets: WebSocket[] = [];
  /** Which of them we closed. */
  readonly closed: number[] = [];

  openSocket = (url: string, headers?: SocketHeaders): WebSocket => {
    this.visits.push({ url, headers });
    const socket = {
      send: () => this.answer({ case: 'joined', value: { clientId: 'me', snapshot: {} } }),
      close: () => void this.closed.push(this.sockets.indexOf(socket)),
    } as unknown as WebSocket;
    this.sockets.push(socket);
    const { mode } = this;
    queueMicrotask(() => {
      if (mode === 'open') socket.onopen?.({} as Event);
      if (mode === 'refuse') socket.onclose?.({ code: 1006 } as CloseEvent);
    });
    return socket;
  };

  answer(body: Reply): void {
    const data = toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })).slice();
    const socket = this.sockets.at(-1);
    queueMicrotask(() => void socket?.onmessage?.({ data: data.buffer } as MessageEvent));
  }

  /** The tokens that were shown, wherever they travelled. */
  tokens(): (string | null | undefined)[] {
    return this.visits.map(
      ({ url, headers }) =>
        headers?.Authorization?.replace('Bearer ', '') ??
        new URL(url).searchParams.get('access_token'),
    );
  }
}

/** Answers t1, t2, … */
function minting(expiresInSeconds?: number) {
  let n = 0;
  return vi.fn<ClientOptions['getToken']>(() =>
    Promise.resolve({ token: `t${++n}`, expiresInSeconds }),
  );
}

function setup(options: Partial<ClientOptions> = {}) {
  const door = new Door();
  const getToken = options.getToken ?? minting();
  const { platform, ...rest } = options;
  const client = createClient({
    url: 'wss://rt.example/v1/ws',
    ...rest,
    getToken,
    platform: { openSocket: door.openSocket, ...platform },
  });
  const dial = client.dialer('maths');
  const open = (context?: DialContext, d: Dialer = dial): Promise<Transport> => {
    const t = d(context);
    return t.open({ ...handlers, openSocket: door.openSocket }).then(() => t);
  };
  return { door, getToken, client, dial, open };
}

describe('where the token travels', () => {
  it('in a header where the platform sends headers', async () => {
    const { door, open } = setup({ platform: { sendsHeaders: () => true } });
    await open();
    expect(door.visits).toEqual([
      { url: 'wss://rt.example/v1/ws', headers: { Authorization: 'Bearer t1' } },
    ]);
  });

  it.each([
    ['wss://rt.example/v1/ws', 'wss://rt.example/v1/ws?access_token=a%2Bb%26c%3D'],
    ['wss://rt.example/v1/ws?x=1', 'wss://rt.example/v1/ws?x=1&access_token=a%2Bb%26c%3D'],
  ])('in the address where it does not: %s', async (url, visited) => {
    const platform = { sendsHeaders: () => false };
    const { door, open } = setup({ url, platform, getToken: () => 'a+b&c=' });
    await open();
    expect(door.visits).toEqual([{ url: visited, headers: undefined }]);
  });

  it('Node sends headers', () => {
    expect(defaultPlatform.sendsHeaders()).toBe(true);
  });

  it('React Native does, whose window is the global object', () => {
    vi.stubGlobal('process', { env: {} });
    vi.stubGlobal('window', globalThis);
    vi.stubGlobal('navigator', { product: 'ReactNative' });
    expect(defaultPlatform.sendsHeaders()).toBe(true);
  });

  it('React Native does, even if some library made up a document', () => {
    vi.stubGlobal('process', { env: {} });
    const target = { addEventListener: () => undefined };
    vi.stubGlobal('window', { ...target, document: target });
    vi.stubGlobal('navigator', { product: 'ReactNative' });
    expect(defaultPlatform.sendsHeaders()).toBe(true);
  });

  it('a page does not, not even in a desktop app that has Node as well', () => {
    const target = { addEventListener: () => undefined };
    vi.stubGlobal('window', { ...target, document: target });
    expect(defaultPlatform.sendsHeaders()).toBe(false);
  });

  it('a web worker does not, nor does anything unknown', () => {
    vi.stubGlobal('process', undefined);
    vi.stubGlobal('navigator', { product: 'Gecko' });
    expect(defaultPlatform.sendsHeaders()).toBe(false);
    vi.stubGlobal('process', { env: {}, versions: {} }); // what a bundler makes up
    expect(defaultPlatform.sendsHeaders()).toBe(false);
    vi.stubGlobal('navigator', undefined);
    expect(defaultPlatform.sendsHeaders()).toBe(false);
  });
});

describe('how long a token is kept', () => {
  it('while it is fresh: for the first half of its life', async () => {
    const { door, open } = setup({ getToken: minting(3600) });
    await open();
    await settle(29 * 60_000);
    await open();
    await settle(2 * 60_000);
    await open();
    expect(door.tokens()).toEqual(['t1', 't1', 't2']);
  });

  it('counts from before the request, however long that took', async () => {
    let n = 0;
    const getToken = async (): Promise<TokenAnswer> => {
      await new Promise((r) => setTimeout(r, 20_000));
      return { token: `t${++n}`, expiresInSeconds: 60 };
    };
    const { door, open } = setup({ getToken });
    const first = open();
    await settle(20_000);
    await first;
    await settle(11_000);
    const second = open();
    await settle(20_000);
    await second;
    expect(door.tokens()).toEqual(['t1', 't2']);
  });

  it('until it is refused, if nobody says how long it lasts', async () => {
    const { door, open } = setup({ getToken: vi.fn(() => 'only') });
    await open();
    await settle(24 * 3600_000);
    await open();
    expect(door.tokens()).toEqual(['only', 'only']);
  });

  it.each([
    ['a phone that slept, whose own clock stood still', 0, 40 * 60_000],
    ['a time of day that was set back', 40 * 60_000, -3600_000],
  ])('goes by whichever clock moved more: %s', async (_, ticks, day) => {
    let now = 1000;
    const { door, open } = setup({ getToken: minting(3600), platform: { now: () => now } });
    await open();
    now += ticks;
    vi.setSystemTime(Date.now() + day);
    await open();
    expect(door.tokens()).toEqual(['t1', 't2']);
  });

  it('not after the server said that it ended', async () => {
    const { door, open } = setup();
    await open();
    await open({ lastClose: { code: 1006, reason: '' } });
    await open(TOKEN_ENDED);
    await open();
    expect(door.tokens()).toEqual(['t1', 't1', 't2', 't2']);
  });

  it('not after a dial that failed: the token may be why', async () => {
    const { door, open } = setup();
    door.mode = 'refuse';
    await expect(open()).rejects.toThrow('closed before open');
    door.mode = 'open';
    await open();
    expect(door.tokens()).toEqual(['t1', 't2']);
  });

  it('a late failure of an old dial does not cost the new token', async () => {
    const { door, open } = setup();
    door.mode = 'silent';
    const old = open().catch(() => undefined);
    await settle();
    door.mode = 'open';
    await open(TOKEN_ENDED);
    door.sockets[0]?.onclose?.({ code: 1006 } as CloseEvent);
    await old;
    await open();
    expect(door.tokens()).toEqual(['t1', 't2', 't2']);
  });
});

describe('a slow or broken sign-in', () => {
  it('that answers after its dial was given up serves the next one', async () => {
    const give: ((t: TokenAnswer) => void)[] = [];
    const getToken = vi.fn(() => new Promise<TokenAnswer>((resolve) => give.push(resolve)));
    const { door, dial, open } = setup({ getToken });
    const first = open();
    await settle();
    give[0]?.('t1');
    await first;

    const slow = dial(TOKEN_ENDED);
    const opening = slow.open({ ...handlers, openSocket: door.openSocket });
    await settle();
    slow.close();
    give[1]?.('t2');
    await expect(opening).rejects.toThrow('closed before open');
    expect(door.tokens(), 'no socket for a dial that was given up').toEqual(['t1']);

    // No new connection was let in, so the Room still says that the token ended. That was t1.
    await open(TOKEN_ENDED);
    expect(door.tokens()).toEqual(['t1', 't2']);
    expect(getToken).toHaveBeenCalledTimes(2);
  });

  it('that fails is tried again', async () => {
    const getToken = vi
      .fn<ClientOptions['getToken']>()
      .mockRejectedValueOnce(new Error('503'))
      .mockImplementationOnce(() => {
        throw new Error('not even a promise');
      })
      .mockResolvedValue('t1');
    const { client, door } = setup({ getToken });
    const room = new Room({ client, roomId: 'maths', reconnectDelayMs: () => 1000 });
    const connected = room.connect();
    await settle(2000);
    await connected;
    expect(getToken).toHaveBeenCalledTimes(3);
    expect(door.tokens()).toEqual(['t1']);
    room.close();
  });

  it.each([{}, { token: '' }, '', { token: 7 }])('%j is no token: says so once', async (answer) => {
    const getToken = vi.fn(() => answer as TokenAnswer);
    const { client, door } = setup({ getToken });
    const onError = vi.fn();
    const room = new Room({ client, roomId: 'maths', onError });
    room.connect().catch(() => undefined);
    await settle(20_000);
    expect(getToken.mock.calls.length).toBeGreaterThan(3); // it may be a slip of the backend
    expect(onError.mock.calls).toEqual([
      ['no_token', expect.stringContaining('getToken gave no token') as string],
    ]);
    expect(door.visits).toEqual([]);
    room.close();
  });
});

describe('a Room with a client', () => {
  const none = undefined as unknown as null; // `session?.token` in an app without types
  it.each([null, none])('signed out (%s): it closes for good and stops asking', async (answer) => {
    const getToken = minting();
    const { client, door } = setup({ getToken });
    const room = new Room({ client, roomId: 'maths' });
    await room.connect();
    getToken.mockResolvedValue(answer);
    door.sockets[0]?.onclose?.({ code: CLOSE_TOKEN_ENDED, reason: '' } as CloseEvent);
    await settle(60_000);
    expect(room.status()).toBe('closed');
    expect(room.closeError()).toMatchObject({ name: 'SignInRefusedError' });
    expect(getToken).toHaveBeenCalledTimes(2);
    expect(door.visits).toHaveLength(1);
  });

  it('gets a new token after 4401, and the class goes on', async () => {
    const { client, door } = setup();
    const room = new Room({ client, roomId: 'maths' });
    await room.connect();
    door.sockets[0]?.onclose?.({ code: 1006, reason: '' } as CloseEvent);
    await settle(1000);
    door.sockets[1]?.onclose?.({ code: CLOSE_TOKEN_ENDED, reason: '' } as CloseEvent);
    await settle(1000);
    expect(room.status()).toBe('live');
    expect(door.tokens()).toEqual(['t1', 't1', 't2']);
    room.close();
  });

  it('asks for a token for its own room, and shares it with no other Room', async () => {
    const { client, door, getToken } = setup();
    const rooms = ['maths', 'physics', 'maths'].map((roomId) => new Room({ client, roomId }));
    for (const room of rooms) await room.connect();
    expect(vi.mocked(getToken).mock.calls).toEqual([
      [{ roomId: 'maths' }],
      [{ roomId: 'physics' }],
      [{ roomId: 'maths' }],
    ]);
    expect(door.tokens()).toEqual(['t1', 't2', 't3']);
    for (const room of rooms) room.close();
  });

  it("uses the client's platform, and its own where it has one", () => {
    const platform: Partial<Platform> = { randomId: () => 'client', now: () => 1 };
    const { client } = setup({ platform });
    const room = new Room({ client, roomId: 'maths', platform: { now: () => 2 } });
    expect([room.platform.randomId(), room.platform.now()]).toEqual(['client', 2]);
    expect(room.platform.inBackground()).toBe(false);
  });

  it.each([true, false])('its own platform decides how the token travels: %s', async (inHeader) => {
    const { client, door } = setup({ platform: { sendsHeaders: () => !inHeader } });
    const own = new Door();
    const platform = { openSocket: own.openSocket, sendsHeaders: () => inHeader };
    const room = new Room({ client, roomId: 'maths', platform });
    await room.connect();
    expect(door.visits).toEqual([]);
    expect(own.tokens()).toEqual(['t1']);
    expect(own.visits[0]?.headers !== undefined).toBe(inHeader);
    room.close();
  });

  it('closes its socket when it is closed, and when a dial takes too long', async () => {
    const { client, door } = setup();
    door.mode = 'silent';
    const room = new Room({ client, roomId: 'maths', responseTimeoutMs: 1000 });
    const connected = room.connect();
    await settle(900);
    door.mode = 'open';
    await settle(300);
    await connected;
    expect(door.closed).toEqual([0]);
    room.close();
    expect(door.closed).toEqual([0, 1]);
  });

  it('refuses to send before it is open', () => {
    expect(() => setup().dial().send(new Uint8Array())).toThrow('before open');
  });
});
