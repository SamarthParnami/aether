import { EphemeralBodySchema, EventBodySchema } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { createClient, type NativeClientOptions, Role, Room } from './index.js';
import { PhoneServer } from './testing/phone.js';
import { AppState, listening, move, Platform } from './testing/react-native.js';

let server: PhoneServer;
beforeEach(() => {
  vi.useFakeTimers();
  // What React Native has: `window` is the global object, with no document and no events.
  vi.stubGlobal('window', globalThis);
  vi.stubGlobal('navigator', { product: 'ReactNative' });
  AppState.currentState = 'active';
  server = new PhoneServer();
});
afterEach(() => {
  expect(server.open()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
  expect(listening(), 'nobody listens to AppState any more').toBe(0);
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Platform.OS = 'ios';
});
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);
/** Time passes and no timer runs, as when iOS stops the app or Android stops its timers. */
const frozen = (ms: number): unknown => vi.setSystemTime(Date.now() + ms);

const kv = (key: string) =>
  create(EventBodySchema, { kind: { case: 'kvSet', value: { key, value: new Uint8Array([1]) } } });

function setup(options: Partial<NativeClientOptions> = {}) {
  const client = createClient({
    url: 'wss://rt.example/v1/ws',
    getToken: () => 'token',
    ...options,
    platform: { openSocket: server.openSocket, ...options.platform },
  });
  return { client, room: (roomId = 'maths') => new Room({ client, roomId }) };
}
async function joined(options: Partial<NativeClientOptions> = {}) {
  const { client, room: make } = setup(options);
  const room = make();
  await room.connect();
  return { client, room };
}
const dials = (): number => server.sockets.length;

it('the token travels in a header', async () => {
  const { room } = await joined();
  expect(server.handshakes).toEqual([
    { url: 'wss://rt.example/v1/ws', headers: { Authorization: 'Bearer token' } },
  ]);
  room.close();
});

describe('in the background', () => {
  it('the connection is closed after 30 seconds, and opened again on return', async () => {
    const { room } = await joined();
    await room.commit(kv('a'));
    move('background');
    await settle(29_900);
    expect(room.status()).toBe('live');
    await settle(200);
    expect(server.open()).toHaveLength(0);
    expect(room.status()).toBe('reconnecting');
    server.append('maths', kv('missed'));
    await settle(3600_000);
    expect(dials(), 'and it stays away').toBe(1);

    const written = room.commit(kv('b'));
    move('active');
    await settle();
    expect(room.status(), 'back at once').toBe('live');
    expect([...room.getState().keys()]).toEqual(['a', 'missed', 'b']);
    await written;
    expect(server.log('maths')).toHaveLength(3);
    room.close();
  });

  it('someone who is back sooner keeps the connection, which is checked at once', async () => {
    const { room } = await joined();
    for (let i = 0; i < 3; i++) {
      move('background');
      await settle(20_000);
      move('active');
      await settle();
    }
    await settle(60_000);
    expect(dials()).toBe(1);
    expect(server.sent().filter((kind) => kind === 'ping').length).toBeGreaterThanOrEqual(3);
    room.close();
  });

  it('iOS stops the app: on return the old connection is not trusted, and replaced at once', async () => {
    const { room } = await joined();
    move('background');
    await settle(5000);
    frozen(10 * 60_000);
    expect(room.status()).toBe('live'); // nobody could do anything
    move('active');
    await settle();
    expect(dials()).toBe(2);
    expect(room.status()).toBe('live');
    expect(server.sent(server.sockets[0]), 'no ping that it would have to wait for').toEqual([
      'join',
    ]);
    room.close();
  });

  it('iOS stops the app for a moment: the connection is kept and checked', async () => {
    const { room } = await joined();
    move('background');
    frozen(20_000);
    move('active');
    await settle();
    expect(dials()).toBe(1);
    expect(server.sent()).toEqual(['join', 'ping']);
    room.close();
  });

  it('Android stops the timers: the first message after 30 seconds closes the connection', async () => {
    const { room } = await joined();
    move('background');
    frozen(29_000);
    server.append('maths', kv('a'));
    expect(room.status()).toBe('live');
    expect(room.getState().has('a')).toBe(true);
    frozen(2000);
    server.append('maths', kv('b'));
    expect(server.open()).toHaveLength(0);
    move('active');
    await settle();
    expect([...room.getState().keys()]).toEqual(['a', 'b']);
    room.close();
  });

  it('someone else being there is message enough: in a quiet class nothing else comes', async () => {
    const { client, room } = await joined();
    move('background');
    frozen(31_000);
    const value = { participantId: 'ola', displayName: 'Ola', role: Role.TEACHER };
    server.ephemeral(
      'maths',
      'ola',
      create(EphemeralBodySchema, { kind: { case: 'presence', value } }),
    );
    expect(server.open()).toHaveLength(0);
    move('active');
    await settle();
    room.close();
  });

  it('a client that has let go of a Room does not listen to it any more', async () => {
    const { client, room } = await joined();
    const { listeners, ephemeralListeners } = room as unknown as Record<
      'listeners' | 'ephemeralListeners',
      { entries: Set<unknown> }
    >;
    const listening = (): number => listeners.entries.size + ephemeralListeners.entries.size;
    const before = listening();
    const detach = client.attach(room);
    expect(listening()).toBeGreaterThan(before);
    detach();
    expect(listening()).toBe(before);
    room.close();
    expect(listening()).toBe(0);
  });

  it.each(['inactive', 'extension', 'unknown'])('%s is not the background', async (state) => {
    const { room } = await joined();
    move(state);
    await settle(120_000);
    expect(room.status()).toBe('live');
    expect(dials()).toBe(1);
    room.close();
  });

  it('nor is it when the audio ends there, or a room opens', async () => {
    AppState.currentState = 'inactive';
    const { client, room } = await joined();
    client.setBackground('stay');
    client.setBackground('close');
    await settle(60_000);
    expect(room.status()).toBe('live');
    room.close();
  });

  it('a goodbye that throws does not keep the connection open', async () => {
    const { client, room } = await joined();
    const late = vi.fn();
    client.platform.onClosing(() => {
      throw new Error('a mistake in the app');
    });
    client.platform.onClosing(late);
    const uncaught = vi.fn();
    process.once('uncaughtException', uncaught);
    move('background');
    await settle(31_000);
    expect(server.open()).toHaveLength(0);
    expect(late).toHaveBeenCalledTimes(1);
    room.close();
    vi.useRealTimers();
    await new Promise((r) => setTimeout(r, 0));
    expect(uncaught).toHaveBeenCalledTimes(1);
    vi.useFakeTimers();
  });

  it('time in the background is not added up over several visits', async () => {
    const { room } = await joined();
    move('background');
    await settle(20_000);
    move('active');
    await settle(1000);
    move('background');
    await settle(20_000);
    expect(room.status()).toBe('live');
    await settle(10_100);
    expect(room.status()).toBe('reconnecting');
    room.close();
  });

  it.each([
    [0, 0, 0],
    [5000, 4900, 5100],
  ])('closeAfterMs: %i', async (closeAfterMs, before, after) => {
    const { room } = await joined({ background: { closeAfterMs } });
    move('background');
    expect(room.status()).toBe('live');
    if (before > 0) await settle(before);
    expect(room.status()).toBe('live');
    await settle(after - before);
    expect(room.status()).toBe('reconnecting');
    room.close();
  });

  it('closeAfterMs: Infinity never closes', async () => {
    const { room } = await joined({ background: { closeAfterMs: Infinity } });
    move('background');
    await settle(3600_000);
    move('active');
    await settle();
    expect(dials()).toBe(1);
    room.close();
  });
});

describe('while class audio plays', () => {
  it('the connection stays, and is checked on return', async () => {
    const { client, room } = await joined();
    client.setBackground('stay');
    move('background');
    await settle(3600_000);
    frozen(60_000);
    server.append('maths', kv('a'));
    expect(room.getState().has('a')).toBe(true);
    move('active');
    await settle();
    expect(dials()).toBe(1);
    expect(server.sent().at(-1)).toBe('ping');
    room.close();
  });

  it('once it ends in the background, the time starts then', async () => {
    const { client, room } = await joined();
    client.setBackground('stay');
    move('background');
    await settle(600_000);
    client.setBackground('close');
    client.setBackground('close');
    await settle(29_900);
    expect(room.status()).toBe('live');
    await settle(200);
    expect(room.status()).toBe('reconnecting');
    room.close();
  });

  it('starting in time keeps the connection; starting later brings it back', async () => {
    const { client, room } = await joined();
    move('background');
    await settle(20_000);
    client.setBackground('stay');
    await settle(60_000);
    expect(room.status()).toBe('live');
    expect(dials()).toBe(1);
    client.setBackground('close');
    await settle(31_000);
    expect(room.status()).toBe('reconnecting');
    client.setBackground('stay');
    await settle();
    expect(room.status()).toBe('live');
    expect(dials()).toBe(2);
    room.close();
  });

  it('said on screen, or with no room open, it only takes effect later', async () => {
    const { client, room: make } = setup();
    client.setBackground('stay');
    client.setBackground('close');
    move('background');
    client.setBackground('stay');
    client.setBackground('close');
    expect(vi.getTimerCount()).toBe(0);
    move('active');
    const room = make();
    await room.connect();
    client.setBackground('stay');
    client.setBackground('close');
    await settle(60_000);
    expect(room.status()).toBe('live');
    room.close();
  });
});

describe('rooms that come and go', () => {
  it('the app may say `stay` just as they are being closed: none is left behind', async () => {
    const { client } = setup();
    const heard = (live: boolean): void => {
      if (!live) client.setBackground('stay');
    };
    const first = new Room({ client, roomId: 'maths', onStatus: heard });
    const second = new Room({ client, roomId: 'physics' });
    await first.connect();
    await second.connect();
    move('background');
    await settle(31_000);
    move('active');
    await settle(1000);
    expect([first.status(), second.status()]).toEqual(['live', 'live']);
    first.close();
    second.close();
  });

  it('one that opens in the background gets its 30 seconds too', async () => {
    AppState.currentState = 'background'; // a notification started the app
    const { room } = await joined();
    expect(room.status()).toBe('live');
    await settle(30_100);
    expect(room.status()).toBe('reconnecting');
    move('active');
    await settle();
    expect(room.status()).toBe('live');
    room.close();
  });

  it('one that opens after the others were closed waits for the return', async () => {
    const { client, room } = await joined();
    move('background');
    await settle(31_000);
    const late = new Room({ client, roomId: 'physics' });
    const connected = late.connect();
    await settle(60_000);
    expect(dials()).toBe(1);
    expect(late.status()).toBe('connecting');
    move('active');
    await connected;
    expect([room.status(), late.status()]).toEqual(['live', 'live']);
    room.close();
    late.close();
  });

  it('all of them are closed and opened together; one that was closed for good stays closed', async () => {
    const { client, room } = await joined();
    const other = new Room({ client, roomId: 'physics' });
    await other.connect();
    room.close();
    expect(listening()).toBeGreaterThan(0);
    move('background');
    await settle(31_000);
    expect(server.open()).toHaveLength(0);
    move('active');
    await settle();
    expect([room.status(), other.status()]).toEqual(['closed', 'live']);
    other.close();
    expect(listening()).toBe(0);
  });

  it('leaving the class while its connection is closed starts the next class afresh', async () => {
    const { client, room } = await joined();
    move('background');
    await settle(31_000);
    room.close();
    move('active');
    const next = new Room({ client, roomId: 'physics' });
    await next.connect();
    expect(next.status()).toBe('live');
    next.close();
  });
});

describe('the network is gone', () => {
  /** How long it waits between tries, once the waits have grown to their limit. */
  async function waits(): Promise<number[]> {
    server.up = false;
    server.dropAll();
    await settle(20_000);
    const at: number[] = [];
    const seen = dials();
    for (let known = seen; at.length < 40; await settle(10))
      if (dials() > known) {
        known = dials();
        at.push(Date.now());
      }
    server.up = true;
    return at.slice(1).map((t, i) => t - (at[i] ?? 0));
  }

  it('on screen it waits at most 2 seconds between tries, and not always the same', async () => {
    const { room } = await joined();
    const all = await waits();
    expect(Math.max(...all)).toBeLessThanOrEqual(2010);
    expect(Math.min(...all)).toBeGreaterThanOrEqual(990);
    expect(new Set(all).size).toBeGreaterThan(20);
    room.close();
  });

  it('out of sight it takes its time', async () => {
    const { client, room } = await joined();
    client.setBackground('stay');
    move('background');
    const all = await waits();
    expect(Math.max(...all)).toBeGreaterThan(3500);
    expect(Math.max(...all)).toBeLessThanOrEqual(5010);
    room.close();
  });

  it('a dial that hangs is not waited for when the app is back on screen', async () => {
    const { room } = await joined();
    server.silent = true; // the network swallows everything
    server.dropAll();
    await settle(100_000); // by now a dial may take a minute
    expect(room.status()).toBe('reconnecting');
    server.silent = false;
    move('background');
    await settle(2000);
    const before = dials();
    move('active');
    await settle(100);
    expect(room.status()).toBe('live');
    expect(dials()).toBe(before + 1);
    room.close();
  });

  it('back on screen it dials at once', async () => {
    const { client, room } = await joined();
    client.setBackground('stay');
    move('background');
    server.up = false;
    server.dropAll();
    await settle(30_000);
    server.up = true;
    const before = dials();
    if (room.status() === 'live') return; // it had just tried by itself
    move('active');
    await settle(1000);
    expect(room.status()).toBe('live');
    expect(dials()).toBe(before + 1);
    room.close();
  });
});

describe('the platform', () => {
  it.each([
    ['wss://rt.example:443/v1/ws', 'wss://rt.example/v1/ws'],
    ['ws://rt.example:80/v1/ws', 'ws://rt.example/v1/ws'],
    ['wss://rt.example:4430/v1/ws', 'wss://rt.example:4430/v1/ws'],
    ['wss://rt.example:80/v1/ws', 'wss://rt.example:80/v1/ws'],
  ])('leaves out a default port, which the server would refuse: %s', async (url, visited) => {
    const { room } = await joined({ url });
    expect(server.handshakes[0]?.url).toBe(visited);
    room.close();
  });

  it('is what the app says, where it says something', async () => {
    const goodbye = vi.fn(() => () => undefined);
    const { client } = setup({
      platform: { inBackground: () => true, onClosing: goodbye, sendsHeaders: () => false },
    });
    expect(client.platform.inBackground()).toBe(true);
    client.platform.onClosing(() => undefined);
    expect(goodbye).toHaveBeenCalledTimes(1);
    const room = new Room({ client, roomId: 'maths' });
    await room.connect();
    expect(server.handshakes[0]?.url).toContain('access_token=token');
    room.close();
  });

  it('in a browser, through react-native-web, is the browser', async () => {
    Platform.OS = 'web';
    vi.stubGlobal('navigator', { product: 'Gecko' });
    const target = { addEventListener: () => undefined, removeEventListener: () => undefined };
    vi.stubGlobal('window', { ...target, document: { ...target, visibilityState: 'visible' } });
    const { client, room } = await joined({ background: { closeAfterMs: 1000 } });
    client.setBackground('close');
    expect(server.handshakes[0]).toEqual({
      url: 'wss://rt.example/v1/ws?access_token=token',
      headers: undefined,
    });
    move('background');
    await settle(20_000);
    expect(room.status()).toBe('live');
    room.close();
  });
});
