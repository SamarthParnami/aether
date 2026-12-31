import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';

import {
  type ClientMessage,
  ClientMessageSchema,
  type EventBody,
  EventBodySchema,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { watchConnectivity } from './browser.js';
import { defaultPlatform, newSocket, type Platform } from './platform.js';
import { Room } from './room.js';
import {
  type Dialer,
  memoryTransportPair,
  type ServerEnd,
  type Transport,
  webSocketTransport,
} from './transport.js';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

const neverDials: Dialer = () => {
  throw new Error('not dialed here');
};

/** The globals of React Native: a `window` that is the global object itself, and no page. */
function likeReactNative(): void {
  vi.stubGlobal('window', globalThis);
  vi.stubGlobal('document', undefined);
  vi.stubGlobal('crypto', undefined);
}
/** Some libraries add half a page: a document without events, or one next to a window without them. */
function stubDocument(): void {
  likeReactNative();
  vi.stubGlobal('document', {});
  vi.stubGlobal('addEventListener', () => undefined);
}
function onlyDocument(): void {
  likeReactNative();
  vi.stubGlobal('document', new EventTarget());
}
function nothingThere(): void {
  for (const name of ['window', 'document', 'crypto']) vi.stubGlobal(name, undefined);
}

describe('randomId', () => {
  const ids = (n: number): Set<string> =>
    new Set(Array.from({ length: n }, () => defaultPlatform.randomId()));

  it('is a UUID where there is crypto', () => {
    expect(defaultPlatform.randomId()).toMatch(/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  });

  it.each([
    ['no crypto', undefined],
    ['crypto without randomUUID, as on a page served over plain http', { subtle: undefined }],
  ])('does not repeat in 100,000 calls: %s', (_, crypto) => {
    vi.stubGlobal('crypto', crypto);
    const made = ids(100_000);
    expect(made.size).toBe(100_000);
    expect(Math.min(...[...made].slice(0, 1000).map((id) => id.length))).toBeGreaterThan(8);
  });

  it('does not repeat in one process even if Math.random does', () => {
    vi.stubGlobal('crypto', undefined);
    vi.spyOn(Math, 'random').mockReturnValue(0);
    expect(ids(1000).size).toBe(1000);
  });

  it('differs between two processes that make their first id in the same millisecond', async () => {
    vi.stubGlobal('crypto', undefined);
    vi.spyOn(Date, 'now').mockReturnValue(1);
    const first = async (): Promise<string> => {
      vi.resetModules();
      return (await import('./platform.js')).defaultPlatform.randomId();
    };
    expect(await first()).not.toBe(await first());
  });
});

describe('now', () => {
  it('does not follow the wall clock, and falls back to it only without performance', () => {
    const wall = vi.spyOn(Date, 'now').mockReturnValue(5);
    const before = defaultPlatform.now();
    wall.mockReturnValue(-1e9); // the clock is set back
    expect(defaultPlatform.now()).toBeGreaterThanOrEqual(before);
    vi.stubGlobal('performance', undefined);
    expect(defaultPlatform.now()).toBe(-1e9);
  });
});

describe('openSocket', () => {
  const TOKEN = 'secret-token';
  const headers = { Authorization: `Bearer ${TOKEN}` };

  it('gives the constructor only the url when there are no headers', () => {
    const args: unknown[][] = [];
    vi.stubGlobal(
      'WebSocket',
      class {
        constructor(...a: unknown[]) {
          args.push(a);
        }
      },
    );
    defaultPlatform.openSocket('ws://x');
    expect(args).toEqual([['ws://x']]);
  });

  it('sends headers from Node, also through webSocketTransport, asking for them on every dial', async () => {
    const server = createServer();
    const got: (string | undefined)[] = [];
    server.on('upgrade', (req, socket) => {
      got.push(req.headers.authorization);
      socket.destroy();
    });
    await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
    const url = `ws://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const handlers = { onMessage: () => {}, onClose: () => {} };
    let n = 0;
    const asked = (): Promise<{ Authorization: string }> =>
      Promise.resolve({ Authorization: `Bearer ${++n}` });
    for (const transport of [
      webSocketTransport(url, { headers }),
      webSocketTransport(url, { headers: asked }),
      webSocketTransport(() => url, { headers: asked }),
      webSocketTransport(url),
    ])
      await expect(transport.open(handlers)).rejects.toThrow('websocket');
    expect(got).toEqual([headers.Authorization, 'Bearer 1', 'Bearer 2', undefined]);
    await new Promise((done) => server.close(done));
  });

  it('hands React Native its headers where it looks for them: the third argument', () => {
    let options: unknown;
    class Native {
      constructor(_url: string, protocols: unknown, third: unknown) {
        expect(typeof protocols === 'string' || Array.isArray(protocols)).toBe(false); // ignored
        options = third;
      }
    }
    newSocket(Native as unknown as typeof WebSocket, 'ws://x', headers);
    expect(options).toEqual({ headers });
  });

  it('refuses headers in a browser, without quoting the token', () => {
    class Browser {
      constructor(url: string, protocols?: unknown) {
        if (protocols !== undefined)
          throw new SyntaxError(
            `${url}: the subprotocol '${JSON.stringify(protocols)}' is invalid`,
          );
      }
    }
    const open = (): WebSocket =>
      newSocket(Browser as unknown as typeof WebSocket, `ws://x?access_token=${TOKEN}`, headers);
    expect(open).toThrow('a browser cannot send any');
    try {
      open();
    } catch (error) {
      expect(String(error)).not.toContain(TOKEN);
      expect((error as Error).cause).toBeUndefined();
    }
  });

  it('says so when there is no WebSocket at all', () => {
    vi.stubGlobal('WebSocket', undefined);
    expect(() => defaultPlatform.openSocket('ws://x')).toThrow('no WebSocket on this platform');
  });

  it.each([
    ['no WebSocket at all', undefined, 'no WebSocket on this platform'],
    [
      'a browser, given headers',
      class {
        constructor() {
          throw new SyntaxError(`${TOKEN} is not a protocol`);
        }
      },
      'a browser cannot send any',
    ],
  ])('the app hears of it once, and the Room keeps trying: %s', async (_, WebSocket, message) => {
    vi.stubGlobal('WebSocket', WebSocket);
    const onError = vi.fn<(code: string, message: string) => void>();
    let dials = 0;
    const room = new Room({
      roomId: 'r',
      onError,
      reconnectDelayMs: () => 0,
      dial: () => (dials++, webSocketTransport(`ws://x?access_token=${TOKEN}`, { headers })),
    });
    room.connect().catch(() => undefined);
    await vi.waitFor(() => expect(dials).toBeGreaterThan(3));
    expect(onError).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledWith('no_socket', expect.stringContaining(message));
    expect(JSON.stringify(onError.mock.calls)).not.toContain(TOKEN);
    expect(room.status()).toBe('connecting');
    room.close();
  });

  it('a WebSocketCtor wins over the platform, and gets the headers', async () => {
    const made: unknown[][] = [];
    class Own {
      onopen?: () => void;
      constructor(...args: unknown[]) {
        made.push(args);
        queueMicrotask(() => this.onopen?.());
      }
    }
    const openSocket = vi.fn<Platform['openSocket']>();
    await webSocketTransport('ws://x', {
      headers,
      WebSocketCtor: Own as unknown as typeof WebSocket,
    }).open({ onMessage: () => undefined, onClose: () => undefined, openSocket });
    expect(made).toEqual([['ws://x', { headers }, { headers }]]);
    expect(openSocket).not.toHaveBeenCalled();
  });

  it('closed while its headers are fetched, a transport opens no socket', async () => {
    let give: (h: typeof headers) => void = () => undefined;
    const openSocket = vi.fn<Platform['openSocket']>();
    const transport = webSocketTransport('ws://x', {
      headers: () => new Promise((resolve) => (give = resolve)),
    });
    const handlers = { onMessage: () => undefined, onClose: () => undefined, openSocket };
    const opening = transport.open(handlers);
    await Promise.resolve();
    transport.close();
    give(headers);
    await expect(opening).rejects.toThrow('closed before open');
    expect(openSocket).not.toHaveBeenCalled();
  });

  it("a transport uses the Room's own openSocket", async () => {
    const urls: string[] = [];
    const openSocket: Platform['openSocket'] = (url) => {
      urls.push(url);
      throw new Error('never mind');
    };
    const room = new Room({
      roomId: 'r',
      platform: { openSocket },
      dial: () => webSocketTransport('ws://mine'),
    });
    room.connect().catch(() => undefined);
    await vi.waitFor(() => expect(urls).toEqual(['ws://mine']));
    room.close();
  });
});

/** A window that counts the listeners left on it and on its document. */
function fakePage(): { win: Window; fire: (type: string) => void; hide: (h: boolean) => void } & {
  listeners: () => number;
} {
  let count = 0;
  class Counting extends EventTarget {
    override addEventListener(...args: Parameters<EventTarget['addEventListener']>): void {
      count++;
      super.addEventListener(...args);
    }
    override removeEventListener(...args: Parameters<EventTarget['removeEventListener']>): void {
      count--;
      super.removeEventListener(...args);
    }
  }
  const document = Object.assign(new Counting(), { visibilityState: 'visible' });
  const win = Object.assign(new Counting(), { document });
  return {
    win: win as unknown as Window,
    fire: (type) => void win.dispatchEvent(new Event(type)),
    hide: (hidden) => {
      document.visibilityState = hidden ? 'hidden' : 'visible';
      document.dispatchEvent(new Event('visibilitychange'));
    },
    listeners: () => count,
  };
}

describe('replacing parts of it', () => {
  const options = { roomId: 'r', dial: neverDials };

  it('takes an object with methods, and keeps its `this`', () => {
    class Phone {
      private readonly listeners = new Set<() => void>();
      private made = 0;
      randomId(): string {
        return `phone-${++this.made}`;
      }
      onForeground(fn: () => void): () => void {
        this.listeners.add(fn);
        return () => void this.listeners.delete(fn);
      }
      wake(): void {
        for (const fn of this.listeners) fn();
      }
    }
    const phone = new Phone();
    const room = new Room({ ...options, platform: phone });
    const check = vi.spyOn(room, 'checkConnection');
    const stop = watchConnectivity(room);
    phone.wake();
    stop();
    phone.wake();
    expect(check).toHaveBeenCalledTimes(1);
    expect(room.platform.randomId()).toBe('phone-2'); // the Room itself took the first
    expect(room.platform.inBackground()).toBe(false); // what it does not have is the default
  });

  it('takes undefined for "the default", like every other option', () => {
    const nothing = {
      randomId: undefined,
      onForeground: undefined,
    } as unknown as Partial<Platform>;
    const room = new Room({ ...options, platform: nothing });
    expect(room.platform.randomId()).not.toBe('');
    watchConnectivity(room)();
  });

  it("the Room goes by its platform's clock", async () => {
    vi.useFakeTimers();
    let now = 0;
    const dials: number[] = [];
    const room = new Room({
      ...options,
      platform: { now: () => now },
      reconnectDelayMs: () => 60_000,
      dial: () => {
        dials.push(now);
        throw new Error('no network');
      },
    });
    room.connect().catch(() => undefined);
    await vi.advanceTimersByTimeAsync(0);
    room.checkConnection(); // too soon after the last dial
    expect(dials).toEqual([0]);
    now = 2000;
    room.checkConnection();
    expect(dials).toEqual([0, 2000]);
    room.close();
    vi.useRealTimers();
  });
});

describe('the life of a page', () => {
  it('tells background, foreground and closing apart, and leaves no listener behind', () => {
    const { win, fire, hide, listeners } = fakePage();
    vi.stubGlobal('window', win);
    const { onBackground, onForeground, onClosing, inBackground } = defaultPlatform;
    const seen: string[] = [];
    const stops = [
      onBackground(() => seen.push('background')),
      onForeground(() => seen.push('foreground')),
      onClosing(() => seen.push('closing')),
    ];
    const during = (act: () => void): string[] => (act(), seen.splice(0));

    expect(during(() => hide(true))).toEqual(['background']);
    expect(inBackground()).toBe(true);
    for (const type of ['online', 'offline', 'pageshow'])
      expect(during(() => fire(type))).toEqual(['foreground']);
    expect(inBackground()).toBe(true); // a network change does not bring the page back
    expect(during(() => hide(false))).toEqual(['foreground']);
    expect(inBackground()).toBe(false);
    expect(during(() => fire('pagehide'))).toEqual(['closing']);

    expect(listeners()).toBeGreaterThan(0);
    for (const stop of stops) stop();
    expect(listeners()).toBe(0);
    for (const type of ['online', 'offline', 'pageshow', 'pagehide']) fire(type);
    hide(true);
    expect(seen).toEqual([]);
  });

  it('listening twice with one function is two subscriptions', () => {
    const { win, fire } = fakePage();
    vi.stubGlobal('window', win);
    const fn = vi.fn();
    const stop = defaultPlatform.onClosing(fn);
    defaultPlatform.onClosing(fn);
    fire('pagehide');
    expect(fn).toHaveBeenCalledTimes(2);
    stop();
    fire('pagehide');
    expect(fn).toHaveBeenCalledTimes(3);
  });

  it.each([
    ['nothing there', nothingThere],
    ['React Native', likeReactNative],
    ['a document without events', stubDocument],
    ['a window without events', onlyDocument],
  ])('without a page there is nothing to hear, and no error: %s', (_, remove) => {
    remove();
    const { onBackground, onForeground, onClosing, inBackground } = defaultPlatform;
    const fn = vi.fn();
    for (const stop of [onBackground(fn), onForeground(fn), onClosing(fn)]) stop();
    expect(inBackground()).toBe(false);
    expect(fn).not.toHaveBeenCalled();
  });

  it("watchConnectivity follows the Room's own platform", () => {
    let wake: (() => void) | undefined;
    const onForeground: Platform['onForeground'] = (fn) => {
      wake = fn;
      return () => (wake = undefined);
    };
    const room = new Room({ roomId: 'r', dial: neverDials, platform: { onForeground } });
    const check = vi.spyOn(room, 'checkConnection');
    const stop = watchConnectivity(room);
    wake?.();
    expect(check).toHaveBeenCalledTimes(1);
    stop();
    expect(wake).toBeUndefined();
  });
});

// ===== a whole life of a Room, with nothing of a browser around =====

const kv = (key: string, value: string): EventBody =>
  create(EventBodySchema, {
    kind: { case: 'kvSet', value: { key, value: new TextEncoder().encode(value) } },
  });
const text = (room: Room, key: string): string =>
  new TextDecoder().decode(room.getState().get(key));

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
const reply = (server: ServerEnd, body: Reply): void =>
  server.send(toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })));
async function next<C extends NonNullable<ClientMessage['body']['case']>>(
  server: ServerEnd | undefined,
  kind: C,
): Promise<Extract<ClientMessage['body'], { case: C }>['value']> {
  const frame = await server?.recv();
  if (!frame) throw new Error(`expected a ${kind}, got the end`);
  const { body } = fromBinary(ClientMessageSchema, frame);
  if (body.case !== kind) throw new Error(`expected a ${kind}, got ${body.case}`);
  return body.value as never; // TypeScript cannot see that `case` was compared with C
}

describe.each([
  ['nothing there', nothingThere],
  ['React Native', likeReactNative],
])('a Room without window, document and crypto: %s', (_, remove) => {
  beforeEach(remove);

  it('joins, writes, drops and recovers, with one id throughout', async () => {
    const servers: ServerEnd[] = [];
    const dial = (): Transport => {
      const { transport, server } = memoryTransportPair();
      servers.push(server);
      return transport;
    };
    const room = new Room({ roomId: 'r', dial, reconnectDelayMs: () => 0 });
    const stop = watchConnectivity(room);
    const connected = room.connect();

    const joined = { roomId: 'r', clientId: 'c1' };
    const first = await next(servers[0], 'join');
    expect(first.sessionNonce).not.toBe('');
    const server = servers[0] as ServerEnd;
    reply(server, { case: 'joined', value: { ...joined, snapshot: { roomSeq: 0n } } });
    await connected;
    expect(room.status()).toBe('live');

    const written = room.commit(kv('a', '1'));
    const { clientSeq, body } = await next(server, 'commit');
    const mine = { originClientId: 'c1', originClientSeq: clientSeq };
    reply(server, { case: 'event', value: { roomSeq: 1n, ...mine, ...(body && { body }) } });
    await written;
    expect(text(room, 'a')).toBe('1');

    // The connection drops with a write on the wire that the server has stored but not confirmed.
    const unsure = room.commit(kv('b', '2'));
    expect((await next(server, 'commit')).clientSeq).toBe(2n);
    server.close();
    await vi.waitFor(() => expect(servers).toHaveLength(2));
    const again = await next(servers[1], 'join');
    expect(again).toMatchObject({ sessionNonce: first.sessionNonce, fromSeq: 1n });
    const second = servers[1] as ServerEnd;
    reply(second, { case: 'joined', value: { ...joined, currentSeq: 2n } });
    const b = { originClientId: 'c1', originClientSeq: 2n, body: kv('b', '2') };
    reply(second, { case: 'event', value: { roomSeq: 2n, ...b } });
    await unsure;
    expect(text(room, 'b')).toBe('2');
    expect(room.status()).toBe('live');

    room.checkConnection();
    stop();
    room.close();
    expect(room.status()).toBe('closed');
  });

  it('two Rooms have two ids, asked for once each', () => {
    const randomId = vi.fn(defaultPlatform.randomId);
    for (let i = 0; i < 2; i++) new Room({ roomId: 'r', dial: neverDials, platform: { randomId } });
    const [a, b] = randomId.mock.results.map((r) => r.value as string);
    expect(randomId).toHaveBeenCalledTimes(2);
    expect(a).not.toBe(b);
  });
});
