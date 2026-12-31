import { ServerMessageSchema } from '@aether-rt/protocol';
import { create, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { type ConnectionStatus, Room, type RoomOptions } from './room.js';
import {
  CLOSE_TOKEN_ENDED,
  type CloseInfo,
  type DialContext,
  memoryTransportPair,
  type ServerEnd,
  type Transport,
  webSocketTransport,
} from './transport.js';

const TOKEN_ENDED: CloseInfo = { code: CLOSE_TOKEN_ENDED, reason: 'token expired' };
const NETWORK: CloseInfo = { code: 1006, reason: '' };
const UNKNOWN: CloseInfo = { code: 4999, reason: 'from a newer server' };

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
const reply = (server: ServerEnd | undefined, body: Reply): void =>
  server?.send(toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })));

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);

describe('webSocketTransport', () => {
  type OnClose = ((ev?: { code: number; reason: string }) => void) | undefined;
  it.each([TOKEN_ENDED, NETWORK, UNKNOWN])('passes on code and reason: $code', async (close) => {
    const socket: { onopen?: () => void; onclose?: OnClose } = {};
    const Ctor = function () {
      return socket;
    } as unknown as typeof WebSocket;
    const seen: unknown[] = [];
    const opening = webSocketTransport('ws://x', { WebSocketCtor: Ctor }).open({
      onMessage: () => undefined,
      onClose: (...args) => seen.push(args),
    });
    socket.onopen?.();
    await opening;
    socket.onclose?.(close);
    expect(seen).toEqual([[undefined, close]]);
  });
});

/** A Room over scripted servers that writes down what the app sees. */
function setup(options: Partial<RoomOptions> = {}) {
  const servers: ServerEnd[] = [];
  const contexts: (DialContext | undefined)[] = [];
  const seen: [ConnectionStatus, CloseInfo | undefined][] = [];
  /** What the next dials do, instead of connecting. */
  const instead: ((t: Transport) => Transport)[] = [];
  const room = new Room({
    roomId: 'r',
    reconnectDelayMs: () => 1000,
    dial: (context) => {
      contexts.push(context);
      const { transport, server } = memoryTransportPair();
      servers.push(server);
      return instead.shift()?.(transport) ?? transport;
    },
    ...options,
  });
  room.subscribeConnection(() => seen.push([room.status(), room.lastClose()]));
  const join = async (): Promise<void> => {
    await settle();
    reply(servers.at(-1), {
      case: 'joined',
      value: { roomId: 'r', clientId: 'c', snapshot: { roomSeq: 0n } },
    });
    await settle();
    expect(room.status()).toBe('live');
  };
  void room.connect().catch(() => undefined);
  return { room, servers, contexts, seen, instead, join };
}
const lastClose = (contexts: (DialContext | undefined)[]): unknown => contexts.at(-1)?.lastClose;

describe('a Room whose connection is closed', () => {
  it.each([TOKEN_ENDED, NETWORK, UNKNOWN])(
    'tells the app and the next dial why, and reconnects after the back-off: $code',
    async (close) => {
      const { room, servers, contexts, seen, join } = setup();
      await join();
      expect(contexts).toEqual([{ lastClose: undefined }]);
      expect(room.lastClose()).toBeUndefined();

      servers[0]?.close(undefined, close);
      await settle();
      expect(seen.at(-1)).toEqual(['reconnecting', close]); // known by the time the app hears of it
      await settle(999);
      expect(contexts).toHaveLength(1);
      await settle(1);
      expect(contexts).toHaveLength(2);
      expect(lastClose(contexts)).toEqual(close);
      await join();
      expect(room.lastClose()).toEqual(close);
      room.close();
    },
  );

  it('still says 4401 after dials that failed or hung, until a connection was up again', async () => {
    const { room, servers, contexts, instead, join } = setup({ responseTimeoutMs: 5000 });
    await join();
    instead.push(
      (t) => ({ ...t, open: () => Promise.reject(new Error('no token to be had')) }),
      (t) => ({ ...t, open: () => new Promise(() => undefined) }), // the sign-in hangs
    );
    servers[0]?.close(undefined, TOKEN_ENDED);
    await settle(1000);
    expect(contexts).toHaveLength(2);
    await settle(1000);
    expect(contexts).toHaveLength(3);
    await settle(60_000);
    expect(contexts.length).toBeGreaterThanOrEqual(4);
    for (const context of contexts.slice(1)) expect(context?.lastClose).toEqual(TOKEN_ENDED);

    await join();
    const dials = contexts.length;
    servers.at(-1)?.close(undefined, NETWORK);
    await settle(1000);
    expect(contexts).toHaveLength(dials + 1);
    expect(lastClose(contexts)).toEqual(NETWORK);
    room.close();
  });

  it('forgets it when the SDK gives up on the next connection by itself', async () => {
    const { room, servers, contexts, join } = setup({ responseTimeoutMs: 5000 });
    await join();
    servers[0]?.close(undefined, TOKEN_ENDED);
    await settle(1000);
    await join();
    room.checkConnection(); // nobody answers
    await settle(6000);
    expect(contexts).toHaveLength(3);
    expect(lastClose(contexts)).toBeUndefined();
    expect(room.lastClose()).toBeUndefined();
    room.close();
  });

  // Its new token was accepted, so an app must not throw that one away as well.
  it.each([
    ['the Join is refused for now', { case: 'error', value: { code: 'UNAVAILABLE' } } as const],
    ['no Joined ever comes', undefined],
  ])('forgets it once a new connection was let in, even if %s', async (_, answer) => {
    const { room, servers, contexts, join } = setup({ responseTimeoutMs: 5000 });
    await join();
    servers[0]?.close(undefined, TOKEN_ENDED);
    await settle(1000);
    expect(lastClose(contexts)).toEqual(TOKEN_ENDED);
    if (answer) reply(servers[1], answer);
    await settle(20_000);
    expect(contexts.length).toBeGreaterThanOrEqual(3);
    for (const context of contexts.slice(2)) expect(context).toEqual({ lastClose: undefined });
    room.close();
  });

  it('does not listen to a transport that it already gave up on', async () => {
    let late: ((close: CloseInfo) => void) | undefined;
    const { room, servers, contexts, instead, join } = setup({ responseTimeoutMs: 5000 });
    await join();
    instead.push((t) => ({
      ...t,
      open: (h) => ((late = (close) => h.onClose(undefined, close)), t.open(h)),
    }));
    servers[0]?.close(undefined, NETWORK);
    await settle(1000);
    await join();
    room.checkConnection(); // nobody answers for 3 s
    await settle(3000);
    expect(room.status()).toBe('reconnecting');
    if (!late) throw new Error('the second dial was not ours');
    late(TOKEN_ENDED);
    expect(room.lastClose()).toBeUndefined();
    await settle(1000);
    expect(contexts).toHaveLength(3);
    expect(contexts[2]).toEqual({ lastClose: undefined });
    room.close();
  });

  it('hears a 4401 that comes before the Joined', async () => {
    const { room, servers, contexts } = setup();
    await settle();
    servers[0]?.close(undefined, TOKEN_ENDED);
    await settle(1000);
    expect(lastClose(contexts)).toEqual(TOKEN_ENDED);
    room.close();
  });

  it('a class that gets 4401 together does not come back together', async () => {
    const times: number[] = [];
    const rooms = Array.from({ length: 40 }, () => {
      const servers: ServerEnd[] = [];
      const room = new Room({
        roomId: 'r',
        dial: () => {
          if (servers.length === 1) times.push(Date.now());
          const { transport, server } = memoryTransportPair();
          servers.push(server);
          return transport;
        },
      });
      void room.connect().catch(() => undefined);
      return { room, servers };
    });
    await settle();
    const start = Date.now();
    for (const { servers } of rooms) servers[0]?.close(undefined, TOKEN_ENDED);
    await settle(1000);
    expect(times).toHaveLength(40);
    expect(Math.min(...times)).toBeGreaterThanOrEqual(start + 50);
    expect(new Set(times).size).toBeGreaterThan(10); // of the 50 ms that the first back-off spans
    for (const { room } of rooms) room.close();
  });
});
