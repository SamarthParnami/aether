import { EventBodySchema, ServerMessageSchema } from '@aether-rt/protocol';
import { ClientMessageSchema } from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { type Client, createClient } from './client.js';
import { defaultPlatform } from './platform.js';
import { backoff, type ConnectionStatus, Room, type RoomOptions } from './room.js';
import {
  type Dialer,
  memoryTransportPair,
  type ServerEnd,
  webSocketTransport,
} from './transport.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);
const kv = (key: string) =>
  create(EventBodySchema, { kind: { case: 'kvSet', value: { key, value: new Uint8Array([1]) } } });

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;

/** A server that lets everyone in and confirms every write, and what the app sees of it. */
function setup(options: Partial<RoomOptions> = {}, client?: Partial<Client>) {
  const net = { up: true, joins: [] as { nonce: string; fromSeq: bigint }[], seqs: [] as bigint[] };
  const servers: ServerEnd[] = [];
  let open = 0;
  const dial: Dialer = () => {
    const { transport, server } = memoryTransportPair();
    servers.push(server);
    void serve(server);
    return {
      ...transport,
      open: (h) => {
        if (!net.up) return Promise.reject(new Error('no network'));
        open++;
        return transport.open(h);
      },
      close: () => {
        open--;
        transport.close();
      },
    };
  };
  const serve = async (server: ServerEnd): Promise<void> => {
    const push = (body: Reply): void =>
      server.send(toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })));
    for (let f = await server.recv(); f; f = await server.recv()) {
      const { body } = fromBinary(ClientMessageSchema, f);
      if (body.case === 'join') {
        net.joins.push({ nonce: body.value.sessionNonce, fromSeq: body.value.fromSeq });
        const snapshot = body.value.fromSeq === 0n ? { snapshot: { roomSeq: 5n } } : {};
        push({ case: 'joined', value: { clientId: 'me', currentSeq: 5n, ...snapshot } });
      }
      if (body.case === 'commit') {
        net.seqs.push(body.value.clientSeq);
        const roomSeq = 5n + BigInt(net.seqs.length);
        const { clientSeq: originClientSeq, body: written } = body.value;
        if (written)
          push({
            case: 'event',
            value: { roomSeq, originClientId: 'me', originClientSeq, body: written },
          });
      }
    }
  };
  const room = client
    ? new Room({
        ...options,
        roomId: 'r',
        client: {
          platform: defaultPlatform,
          attach: () => () => undefined,
          dialer: () => dial,
          ...client,
        },
      })
    : new Room({ roomId: 'r', dial, ...options });
  const seen: ConnectionStatus[] = [];
  room.subscribeConnection(() => {
    if (seen.at(-1) !== room.status()) seen.push(room.status());
  });
  return { room, net, servers, seen, open: () => open };
}

describe('pause and resume', () => {
  it('let go of the connection, and come back as the same client from the same place', async () => {
    const { room, net, servers, seen, open } = setup();
    await room.connect();
    room.pause();
    expect(open()).toBe(0);
    expect(room.status()).toBe('reconnecting');
    expect(room.lastClose()).toBeUndefined();
    await settle(3600_000);
    expect(servers, 'an hour in the background, and not one dial').toHaveLength(1);

    room.resume();
    await settle();
    expect(seen).toEqual(['connecting', 'live', 'reconnecting', 'live']);
    expect(net.joins).toHaveLength(2);
    expect(net.joins[1]).toEqual({ nonce: net.joins[0]?.nonce, fromSeq: 5n });
    room.close();
  });

  it('a write made meanwhile waits, and keeps counting from where the counter was', async () => {
    const { room, net } = setup();
    await room.connect();
    await room.commit(kv('a'));
    room.pause();
    const done = room.commit(kv('b'));
    await settle(60_000);
    expect(net.seqs).toEqual([1n]);
    room.resume();
    await done;
    expect(net.seqs).toEqual([1n, 2n]);
    room.close();
  });

  it('pausing while it waits for the next try cancels that try', async () => {
    const { room, net, servers } = setup({ reconnectDelayMs: () => 1000 });
    await room.connect();
    net.up = false;
    servers[0]?.close();
    await settle(1500);
    expect(servers).toHaveLength(2);
    room.pause();
    await settle(60_000);
    expect(servers).toHaveLength(2);
    net.up = true;
    room.resume();
    await settle();
    expect(room.status(), 'at once, not after a wait').toBe('live');
    room.close();
  });

  it('pausing while a dial is under way gives that dial up', async () => {
    const { room, servers, open } = setup();
    const connected = room.connect();
    room.pause();
    await settle(60_000);
    expect([open(), servers.length, room.status()]).toEqual([0, 1, 'connecting']);
    room.resume();
    await connected;
    expect(servers).toHaveLength(2);
    room.close();
  });

  it('the tries after a resume start with short waits again', async () => {
    const attempts: number[] = [];
    const reconnectDelayMs = (n: number): number => {
      attempts.push(n);
      return 1000;
    };
    const { room, net, servers } = setup({ reconnectDelayMs });
    await room.connect();
    net.up = false;
    servers[0]?.close();
    await settle(3500);
    room.pause();
    room.resume();
    await settle(1500);
    expect(attempts).toEqual([0, 1, 2, 3, 0, 1]);
    room.close();
  });

  it('twice is once, before connect() it only waits, and after close() it does nothing', async () => {
    const { room, servers } = setup();
    room.resume();
    room.pause();
    room.pause();
    const connected = room.connect();
    await settle(1000);
    room.checkConnection();
    expect(servers).toHaveLength(0);
    room.resume();
    room.resume();
    await connected;
    expect(servers).toHaveLength(1);
    room.close();
    room.pause();
    room.resume();
    await settle(1000);
    expect(servers).toHaveLength(1);
    expect(room.status()).toBe('closed');
  });

  it('closing a paused room ends its writes and its connect()', async () => {
    const { room } = setup();
    room.pause();
    const connected = room.connect();
    const written = room.commit(kv('a'));
    room.close();
    await expect(connected).rejects.toThrow('room closed');
    await expect(written).rejects.toThrow('room closed');
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('a client and its Rooms', () => {
  it('hears of a Room at its first connect, and once it is closed', async () => {
    const detach = vi.fn();
    const attach = vi.fn(() => detach);
    const { room, servers } = setup({ reconnectDelayMs: () => 0 }, { attach });
    expect(attach).not.toHaveBeenCalled();
    await room.connect();
    await room.connect();
    servers[0]?.close();
    await settle();
    expect(room.status()).toBe('live');
    expect(attach.mock.calls).toEqual([[room]]);
    expect(detach).not.toHaveBeenCalled();
    room.close();
    room.close();
    expect(detach).toHaveBeenCalledTimes(1);
  });

  it('may pause the Room as it connects', async () => {
    const { room, servers } = setup(
      {},
      {
        attach: (r) => {
          r.pause();
          return () => undefined;
        },
      },
    );
    room.connect().catch(() => undefined);
    await settle(1000);
    expect(servers).toHaveLength(0);
    room.close();
  });

  it('has a say in the waits, unless the Room has its own', async () => {
    const waits = async (own?: () => number): Promise<number> => {
      const client = { reconnectDelayMs: () => 700 };
      const { room, servers } = setup(own ? { reconnectDelayMs: own } : {}, client);
      await room.connect();
      servers[0]?.close();
      await settle();
      const start = Date.now();
      await vi.waitUntil(() => servers.length === 2, { interval: 10 });
      room.close();
      return Math.round((Date.now() - start) / 100) * 100;
    };
    expect(await waits()).toBe(700);
    expect(await waits(() => 300)).toBe(300);
  });

  it("createClient's own has a Room check its connection on every wake-up signal", () => {
    const wake = new Set<() => void>();
    const client = createClient({
      url: 'ws://x',
      getToken: () => 't',
      platform: {
        onForeground: (fn) => {
          wake.add(fn);
          return () => void wake.delete(fn);
        },
      },
    });
    const room = new Room({ client, roomId: 'r' });
    const check = vi.spyOn(room, 'checkConnection').mockImplementation(() => undefined);
    expect(wake.size).toBe(0);
    room.connect().catch(() => undefined);
    for (const fn of wake) fn();
    expect(check).toHaveBeenCalledTimes(1);
    room.close();
    expect(wake.size).toBe(0);
  });
});

it('backoff doubles up to its limit, at random between half and all of it', () => {
  const wait = backoff(2000);
  for (const [attempt, all] of [
    [0, 100],
    [3, 800],
    [5, 2000],
    [500, 2000],
  ] as const) {
    const waits = Array.from({ length: 500 }, () => wait(attempt));
    expect(Math.min(...waits)).toBeGreaterThanOrEqual(all / 2);
    expect(Math.max(...waits)).toBeLessThanOrEqual(all);
    expect(new Set(waits).size, 'a class does not come back all at once').toBeGreaterThan(400);
  }
});

it('a socket that opens after it was closed is closed again', async () => {
  // React Native on Android: close() does nothing until the socket is open.
  const socket = { close: vi.fn(), onopen: undefined as undefined | (() => void) };
  const WebSocketCtor = function () {
    return socket;
  } as unknown as typeof WebSocket;
  const transport = webSocketTransport('ws://x', { WebSocketCtor });
  const opening = transport.open({ onMessage: () => undefined, onClose: () => undefined });
  transport.close();
  expect(socket.close).toHaveBeenCalledTimes(1);
  socket.onopen?.();
  await expect(opening).rejects.toThrow('closed before open');
  expect(socket.close).toHaveBeenCalledTimes(2);
});
