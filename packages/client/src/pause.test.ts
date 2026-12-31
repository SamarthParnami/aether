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

  it('resumed before connect(), it still waits for connect()', async () => {
    const { room, servers } = setup();
    room.pause();
    room.resume();
    await settle(1000);
    expect(servers).toHaveLength(0);
    await room.connect();
    expect(servers).toHaveLength(1);
    room.close();
  });

  it('pause() and resume() inside a hand-made dial leave one connection', async () => {
    const pairs = [memoryTransportPair(), memoryTransportPair()];
    const closed = pairs.map(({ transport }) => vi.spyOn(transport, 'close'));
    let dials = 0;
    const room: Room = new Room({
      roomId: 'r',
      dial: () => {
        const mine = pairs[dials++];
        if (dials === 1) {
          room.pause();
          room.resume();
        }
        if (!mine) throw new Error('a third dial');
        return mine.transport;
      },
    });
    room.connect().catch(() => undefined);
    await settle(1000);
    expect(closed.map((c) => c.mock.calls.length)).toEqual([1, 0]);
    room.close();
    expect(closed[1]).toHaveBeenCalled();
  });

  it.each(['pause', 'close'] as const)(
    '%s() inside a hand-made dial stops that dial',
    async (what) => {
      const { transport } = memoryTransportPair();
      const opened = vi.spyOn(transport, 'open');
      const closed = vi.spyOn(transport, 'close');
      const room: Room = new Room({
        roomId: 'r',
        dial: () => {
          room[what]();
          return transport;
        },
      });
      room.connect().catch(() => undefined);
      await settle(60_000);
      expect(opened).not.toHaveBeenCalled();
      expect(closed).toHaveBeenCalled();
      room.close();
    },
  );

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

  it('hears nothing of a Room that was closed as it began to connect', async () => {
    const attach = vi.fn(() => () => undefined);
    const { room, servers } = setup({}, { attach });
    room.subscribeConnection(() => room.close());
    await expect(room.connect()).rejects.toThrow('room closed');
    expect(attach).not.toHaveBeenCalled();
    expect(servers).toHaveLength(0);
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
      while (servers.length < 2) await settle(10);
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

describe('a dial that hangs', () => {
  /** Each dial fails at once, hangs, or connects, as `how` says at that time. */
  function flaky(options: Partial<RoomOptions> = {}) {
    const state = { how: 'connect' as 'connect' | 'fail' | 'hang', takesMs: 0 };
    const at: number[] = [];
    const inner = setup();
    const room = new Room({
      roomId: 'r',
      reconnectDelayMs: () => 1000,
      ...options,
      dial: (context) => {
        at.push(Date.now());
        if (state.how === 'connect') {
          const t = (inner.room as unknown as { dial: Dialer }).dial(context);
          const slowly = (): Promise<void> => new Promise((r) => setTimeout(r, state.takesMs));
          return state.takesMs ? { ...t, open: (h) => slowly().then(() => t.open(h)) } : t;
        }
        const open = (): Promise<void> =>
          state.how === 'fail' ? Promise.reject(new Error('no')) : new Promise(() => undefined);
        return { open, send: () => undefined, close: () => undefined };
      },
    });
    return { room, state, at, servers: inner.servers };
  }

  it('is replaced by checkConnection() after 3 seconds, not sooner', async () => {
    const { room, state, at, servers } = flaky();
    await room.connect();
    state.how = 'hang';
    servers[0]?.close();
    await settle(1000);
    expect(at).toHaveLength(2);
    state.how = 'connect';
    await settle(2900);
    room.checkConnection();
    await settle();
    expect(at, 'it may still get there').toHaveLength(2);
    await settle(200);
    room.checkConnection();
    await settle();
    expect(at).toHaveLength(3);
    expect(room.status()).toBe('live');
    room.close();
  });

  it('its age counts the time that a phone slept, when the clock of the Room stood still', async () => {
    const { room, state, at, servers } = flaky({ platform: { now: () => 5 } });
    await room.connect();
    state.how = 'hang';
    servers[0]?.close();
    await settle(1000);
    state.how = 'connect';
    vi.setSystemTime(Date.now() + 60_000);
    room.checkConnection();
    await settle();
    expect(at).toHaveLength(3);
    expect(room.status()).toBe('live');
    room.close();
  });

  it('gets no more time because others failed at once before it', async () => {
    const { room, state, at, servers } = flaky();
    await room.connect();
    state.how = 'fail';
    servers[0]?.close();
    await settle(60_000);
    state.how = 'hang';
    await settle(1000);
    const hung = at.length;
    await settle(11_500);
    expect(at).toHaveLength(hung + 1);
    // One that ran out of time does count: the link may be that slow.
    await settle(11_500);
    expect(at).toHaveLength(hung + 1);
    await settle(11_500);
    expect(at).toHaveLength(hung + 2);
    room.close();
  });

  it.each(['a connection that was up', 'a return to the screen'])(
    'and no more either after %s',
    async (what) => {
      const { room, state, at, servers } = flaky();
      await room.connect();
      state.how = 'hang';
      servers[0]?.close();
      await settle(35_000); // two of them ran out of time, so the next would get 40 s
      if (what === 'a return to the screen') {
        room.pause();
        room.resume();
      } else {
        state.how = 'connect';
        await settle(45_000);
        expect(room.status()).toBe('live');
        state.how = 'hang';
        servers.at(-1)?.close();
        await settle(1000);
      }
      const hung = at.length;
      await settle(11_500);
      expect(at).toHaveLength(hung + 1);
      room.close();
    },
  );

  it.each([
    [5000, 1000],
    [5000, 4000],
    [11_000, 8000],
  ])(
    'a link that takes %i ms gets there, though it is checked every %i ms',
    async (takes, every) => {
      const { room, state, servers } = flaky({ responseTimeoutMs: 20_000 });
      await room.connect();
      for (let round = 0; round < 2; round++) {
        state.takesMs = takes;
        servers.at(-1)?.close();
        await settle();
        const start = Date.now();
        for (; room.status() !== 'live' && Date.now() - start < 120_000; await settle(every))
          room.checkConnection();
        expect(Date.now() - start).toBeLessThan(45_000);
      }
      room.close();
    },
  );

  it('is given 3, 6 and then 12 seconds, and 3 again after a return or a Join', async () => {
    const { room, state, at, servers } = flaky({ responseTimeoutMs: 60_000 });
    /** Lose the connection, check every 100 ms, and see for how long each dial is left alone. */
    const patience = async (dials: number): Promise<number[]> => {
      const seen = at.length;
      while (at.length <= seen + dials) {
        room.checkConnection();
        await settle(100);
      }
      const from = at.slice(seen);
      return from.slice(1).map((t, i) => Math.round((t - (from[i] ?? 0)) / 1000));
    };
    await room.connect();
    state.how = 'hang';
    servers[0]?.close();
    await settle();
    expect(await patience(4)).toEqual([3, 6, 12, 12]);
    room.pause();
    room.resume();
    await settle(3000);
    const before = at.length;
    room.checkConnection();
    expect(at, 'after a return').toHaveLength(before + 1);

    state.how = 'connect';
    await settle(6000);
    room.checkConnection();
    await settle();
    expect(room.status()).toBe('live');
    state.how = 'hang';
    servers.at(-1)?.close();
    await settle();
    expect(await patience(2), 'after a Join').toEqual([3, 6]);
    room.close();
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
