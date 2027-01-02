import {
  EphemeralBodySchema,
  type EventBody,
  EventBodySchema,
  NackReason,
  RoomStatus_Status,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { watchConnectivity } from './browser.js';
import { type ConnectionStatus, Room, type RoomOptions } from './room.js';
import { memoryTransportPair, type ServerEnd } from './transport.js';

type Body = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
const push = (server: ServerEnd | undefined, body: Body): void =>
  server?.send(toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })));
const kv = (value: string): EventBody =>
  create(EventBodySchema, {
    kind: { case: 'kvSet', value: { key: 'k', value: new TextEncoder().encode(value) } },
  });
const joined: Body = {
  case: 'joined',
  value: { roomId: 'r', clientId: 'c1', currentSeq: 0n, snapshot: { roomSeq: 0n } },
};
const ack = (n: bigint): Body => ({
  case: 'event',
  value: { roomId: 'r', roomSeq: n, originClientId: 'c1', originClientSeq: n, body: kv('v') },
});

function setup(opts: Partial<RoomOptions> = {}) {
  const servers: ServerEnd[] = [];
  const room = new Room({
    dial: () => {
      const { transport, server } = memoryTransportPair();
      servers.push(server);
      return transport;
    },
    roomId: 'r',
    reconnectDelayMs: () => 0,
    ...opts,
  });
  const seen: [ConnectionStatus, number][] = [];
  const stop = room.subscribeConnection(() => seen.push([room.status(), room.pendingCommits()]));
  return { room, servers, seen, stop };
}
const reach = (room: Room, status: ConnectionStatus) =>
  vi.waitFor(() => expect(room.status()).toBe(status));

describe('Room connection status', () => {
  it('walks idle → connecting → live → frozen → live → reconnecting → live → closed', async () => {
    const { room, servers, seen } = setup();
    expect(room.status()).toBe('idle');
    const connected = room.connect();
    expect(room.status()).toBe('connecting');
    push(servers[0], joined);
    await connected;

    const status = (s: RoomStatus_Status): Body => ({
      case: 'roomStatus',
      value: { roomId: 'r', status: s },
    });
    push(servers[0], status(RoomStatus_Status.FROZEN));
    await reach(room, 'frozen');
    push(servers[0], status(RoomStatus_Status.LIVE));
    await reach(room, 'live');
    push(servers[0], status(RoomStatus_Status.LIVE)); // a repeat is not a change
    push(servers[0], status(RoomStatus_Status.FROZEN));
    await reach(room, 'frozen');
    servers[0]?.close(); // the connection goes too, while already frozen
    await reach(room, 'reconnecting');
    await vi.waitFor(() => expect(servers).toHaveLength(2));
    push(servers[1], joined);
    await reach(room, 'live');
    room.close();

    expect(seen.map(([s]) => s)).toEqual([
      'connecting',
      'live',
      'frozen',
      'live',
      'frozen',
      'reconnecting',
      'live',
      'closed',
    ]);
    expect(room.closeError()).toBeUndefined();
  });

  it('stays "connecting" while the first join keeps failing', async () => {
    const { room, servers, seen } = setup();
    void room.connect().catch(() => undefined);
    servers[0]?.close();
    await vi.waitFor(() => expect(servers.length).toBeGreaterThan(1));
    push(servers[1], { case: 'error', value: { code: 'UNAVAILABLE', message: '' } });
    await vi.waitFor(() => expect(servers.length).toBeGreaterThan(2));
    expect(seen).toEqual([['connecting', 0]]);
    room.close();
  });

  it('reports a refused Join as closed, with the reason', async () => {
    const { room, servers, seen } = setup();
    const connected = room.connect();
    push(servers[0], { case: 'error', value: { code: 'PERMISSION_DENIED', message: 'no' } });
    await expect(connected).rejects.toThrow('PERMISSION_DENIED');
    expect(seen.at(-1)).toEqual(['closed', 0]);
    expect(room.closeError()?.message).toContain('PERMISSION_DENIED');
  });

  it('counts pending commits through ack, refusal and close', async () => {
    const { room, servers, seen, stop } = setup();
    const connected = room.connect();
    push(servers[0], joined);
    await connected;
    seen.length = 0;

    const first = room.commit(kv('1'));
    const second = room.commit(kv('2'));
    push(servers[0], ack(1n));
    await first;
    push(servers[0], {
      case: 'nack',
      value: { roomId: 'r', clientSeq: 2n, reason: NackReason.PERMISSION_DENIED },
    });
    await expect(second).rejects.toThrow('PERMISSION_DENIED');
    expect(seen).toEqual([
      ['live', 1],
      ['live', 2],
      ['live', 1],
      ['live', 0],
    ]);

    const third = room.commit(kv('3'));
    room.close();
    await expect(third).rejects.toThrow('closed');
    expect(seen.at(-1)).toEqual(['closed', 0]);

    const n = seen.length;
    stop();
    room.close();
    expect(seen).toHaveLength(n);
  });

  it('counts a commit it gave up on as no longer pending', async () => {
    const { room, servers, seen } = setup({ commitRetryMs: 1, commitMaxAttempts: 1 });
    const connected = room.connect();
    push(servers[0], joined);
    await connected;
    const lost = room.commit(kv('1'));
    push(servers[0], {
      case: 'nack',
      value: { roomId: 'r', clientSeq: 1n, reason: NackReason.NOT_JOINED },
    });
    await expect(lost).rejects.toThrow('never acknowledged');
    expect(seen.at(-1)).toEqual(['live', 0]);
    room.close();
  });

  it('believes a close() made from inside onStatus', async () => {
    const h = setup({ onStatus: () => h.room.close() });
    void h.room.connect().catch(() => undefined);
    push(h.servers[0], joined);
    await reach(h.room, 'closed');
    expect(h.seen.map(([s]) => s)).not.toContain('live');
  });
});

describe('subscribeEphemeral', () => {
  it('closes once, however often close() is called, a listener included', async () => {
    const { room, servers, seen } = setup();
    room.subscribeConnection(() => room.status() === 'closed' && room.close());
    void room.connect().catch(() => undefined);
    push(servers[0], joined);
    await reach(room, 'live');
    void room.commit(kv('1')).catch(() => undefined);
    seen.length = 0;
    room.close();
    room.close();
    expect(seen).toEqual([['closed', 0]]);
    expect(room.isLive()).toBe(false);
  });

  it('ignores what a transport reports while being closed', async () => {
    const { transport, server } = memoryTransportPair();
    const onStatus = vi.fn();
    const room = new Room({
      roomId: 'r',
      onStatus,
      dial: () => {
        let dropped: () => void = () => undefined;
        return {
          ...transport,
          open: (h) => ((dropped = () => h.onClose()), transport.open(h)),
          close: () => dropped(), // reports its own close, synchronously
        };
      },
    });
    void room.connect();
    push(server, joined);
    await reach(room, 'live');
    void room.commit(kv('1')).catch(() => undefined);
    const seen: number[] = [];
    room.subscribeConnection(() => seen.push(room.pendingCommits()));
    room.close();
    expect(seen).toEqual([0]);
    expect(onStatus.mock.calls).toEqual([[true]]);
  });

  it('is already up to date inside onStatus', async () => {
    const at: [boolean, ConnectionStatus][] = [];
    const h = setup({ onStatus: (live) => at.push([live, h.room.status()]) });
    void h.room.connect();
    push(h.servers[0], joined);
    await reach(h.room, 'live');
    h.servers[0]?.close();
    await reach(h.room, 'reconnecting');
    expect(at).toEqual([
      [true, 'live'],
      [false, 'reconnecting'],
    ]);
    h.room.close();
  });

  it('is not live before the Join is answered, whatever arrives', async () => {
    const { room, servers } = setup();
    void room.connect().catch(() => undefined);
    push(servers[0], {
      case: 'roomStatus',
      value: { roomId: 'r', status: RoomStatus_Status.LIVE },
    });
    await new Promise((r) => setTimeout(r, 5));
    expect(room.status()).toBe('connecting');
    room.close();
  });

  it('survives listeners that unsubscribe, resubscribe, or share a function', () => {
    const { room } = setup();
    let calls = 0;
    let stop: () => void = () => undefined;
    const again = (): void => {
      if (++calls > 10) return;
      stop();
      stop = room.subscribeConnection(again);
    };
    stop = room.subscribeConnection(again);
    void room.commit(kv('1')).catch(() => undefined); // one change
    expect(calls).toBe(1);

    const shared = vi.fn();
    const first = room.subscribeConnection(shared);
    room.subscribeConnection(shared);
    const removed = vi.fn();
    const stopRemover = room.subscribeConnection(() => stopRemoved());
    const stopRemoved = room.subscribeConnection(removed);
    first();
    void room.commit(kv('2')).catch(() => undefined);
    expect(shared).toHaveBeenCalledTimes(1);
    expect(removed).not.toHaveBeenCalled(); // unsubscribed earlier in the same round
    stopRemover();
    room.close();
  });

  it('delivers to every subscriber until it unsubscribes', async () => {
    const { room, servers } = setup();
    const connected = room.connect();
    push(servers[0], joined);
    await connected;
    const a = vi.fn();
    const b = vi.fn();
    const stopA = room.subscribeEphemeral(a);
    room.subscribeEphemeral(b);
    const cursor: Body = {
      case: 'ephemeral',
      value: {
        roomId: 'r',
        originClientId: 'peer',
        body: create(EphemeralBodySchema, { kind: { case: 'kvSet', value: { key: 'c' } } }),
      },
    };
    push(servers[0], cursor);
    await vi.waitFor(() => expect(b).toHaveBeenCalledTimes(1));
    expect(a).toHaveBeenCalledWith('peer', expect.anything());
    stopA();
    push(servers[0], cursor);
    await vi.waitFor(() => expect(b).toHaveBeenCalledTimes(2));
    expect(a).toHaveBeenCalledTimes(1);
    room.close();
  });
});

describe('watchConnectivity', () => {
  it('checks on each wake signal, only when visible, and stops cleanly', () => {
    const doc = Object.assign(new EventTarget(), { visibilityState: 'hidden' });
    const win = Object.assign(new EventTarget(), { document: doc });
    const checkConnection = vi.fn();
    const stop = watchConnectivity({ checkConnection }, win as unknown as Window);

    doc.dispatchEvent(new Event('visibilitychange'));
    expect(checkConnection).not.toHaveBeenCalled(); // hidden: nobody is looking
    doc.visibilityState = 'visible';
    doc.dispatchEvent(new Event('visibilitychange'));
    expect(checkConnection).toHaveBeenCalledTimes(1);
    for (const e of ['online', 'offline', 'pageshow']) win.dispatchEvent(new Event(e));
    expect(checkConnection).toHaveBeenCalledTimes(4);

    stop();
    doc.dispatchEvent(new Event('visibilitychange'));
    for (const e of ['online', 'offline', 'pageshow']) win.dispatchEvent(new Event(e));
    expect(checkConnection).toHaveBeenCalledTimes(4);
  });
});
