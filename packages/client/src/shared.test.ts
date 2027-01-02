import {
  type ClientMessage,
  ClientMessageSchema,
  ErrorReason,
  type EventBody,
  EventBodySchema,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { TokenAnswer } from './client.js';
import { RemovedError, Room } from './room.js';
import { createSharedClient, type SharedClient } from './shared.js';
import { CLOSE_TOKEN_ENDED } from './transport.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => vi.useRealTimers());
const settle = (ms = 0): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);

type Reply = NonNullable<MessageInitShape<typeof ServerMessageSchema>['body']>;
type Body<K> = Extract<ClientMessage['body'], { case: K }>['value'];

const slide = (slideIndex: number): EventBody =>
  create(EventBodySchema, { kind: { case: 'slideSet', value: { deckId: 'd', slideIndex } } });

/** A server with a log for each room. It answers each frame at once, except in the rooms that hang. */
class Server {
  readonly logs = new Map<string, { from: string; seq: bigint; body: EventBody }[]>();
  /** The rooms joined on the connection there is now. */
  readonly joined = new Set<string>();
  /** Every frame, in order, and how often somebody connected. */
  readonly frames: ClientMessage['body'][] = [];
  readonly tokens: string[] = [];
  /** Frames for these rooms wait, until `wake`. */
  readonly hangs = new Set<string>();
  /** Takes connections and then says nothing at all. */
  deaf = false;
  /** Refuses connections. */
  down = false;
  secondsLeft = 0;
  private waiting: ClientMessage['body'][] = [];
  private socket: WebSocket | undefined;

  openSocket = (_: string, headers?: Record<string, string>): WebSocket => {
    this.tokens.push(headers?.Authorization?.replace('Bearer ', '') ?? '');
    const socket = {
      send: (data: Uint8Array) => {
        if (this.socket === socket) this.receive(fromBinary(ClientMessageSchema, data).body);
      },
      close: () => {
        if (this.socket === socket) this.forget();
      },
    } as unknown as WebSocket;
    queueMicrotask(() => {
      if (this.down) return void socket.onclose?.({ code: 1006 } as CloseEvent);
      this.socket = socket;
      socket.onopen?.({} as Event);
    });
    return socket;
  };

  get connected(): boolean {
    return this.socket !== undefined;
  }

  private forget(): void {
    this.socket = undefined;
    this.joined.clear();
    this.waiting = [];
  }

  drop(code = 1006): void {
    const { socket } = this;
    this.forget();
    socket?.onclose?.({ code, reason: '' } as CloseEvent);
  }

  of<K extends ClientMessage['body']['case']>(what: K): Body<K>[] {
    return this.frames.filter((f) => f.case === what).map((f) => f.value as Body<K>);
  }

  log(roomId: string): { from: string; seq: bigint; body: EventBody }[] {
    const log = this.logs.get(roomId) ?? [];
    this.logs.set(roomId, log);
    return log;
  }

  /** Somebody else writes. */
  write(roomId: string, body: EventBody, from = 'ola', seq = 0n): void {
    const log = this.log(roomId);
    log.push({ from, seq, body });
    if (this.joined.has(roomId)) this.sendEvent(roomId, log.length);
  }

  sendEvent(roomId: string, nth: number): void {
    const { from, seq, body } = this.log(roomId)[nth - 1]!;
    const value = {
      roomId,
      roomSeq: BigInt(nth),
      originClientId: from,
      originClientSeq: seq,
      body,
    };
    this.say({ case: 'event', value });
  }

  say(body: Reply): void {
    if (this.deaf) return;
    const data = toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })).slice();
    const { socket } = this;
    queueMicrotask(() => {
      if (this.socket === socket) socket?.onmessage?.({ data: data.buffer } as MessageEvent);
    });
  }

  wake(): void {
    this.hangs.clear();
    for (const body of this.waiting.splice(0)) this.answer(body);
  }

  private receive(body: ClientMessage['body']): void {
    this.frames.push(body);
    if (body.case === 'ping') return this.say({ case: 'pong', value: { id: body.value.id } });
    if (body.case === 'refresh')
      return this.say({ case: 'refreshed', value: { tokenExpiresInSeconds: this.secondsLeft } });
    const roomId = (body.value as { roomId?: string } | undefined)?.roomId ?? '';
    if (this.hangs.has(roomId)) this.waiting.push(body);
    else this.answer(body);
  }

  private answer(body: ClientMessage['body']): void {
    if (body.case === 'leave') return void this.joined.delete(body.value.roomId);
    if (body.case === 'commit') {
      const { roomId, clientSeq, body: event } = body.value;
      const mark = this.log(roomId).reduce(
        (m, e) => (e.from === 'me' && e.seq > m ? e.seq : m),
        0n,
      );
      if (clientSeq > mark) this.write(roomId, event!, 'me', clientSeq);
    }
    if (body.case !== 'join') return;
    const { roomId, fromSeq } = body.value;
    const log = this.log(roomId);
    this.joined.add(roomId);
    const snapshot = fromSeq === 0n ? { roomSeq: BigInt(log.length), state: {} } : undefined;
    this.say({
      case: 'joined',
      value: {
        roomId,
        clientId: 'me',
        currentSeq: BigInt(log.length),
        tokenExpiresInSeconds: this.secondsLeft,
        ...(snapshot && { snapshot }),
      },
    });
    if (fromSeq > 0n)
      for (let nth = Number(fromSeq) + 1; nth <= log.length; nth++) this.sendEvent(roomId, nth);
  }
}

interface Rig {
  server: Server;
  client: SharedClient;
  asked: () => number;
  errors: string[];
  open: (roomId: string, before?: (room: Room) => void) => Room;
}

function rig(getToken?: (nth: number) => TokenAnswer): Rig {
  const server = new Server();
  let asked = 0;
  const errors: string[] = [];
  const client = createSharedClient({
    url: 'wss://aether.test/v1/ws',
    getToken: () => (getToken ?? ((n: number) => `token-${n}`))(++asked),
    onError: (code) => errors.push(code),
    platform: { openSocket: server.openSocket, sendsHeaders: () => true },
  });
  const open = (roomId: string, before?: (room: Room) => void): Room => {
    const room = new Room({ client, roomId, signals: false });
    before?.(room);
    room.connect().catch(() => undefined);
    return room;
  };
  return { server, client, errors, open, asked: () => asked };
}

const slides = (room: Room): { seen: number[]; resets: () => number } => {
  const seen: number[] = [];
  let resets = 0;
  room.subscribeEvent(({ body }) => {
    if (body?.kind.case === 'slideSet') seen.push(body.kind.value.slideIndex);
  });
  room.subscribeReset(() => resets++);
  return { seen, resets: () => resets };
};

const MANY = 500;
const names = Array.from({ length: MANY }, (_, n) => `room-${n}`);

describe('many Rooms on one connection', () => {
  it('500 join on one, as one client, and each hears only its own', async () => {
    const { server, asked, open } = rig();
    const rooms = names.map((name) => open(name));
    await settle();
    expect(rooms.every((r) => r.isLive())).toBe(true);
    expect([server.tokens.length, asked()]).toEqual([1, 1]);
    const joins = server.of('join');
    expect(joins).toHaveLength(MANY);
    expect(new Set(joins.map((j) => j.sessionNonce)).size).toBe(1);
    expect(joins.every((j) => j.shared && j.withoutSignals)).toBe(true);

    const heard = rooms.map(slides);
    names.forEach((name, n) => server.write(name, slide(n)));
    await settle();
    expect(heard.map((h) => h.seen)).toEqual(names.map((_, n) => [n]));
  });

  it('one counter for all writes, also for a room that is opened again; one on the wire in each room', async () => {
    const { server, open } = rig();
    const [a, b] = [open('a'), open('b')];
    await settle();
    await Promise.all([a.commit(slide(1)), b.commit(slide(2)), a.commit(slide(3)), settle()]);
    expect(server.of('commit').map((c) => [c.roomId, c.clientSeq])).toEqual([
      ['a', 1n],
      ['b', 2n],
      ['a', 3n],
    ]);

    a.close();
    await settle();
    expect(server.of('leave').map((l) => l.roomId)).toEqual(['a']);
    const again = open('a');
    await settle();
    await Promise.all([again.commit(slide(4)), settle()]);
    expect(server.log('a').map((e) => e.seq)).toEqual([1n, 3n, 4n]); // at 1 again, it would have been dropped

    server.hangs.add('a');
    void again.commit(slide(5));
    void again.commit(slide(6));
    await Promise.all([b.commit(slide(7)), settle()]); // b does not wait for a
    expect(server.of('commit').filter((c) => c.roomId === 'a')).toHaveLength(4); // and 6 waits for 5
    server.wake();
    await settle();
    expect(server.log('a')).toHaveLength(5);
  });

  it('comes back once for all of them, each from where it was, with its write', async () => {
    const { server, open } = rig();
    const rooms = names.map((name) => open(name));
    await settle();
    const heard = rooms.map(slides);
    names.forEach((name, n) => server.write(name, slide(n)));
    await settle();
    server.hangs.add('room-7');
    const write = rooms[7]!.commit(slide(1000));
    await settle();
    server.drop();
    server.hangs.clear();
    expect(rooms.map((r) => r.status())).toEqual(names.map(() => 'reconnecting'));
    names.forEach((name) => server.write(name, slide(2000)));
    await settle(1000);
    await write;
    expect(server.tokens).toHaveLength(2);
    expect(rooms.every((r) => r.isLive())).toBe(true);
    expect(
      server
        .of('join')
        .slice(MANY)
        .every((j) => j.fromSeq === 1n),
    ).toBe(true);
    expect(heard.map((h) => h.seen)).toEqual(
      names.map((_, n) => (n === 7 ? [7, 2000, 1000] : [n, 2000])),
    );
    expect(heard.every((h) => h.resets() === 0)).toBe(true);
  });

  it('does not dial more often while the server is away than one Room would', async () => {
    const { server, open } = rig();
    server.down = true;
    const rooms = names.slice(0, 50).map((name) => open(name));
    await settle(60_000);
    expect(server.tokens.length).toBeGreaterThan(10);
    expect(server.tokens.length).toBeLessThan(30);
    server.down = false;
    await settle(10_000);
    expect(rooms.every((r) => r.isLive())).toBe(true);
  });

  it('a room that the server ends comes back by itself, or stays away if they were removed', async () => {
    const { server, open } = rig();
    const heard: ReturnType<typeof slides>[] = [];
    const [a, b, c] = ['a', 'b', 'c'].map((name) => open(name, (r) => heard.push(slides(r)))) as [
      Room,
      Room,
      Room,
    ];
    await settle();
    expect(heard.map((h) => h.resets())).toEqual([0, 0, 0]); // the first state replaces nothing
    const end = (roomId: string, reason: ErrorReason): void => {
      server.joined.delete(roomId);
      server.logs.set(roomId, []);
      server.say({ case: 'error', value: { roomId, reason, code: 'UNAVAILABLE', message: '' } });
    };
    end('a', ErrorReason.JOIN_AGAIN);
    end('c', ErrorReason.REMOVED);
    await settle();
    expect([a, b, c].map((r) => r.status())).toEqual(['reconnecting', 'live', 'closed']);
    expect(c.closeError()).toBeInstanceOf(RemovedError);
    await settle(1000);
    expect(a.isLive()).toBe(true);
    expect(heard.map((h) => h.resets())).toEqual([1, 0, 0]);
    expect(server.of('join').map((j) => j.roomId)).toEqual(['a', 'b', 'c', 'a']);
    expect(server.of('leave')).toEqual([]); // the server had ended them
    expect(server.tokens).toHaveLength(1);

    a.close();
    b.close();
    const d = open('d');
    await settle(1000);
    end('d', ErrorReason.REMOVED);
    await settle();
    expect([d.status(), server.connected]).toEqual(['closed', false]); // nobody is left on it
  });

  it('a 4403 is about one room, so it is not taken for the end of all of them', async () => {
    const { server, open } = rig();
    const rooms = [open('a'), open('b')];
    await settle();
    server.drop(4403); // a server that does not know `shared`
    await settle(1000);
    expect(rooms.map((r) => r.status())).toEqual(['live', 'live']);
  });

  it('a Join that is refused closes its Room and no other', async () => {
    const { server, open } = rig();
    const b = open('b');
    await settle();
    server.hangs.add('a');
    const a = open('a');
    await settle();
    const refusal = { roomId: 'a', code: 'PERMISSION_DENIED', message: 'no' };
    server.say({ case: 'error', value: refusal });
    await settle();
    expect([a.status(), b.status()]).toEqual(['closed', 'live']);
    expect(a.closeError()?.message).toContain('PERMISSION_DENIED');
  });

  it('a Join that nobody answers is given up by its Room alone, with more patience each time', async () => {
    const { server, open } = rig();
    const b = open('b');
    await settle();
    server.hangs.add('a');
    const a = open('a');
    const joins = (): number => server.of('join').filter((j) => j.roomId === 'a').length;
    await settle(9_900);
    expect(joins()).toBe(1);
    await settle(200);
    expect([joins(), server.of('leave').length]).toEqual([2, 1]);
    await settle(19_500);
    expect(joins()).toBe(2);
    await settle(1_000);
    expect(joins()).toBe(3);
    server.wake(); // all at once: the first answers are for Joins that were given up
    await settle(10);
    expect([a.status(), b.status()]).toEqual(['live', 'live']);
    expect(server.tokens).toHaveLength(1);
  });

  it('what was meant for a Room that has left does not reach the next one for that room', async () => {
    const { server, open } = rig();
    open('b');
    await settle();
    server.write('a', slide(1));
    server.write('a', slide(2));
    server.hangs.add('a');
    const first = open('a');
    await settle();
    first.close();
    const second = open('a');
    await settle();
    server.say({ case: 'joined', value: { roomId: 'a', clientId: 'me', currentSeq: 77n } }); // the first one's
    server.sendEvent('a', 2); // after 0 it would look like a gap
    await settle();
    expect(second.status()).toBe('connecting');
    server.say({
      case: 'joined',
      value: { roomId: 'a', clientId: 'me', currentSeq: 2n, snapshot: { roomSeq: 2n, state: {} } },
    });
    await settle(1000);
    expect([second.status(), second.currentSeq()]).toEqual(['live', 2n]);
    expect(server.of('join')).toHaveLength(3);

    // An answer that never came, because the connection was lost, is not waited for on the next one.
    second.close();
    open('a').close(); // not even asked
    const third = open('a');
    await settle();
    third.close();
    const fourth = open('a');
    server.hangs.clear();
    server.drop();
    await settle(1000);
    expect(fourth.status()).toBe('live');
  });

  it('closes with the last Room, and is there again for the next', async () => {
    const { server, open } = rig();
    const [a, b] = [open('a'), open('b')];
    await settle();
    a.close();
    expect(server.connected).toBe(true);
    b.close();
    expect(server.connected).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
    const c = open('c');
    await settle(1000);
    expect(c.isLive()).toBe(true);
    const joins = server.of('join');
    expect(joins.at(-1)?.sessionNonce).toBe(joins[0]?.sessionNonce);
  });

  it('close() ends it for good, and a Room that is still open says so', async () => {
    const { server, client, open } = rig();
    const a = open('a');
    await settle();
    client.close();
    expect([server.connected, a.status()]).toEqual([false, 'reconnecting']);
    await settle(60_000);
    expect(server.tokens).toHaveLength(1);
  });

  it('Pings of two Rooms with the same id are two', async () => {
    const { open } = rig();
    const [a, b] = [open('a'), open('b')];
    await settle();
    const ends: string[] = [];
    void a.ping('x').then(() => ends.push('a'));
    void b.ping('x').then(() => ends.push('b'));
    await settle();
    expect(ends).toEqual(['a', 'b']);
  });
});

describe('the connection itself', () => {
  it('has one token, and hands the next one over once', async () => {
    const { server, asked, open } = rig((n) => ({ token: `token-${n}`, expiresInSeconds: 300 }));
    server.secondsLeft = 300;
    names.forEach((name) => open(name));
    await settle(209_000);
    expect([asked(), server.of('refresh').length]).toEqual([1, 0]);
    await settle(47_000); // 85% of 300 s are over
    expect(server.of('refresh').map((r) => r.token)).toEqual(['token-2']);
    expect([asked(), server.tokens.length]).toEqual([2, 1]);
    server.drop(CLOSE_TOKEN_ENDED);
    await settle(1000);
    expect(server.tokens).toEqual(['token-1', 'token-3']); // the one that ended is not shown again
  });

  it('hands over a token that was slow to come, whoever joined meanwhile', async () => {
    let give: (token: string) => void = () => undefined;
    const { server, open } = rig((n) =>
      n === 1
        ? { token: 'token-1', expiresInSeconds: 300 }
        : (new Promise((r) => (give = r)) as never),
    );
    server.secondsLeft = 300;
    open('a');
    await settle(256_000);
    open('b');
    await settle();
    give('token-2');
    await settle();
    expect(server.of('refresh').map((r) => r.token)).toEqual(['token-2']);
  });

  it('comes back at once after each of many drops: only failures in a row add up', async () => {
    const { server, open } = rig();
    const a = open('a');
    await settle();
    for (let n = 0; n < 8; n++) {
      server.drop();
      await settle(250);
      expect(a.isLive()).toBe(true);
    }
  });

  it('with no more tokens to have, every Room closes and says why', async () => {
    const { server, open } = rig((n) => (n === 1 ? { token: 't', expiresInSeconds: 300 } : null));
    server.secondsLeft = 300;
    const rooms = names.map((name) => open(name));
    await settle(300_000);
    expect(new Set(rooms.map((r) => r.closeError()?.name))).toEqual(
      new Set(['SignInRefusedError']),
    );
    expect(server.connected).toBe(false);
  });

  it('that no longer answers is replaced: once it was silent for 30 s, and sooner if somebody writes', async () => {
    for (const writes of [false, true]) {
      const { server, open } = rig();
      const rooms = [open('a'), open('b')];
      await settle();
      server.deaf = true;
      if (writes) rooms[0]!.commit(slide(1)).catch(() => undefined); // of the Room closed below
      await settle(writes ? 14_000 : 69_000); // the Joined counts for the first 30 s
      expect(server.tokens).toHaveLength(1);
      server.deaf = false;
      await settle(2500);
      expect(server.tokens).toHaveLength(2);
      await settle(2000);
      expect(rooms.map((r) => r.status())).toEqual(['live', 'live']);
      rooms.forEach((r) => r.close());
    }
  });

  it('is not given up while it is only quiet', async () => {
    const { server, open } = rig();
    open('a');
    await settle(600_000);
    expect(server.tokens).toHaveLength(1);
    expect(server.of('ping').length).toBeGreaterThan(8);
  });

  it('a dial that hangs is given up, with more patience each time', async () => {
    const { server, open } = rig();
    const sockets: number[] = [];
    server.openSocket = () => {
      sockets.push(Date.now());
      return { close: () => undefined } as unknown as WebSocket;
    };
    const client = createSharedClient({
      url: 'wss://aether.test/v1/ws',
      getToken: () => 't',
      platform: { openSocket: server.openSocket, sendsHeaders: () => true },
    });
    void open; // that one dials the other way
    for (let n = 0; n < 20; n++) {
      const room = new Room({ client, roomId: `r-${n}` });
      room.connect().catch(() => undefined);
      await settle(3000); // somebody new all the time
    }
    expect(sockets.length).toBeGreaterThan(2);
    expect(sockets.length).toBeLessThan(5); // 10 s, 20 s, 40 s
  });

  it('says what the app should look into, and survives a log that throws', async () => {
    const { server, errors, open } = rig((n) =>
      n === 1 ? { token: 't', expiresInSeconds: 100 } : ({} as TokenAnswer),
    );
    server.secondsLeft = 100;
    open('a');
    await settle(86_000);
    expect(errors).toContain('no_token');
    server.say({ case: 'error', value: { code: 'INVALID', message: 'malformed' } });
    await settle();
    expect(errors).toContain('INVALID');
  });
});
