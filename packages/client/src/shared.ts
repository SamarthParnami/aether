/**
 * Many Rooms on one connection, for a backend that sits in hundreds of them.
 *
 * Each Room works as it does alone: it joins, reconnects, resends and keeps its state by itself. What it
 * takes for its connection is a line of this one. So whatever goes wrong in one room stays in that room,
 * and a connection that is lost comes back once for all of them.
 *
 * It is an entry of its own, `@aether-rt/client/shared`, so that no app carries it along.
 */
import {
  ClientMessageSchema,
  ErrorReason,
  type Joined,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';

import { type Client, type ClientOptions, createClient } from './client.js';
import { decodeServerMessage, encodeClientMessage } from './codec.js';
import { TokenRefresh } from './refresh.js';
import { backoff } from './room.js';
import {
  CLOSE_REMOVED,
  type CloseInfo,
  type Dialer,
  isSignInRefused,
  type Transport,
  type TransportHandlers,
} from './transport.js';

export interface SharedClientOptions extends Omit<ClientOptions, 'getToken'> {
  /** As for {@link createClient}, for a token that opens every room on the connection. */
  getToken: () => ReturnType<ClientOptions['getToken']>;
  /** For logs: a new token that the server did not take, or something that `getToken` did wrong. */
  onError?: (code: string, message: string) => void;
}

/** A client whose Rooms share one connection. It is there while at least one Room is open. */
export interface SharedClient extends Client {
  readonly session: NonNullable<Client['session']>;
  /** Close the connection for good. Close the Rooms first: one that is open tries in vain to come back. */
  close(): void;
}

/** A dial or an answer that takes longer is not coming. Each dial in a row that does gets twice the time. */
const ANSWER_MS = 10_000;
const MAX_ANSWER_MS = 60_000;
/** A connection that has been silent this long is asked whether it is still there. */
const QUIET_MS = 30_000;

type ClientBody = NonNullable<MessageInitShape<typeof ClientMessageSchema>['body']>;

/** The first byte of a ClientMessage says what it is: here fields 1 and 5, and that each is a message. */
const JOIN = (1 << 3) | 2;
const PING = (5 << 3) | 2;

/**
 * For a server that acts as itself in many rooms. Not for an app: there each Room has a token, and so a
 * connection, of its own. Needs an Aether server that knows `Join.shared`. Two open Rooms for the same room
 * cannot be on one connection.
 */
export function createSharedClient({
  getToken,
  onError,
  ...options
}: SharedClientOptions): SharedClient {
  const one = createClient({ ...options, getToken: () => getToken() });
  const link = new Link(one, onError);
  let seq = 0n;
  return {
    platform: one.platform,
    session: { nonce: one.platform.randomId(), nextSeq: () => ++seq },
    attach: () => () => undefined,
    dialer: (roomId) => () => new Line(link, roomId),
    close: () => link.close(),
  };
}

/** One Room's part of the connection, which the Room takes for a connection of its own. */
class Line implements Transport {
  handlers: TransportHandlers | undefined;
  /** Its Join is on its way, and not answered yet. */
  asking = false;
  /** The server has let the Room in. Before that, whatever comes is for the Line that was here before. */
  joined = false;
  private state: 'new' | 'open' | 'closed' = 'new';

  constructor(
    private readonly link: Link,
    readonly roomId: string,
  ) {}

  async open(handlers: TransportHandlers): Promise<void> {
    if (this.state !== 'new') throw new Error('transport: closed before open');
    this.handlers = handlers;
    await this.link.add(this);
    if (this.isClosed()) throw new Error('transport: closed before open'); // in this very moment
    this.state = 'open';
  }

  private isClosed(): boolean {
    return this.state === 'closed';
  }

  send(data: Uint8Array): void {
    if (this.state !== 'open') throw new Error('transport: send before open or after close');
    this.link.send(this, data);
  }

  close(): void {
    const was = this.state;
    this.state = 'closed';
    if (was !== 'closed') this.link.remove(this, was === 'open');
  }

  /** The other side is done with this room, or the connection is gone. */
  end(reason: Error | undefined, close: CloseInfo | undefined): void {
    const was = this.state;
    this.state = 'closed';
    if (was === 'open') this.handlers?.onClose(reason, close);
  }
}

interface Waiting {
  up: () => void;
  failed: (err: unknown) => void;
}

/** The connection, and who is on it. */
class Link {
  private readonly dial: Dialer;
  private readonly lines = new Map<string, Line>();
  private readonly waiting = new Map<Line, Waiting>(); // for the connection to be there
  private socket: Transport | undefined; // dialling, or up
  private up = false;
  private closed = false;
  private failures = 0; // dials in a row that brought nobody in
  private slow = 0; // of those, the ones that ran out of time
  private notBefore = 0;
  private lastClose: CloseInfo | undefined;
  private heard = false;
  private pings = 0;
  private readonly late = new Map<string, number>(); // answers to come to Joins of Lines that are gone, by room
  private readonly asked = new Map<string, { line: Line; id: string }>(); // a Room's Ping, by the id it went out with
  private redialTimer: ReturnType<typeof setTimeout> | undefined;
  private answerTimer: ReturnType<typeof setTimeout> | undefined; // the dial, or any sign of life
  private quietTimer: ReturnType<typeof setTimeout> | undefined;
  private readonly refresh: TokenRefresh;
  private refreshing = false; // this connection's token is being looked after
  private readonly delay = backoff(5000);

  constructor(
    private readonly client: Client,
    private readonly onError: SharedClientOptions['onError'],
  ) {
    this.dial = client.dialer('');
    this.refresh = new TokenRefresh({
      send: (token) => this.write({ case: 'refresh', value: { token } }),
      // Every Room comes back, asks for a token, and hears it there.
      refuse: (err) => this.drop(err),
      failed: (err) => this.report('no_token', err instanceof Error ? err.message : String(err)),
      notTaken: (why) =>
        this.report('token_refused', `the server did not take the new token: ${why}`),
      leastPauseMs: ANSWER_MS,
    });
  }

  /** Resolves once the connection is there. */
  add(line: Line): Promise<void> {
    if (this.closed) return Promise.reject(new Error('the connection was closed for good'));
    if (this.lines.has(line.roomId))
      return Promise.reject(new Error('this room is open on the connection already'));
    this.lines.set(line.roomId, line);
    if (this.up) return Promise.resolve();
    return new Promise((up, failed) => {
      this.waiting.set(line, { up, failed });
      if (this.socket || this.redialTimer) return;
      const wait = Math.max(0, this.notBefore - this.client.platform.now());
      this.redialTimer = setTimeout(() => {
        this.redialTimer = undefined;
        void this.connect();
      }, wait);
    });
  }

  remove(line: Line, wasOpen: boolean): void {
    if (this.lines.get(line.roomId) !== line) return;
    this.lines.delete(line.roomId);
    this.waiting.get(line)?.failed(new Error('transport: closed before open'));
    this.waiting.delete(line);
    if (this.lines.size === 0) return this.hangUp();
    if (!wasOpen || !this.up) return;
    if (line.asking) this.late.set(line.roomId, (this.late.get(line.roomId) ?? 0) + 1);
    this.write({ case: 'leave', value: { roomId: line.roomId } });
  }

  send(line: Line, data: Uint8Array): void {
    if (data[0] === JOIN) line.asking = true;
    if (data[0] !== PING) return this.socket?.send(data);
    // Rooms number their Pings each for itself, and a Pong says nothing but the number.
    const { body } = fromBinary(ClientMessageSchema, data);
    if (body.case !== 'ping') return;
    const id = `${++this.pings}`;
    this.asked.set(id, { line, id: body.value.id });
    this.expectAnswer(); // the Room gives up on its line then, but it is the connection that is dead
    this.write({ case: 'ping', value: { id } });
  }

  close(): void {
    this.closed = true;
    const err = new Error('the connection was closed for good');
    for (const { failed } of this.waiting.values()) failed(err);
    this.waiting.clear();
    this.drop(err);
  }

  private async connect(): Promise<void> {
    if (this.lines.size === 0) return;
    const socket = this.dial({ lastClose: this.lastClose });
    this.socket = socket;
    const current = (): boolean => this.socket === socket;
    const patience = Math.min(MAX_ANSWER_MS, ANSWER_MS * 2 ** this.slow);
    this.answerTimer = setTimeout(() => {
      this.slow++;
      this.dialFailed(new Error('no answer to the dial in time'));
    }, patience);
    try {
      await socket.open({
        onMessage: (data) => {
          if (current()) this.receive(data);
        },
        onClose: (reason, close) => {
          if (!current()) return;
          this.lastClose = close;
          this.drop(reason, close);
        },
        openSocket: this.client.platform.openSocket,
        sendsHeaders: this.client.platform.sendsHeaders,
      });
    } catch (err) {
      if (current()) this.dialFailed(err);
      return;
    }
    if (!current()) return socket.close();
    this.lastClose = undefined;
    this.clearAnswer();
    this.up = true;
    this.watch();
    const waiting = [...this.waiting.values()];
    this.waiting.clear();
    for (const { up } of waiting) up();
  }

  /** Every Room hears of it, and comes back after a pause of its own. The next dial waits for its time too. */
  private dialFailed(err: unknown): void {
    this.hangUp();
    if (!isSignInRefused(err)) this.pause();
    const waiting = [...this.waiting];
    this.waiting.clear();
    for (const [line, { failed }] of waiting) {
      this.lines.delete(line.roomId);
      failed(err);
    }
  }

  /** The connection that was up is gone, or given up. */
  private drop(reason?: unknown, close?: CloseInfo): void {
    this.hangUp();
    this.pause();
    const lines = [...this.lines.values()].filter((line) => !this.waiting.has(line));
    for (const line of lines) this.lines.delete(line.roomId);
    // 4403 is about one room, and only a server that does not know `shared` closes for it.
    const why = close?.code === CLOSE_REMOVED ? undefined : close;
    for (const line of lines) line.end(reason instanceof Error ? reason : undefined, why);
  }

  private pause(): void {
    this.notBefore = this.client.platform.now() + this.delay(this.failures++);
  }

  private hangUp(): void {
    const socket = this.socket;
    this.socket = undefined;
    this.up = this.refreshing = false;
    this.refresh.stop();
    this.clearAnswer();
    clearTimeout(this.redialTimer);
    this.redialTimer = undefined;
    clearTimeout(this.quietTimer);
    this.asked.clear();
    this.late.clear();
    socket?.close();
  }

  // ===== is it still there? =====

  private watch(): void {
    this.heard = false;
    this.quietTimer = setTimeout(() => {
      if (!this.heard) {
        this.expectAnswer();
        this.write({ case: 'ping', value: { id: `${++this.pings}` } });
      }
      this.watch();
    }, QUIET_MS);
  }

  /** Anything that comes will do. */
  private expectAnswer(): void {
    this.answerTimer ??= setTimeout(
      () => this.drop(new Error('connection stopped responding')),
      ANSWER_MS,
    );
  }

  private clearAnswer(): void {
    clearTimeout(this.answerTimer);
    this.answerTimer = undefined;
  }

  // ===== what comes in =====

  private receive(data: Uint8Array): void {
    this.heard = true;
    this.clearAnswer();
    const { body } = decodeServerMessage(data);
    switch (body.case) {
      case 'joined':
        this.onJoined(body.value, data);
        break;
      case 'event':
      case 'ephemeral':
      case 'nack':
      case 'roomStatus': {
        const line = this.lines.get(body.value.roomId);
        if (line?.joined) line.handlers?.onMessage(data);
        break;
      }
      case 'error':
        this.onRoomError(body.value, data);
        break;
      case 'pong':
        this.onPong(body.value.id);
        break;
      case 'refreshed':
        this.refresh.answered(body.value);
        break;
      default:
        break;
    }
  }

  private onJoined(j: Joined, data: Uint8Array): void {
    this.failures = this.slow = 0;
    if (!this.refreshing) {
      this.refreshing = true;
      this.refresh.plan(this.socket?.tokens, j.tokenExpiresInSeconds);
    }
    const line = this.answered(j.roomId);
    if (!line) return;
    line.joined = true;
    line.handlers?.onMessage(data);
  }

  /** Each Join gets one answer, in order. Returns whose this one is, if they are still here. */
  private answered(roomId: string): Line | undefined {
    const late = this.late.get(roomId);
    if (late) {
      if (late === 1) this.late.delete(roomId);
      else this.late.set(roomId, late - 1);
      return undefined;
    }
    const line = this.lines.get(roomId);
    if (line) line.asking = false;
    return line;
  }

  private onRoomError(
    { roomId, reason, code, message }: Extract<ServerMessage['body'], { case: 'error' }>['value'],
    data: Uint8Array,
  ): void {
    if (roomId === '') return this.report(code, message);
    const line = this.lines.get(roomId);
    if (!line?.joined) return this.answered(roomId)?.handlers?.onMessage(data); // the answer to a Join
    if (reason !== ErrorReason.REMOVED && reason !== ErrorReason.JOIN_AGAIN)
      return line.handlers?.onMessage(data);
    // The server has ended this room: for the Room, the same as if its own connection had been closed.
    this.lines.delete(roomId);
    line.end(undefined, {
      code: reason === ErrorReason.REMOVED ? CLOSE_REMOVED : 1012,
      reason: message,
    });
    if (this.lines.size === 0) this.hangUp();
  }

  private onPong(id: string): void {
    const ping = this.asked.get(id);
    this.asked.delete(id);
    if (!ping || this.lines.get(ping.line.roomId) !== ping.line) return;
    const pong = create(ServerMessageSchema, { body: { case: 'pong', value: { id: ping.id } } });
    ping.line.handlers?.onMessage(toBinary(ServerMessageSchema, pong));
  }

  private write(body: ClientBody): void {
    try {
      this.socket?.send(encodeClientMessage(create(ClientMessageSchema, { body })));
    } catch {
      // It is being closed, and whoever needs to know hears of that.
    }
  }

  private report(code: string, text: string): void {
    try {
      this.onError?.(code, text);
    } catch (err) {
      queueMicrotask(() => {
        throw err;
      });
    }
  }
}
