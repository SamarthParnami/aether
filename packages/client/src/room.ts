/**
 * Room — a client's live, self-healing view of one Aether room.
 *
 * `connect()` dials a {@link Transport}, sends a Join, and resolves once the gateway replies Joined
 * (client_id + snapshot + cursor). The Room folds each durable Event into a materialized key/value
 * state — the client-side mirror of the Go `roomcore` reducer (shared golden vectors keep them in
 * lockstep) — and notifies subscribers. `getState()`/`subscribe()` are the useState-like surface the
 * React hook (S5) builds on.
 *
 * Writing: `commit()` assigns a per-client monotonic `client_seq`, buffers the commit, and resolves
 * when the committed Event fans back to us — "fan-out is the ack". `(client_id, client_seq)` is the
 * dedup key, so a resend of an already-applied commit is a server-side no-op. `broadcast()` is the
 * lossy ephemeral tier.
 *
 * Recovery has two paths, both of which re-drive un-acked commits, and both exactly-once because of
 * the dedup key:
 *  - **Reconnect (S4a):** a dropped socket → re-dial with backoff → re-Join from the cursor → resend.
 *  - **In-place (S4b):** the socket stays up but the room's owner failed over — surfaced as
 *    `RoomStatus` FROZEN→LIVE. Un-acked commits are re-driven by a retry timer that fires regardless
 *    of FROZEN/LIVE. That "don't gate resends on LIVE" rule is load-bearing: an owner too old to send
 *    a ready marker brings LIVE only with its next event, and that event may be our own commit — so
 *    waiting for LIVE before resending would deadlock (the property the Go DST commit-chaos gate
 *    proves). The timer breaks it. Only `close()`, or a Join or sign-in refused for good, stops recovery.
 *  - **Failed Join:** the gateway can reject a Join with an `Error` frame while leaving the socket
 *    OPEN (its no-owner path), so no drop is observed. A transient code re-dials through the backoff;
 *    `INVALID` and `PERMISSION_DENIED` are terminal and fail `connect()`.
 *  - **Silent death:** sleep, a network switch or a dead middlebox leaves a socket that never closes
 *    and never speaks. Every wait on the peer is therefore bounded by `responseTimeoutMs`: the
 *    dial + Join, and a keepalive probe sent when the connection has been quiet for `keepAliveMs`.
 *    {@link Room.checkConnection} runs the same probe at once, for "the laptop just woke" signals.
 *
 * Commits go out strictly ONE AT A TIME (see `sendHead`) — the owner's per-client high-water dedup
 * makes an out-of-order arrival unrecoverable, so a queue is the only safe shape. While the room is
 * not live, a commit that was never sent gives way to a newer one for the same slide, person or key
 * (see `dropReplaced`), so a class is not walked through every slide of an outage. A commit already
 * inside the snapshot we rejoined with is never re-fanned; `Joined.last_client_seq` acks it. With a
 * server that does not send that, it fails with {@link CommitUnconfirmedError} rather than retrying
 * forever.
 */
import {
  classroomFromRoomState,
  type ClassroomState,
  ClientMessageSchema,
  emptyClassroom,
  emptyState,
  type EphemeralBody,
  EphemeralBodySchema,
  type Error as ServerError,
  ErrorReason,
  type Event,
  type EventBody,
  EventBodySchema,
  fold,
  foldClassroom,
  type Joined,
  type MaterializedState,
  type Nack,
  NackReason,
  type Refreshed,
  RefreshRefusal,
  type RoomStatus,
  RoomStatus_Status,
  type ServerMessage,
} from '@aether-rt/protocol';
import { type DescMessage, fromBinary, type MessageShape, toBinary } from '@bufbuild/protobuf';
import { create, type MessageInitShape } from '@bufbuild/protobuf';

import type { Client } from './client.js';
import { decodeServerMessage, encodeClientMessage } from './codec.js';
import { mistakeCode, type Platform, platformWith, timeSince } from './platform.js';
import {
  CLOSE_REMOVED,
  type CloseInfo,
  type Dialer,
  isSignInRefused,
  type Transport,
} from './transport.js';

/** The `body` oneof init accepted by `create(ClientMessageSchema, { body })` (a concrete case). */
type ClientBody = NonNullable<MessageInitShape<typeof ClientMessageSchema>['body']>;

export interface RoomOptions {
  /** Mints a fresh transport per (re)connect — the Room re-dials through it on reconnect. */
  dial: Dialer;
  /** The room to join. */
  roomId: string;
  /**
   * Invoked on a server Error frame, when a room_seq gap is detected (code `seq_gap`), when a
   * Join is answered with a snapshot behind the applied cursor (code `snapshot_rewind`: the room's
   * log was lost or restored, and the Room starts over from the snapshot), and once for a mistake in
   * the app, though the Room keeps trying: a WebSocket cannot be made here at all (code `no_socket`), or
   * `getToken` gave something that is no token (code `no_token`). Also each time the server refuses the new
   * token that was to take over on the open connection (code `token_refused`), such as one for another user:
   * the old one then serves until it ends.
   */
  onError?: (code: string, message: string) => void;
  /** Invoked for each received Ephemeral (another client's broadcast). Lossy — best-effort only. */
  onEphemeral?: (originClientId: string, body: EphemeralBody) => void;
  /** Invoked when the room's live/frozen status changes (false = FROZEN / re-homing, or refused for good). */
  onStatus?: (live: boolean) => void;
  /**
   * Backoff before reconnect attempt `n` (0-based), in ms. Default: exponential 100ms→5s cap, with
   * jitter so a whole class does not re-dial in the same instant after a server restart.
   */
  reconnectDelayMs?: (attempt: number) => number;
  /** Interval to re-drive un-acked commits while any are outstanding, in ms. Default 5000; 0 disables. */
  commitRetryMs?: number;
  /**
   * How many times a single commit may be sent before it is rejected with a
   * {@link CommitUnconfirmedError}. Default 10; 0 means never give up (the pre-1.0 behaviour, which
   * can loop forever against a commit the owner has already deduped). A send counts only when the
   * gateway demonstrably read it and neither an ack nor any other event followed. Time offline and
   * sends into a dead socket do not count, and an `UNAVAILABLE` Nack starts the count again. The one
   * failure this cannot tell apart is an owner that hangs without the gateway saying so.
   */
  commitMaxAttempts?: number;
  /**
   * Probe a connection that has been silent this long, in ms. Default 30000; 0 disables. Every quiet
   * client pays for this, so it is slow on purpose: the moments that matter are covered separately,
   * by {@link Room.checkConnection} on wake-up and by a probe when a write goes unanswered.
   */
  keepAliveMs?: number;
  /**
   * How long the server may take to answer before the connection is presumed dead and replaced, in
   * ms. Default 10000; 0 disables. It doubles (up to 60s) each time it runs out during a dial +
   * Join, or while a write is on the wire, so a link too slow to move a large snapshot or write in time
   * still gets it through eventually.
   */
  responseTimeoutMs?: number;
  /**
   * Replaces what the SDK takes from the browser, Node or React Native: any of the functions of
   * {@link Platform}; the rest stay as they are.
   */
  platform?: Partial<Platform>;
}

/** The same with a {@link Client} in place of `dial`. */
export interface ClientRoomOptions extends Omit<RoomOptions, 'dial'> {
  client: Client;
}

/** Notified after each applied state change; read the latest via {@link Room.getState}. */
export type StateListener = () => void;

/**
 * Where a Room is in its life, finer than live/not-live so a UI can say the right thing:
 *  - `idle` — `connect()` not called yet.
 *  - `connecting` — first dial + Join still under way; there is no state to show.
 *  - `live` — joined; events are flowing.
 *  - `frozen` — connected, but the room lost its owner. What is on screen may lag, and a write waits
 *    until there is an owner again. Keep accepting writes: with an older server a quiet room can stay
 *    `frozen` after the failover is over, until the next event, and that event may be the user's own write.
 *  - `reconnecting` — was joined, lost the connection, and is getting it back on its own.
 *  - `closed` — terminal: `close()`, or a Join or sign-in refused for good ({@link Room.closeError}).
 */
export type ConnectionStatus =
  | 'idle'
  | 'connecting'
  | 'live'
  | 'frozen'
  | 'reconnecting'
  | 'closed';

/** Receives another client's broadcast (and our own, echoed back). Lossy: best-effort only. */
export type EphemeralListener = (originClientId: string, body: EphemeralBody) => void;

/** Rejection of a {@link Room.commit} the server refused, carrying the wire {@link NackReason}. */
export class NackError extends Error {
  constructor(readonly reason: NackReason) {
    super(`commit rejected: ${NackReason[reason] ?? String(reason)}`);
    this.name = 'NackError';
  }
}

/**
 * The largest encoded event body, the same as the server's limit. Every event is stored for good and
 * delivered to everyone in the room, so store big content elsewhere and commit its address.
 */
export const MAX_BODY_BYTES = 64 * 1024;

/** The largest encoded broadcast body, the same as the server's limit. */
export const MAX_BROADCAST_BYTES = 16 * 1024;

/** Encode a body, or throw if it can never be delivered: too large, or not encodable at all. */
function encodeBody<S extends DescMessage>(
  schema: S,
  body: MessageShape<S>,
  limit: number,
): Uint8Array {
  let bytes: Uint8Array;
  try {
    bytes = toBinary(schema, body);
  } catch (cause) {
    throw new TypeError('body cannot be encoded', { cause });
  }
  if (bytes.length > limit)
    throw new RangeError(`body is ${bytes.length} bytes; the limit is ${limit}`);
  return bytes;
}

interface Waiter {
  resolve: () => void;
  reject: (err: Error) => void;
}

interface Outstanding {
  body: EventBody; // retained so recovery can re-send it
  waiters: Waiter[]; // its caller, and those of the writes that it replaced: they end together
  attempts: number; // sends a live server ignored, so an unackable commit fails instead of looping
  sent: boolean; // at least once
}

/** The most writes that may wait while the room is not live. */
export const MAX_WAITING_COMMITS = 500;

/**
 * Rejection of a {@link Room.commit} made while the room is not live and {@link MAX_WAITING_COMMITS}
 * writes wait already. It was not queued, and those that wait are kept: ask the user to wait for the
 * connection.
 */
export class QueueFullError extends Error {
  constructor() {
    super(`${MAX_WAITING_COMMITS} writes are waiting already, and the room is not live`);
    this.name = 'QueueFullError';
  }
}

/**
 * What a write sets, if a newer one for the same makes it pointless. An admin override never is: each
 * carries its reason. Nor is a kind that this version does not know.
 */
function target({ kind }: EventBody): string | undefined {
  switch (kind.case) {
    case 'slideSet':
      return kind.case;
    case 'muteSet':
    case 'handRaise':
    case 'removalSet':
      return `${kind.case} ${kind.value.participantId}`;
    case 'kvSet':
      return `${kind.case} ${kind.value.key}`;
    default:
      return undefined;
  }
}

/**
 * Somebody removed this person from the room. It is final for this Room, whatever token the next one
 * brings: the server refuses them for as long as the room exists, or until they are let back in.
 */
export class RemovedError extends Error {
  constructor() {
    super('removed from the room');
    this.name = 'RemovedError';
  }
}

/**
 * A commit a live server ignored {@link RoomOptions.commitMaxAttempts} times without ever acking it.
 *
 * Usually the owner has already deduped the commit, so it never fans the event out, and no
 * `Joined.last_client_seq` says that the commit is in (a server that does not send it). The SDK
 * then cannot tell "already durable" from "never applied".
 * The write is in an UNKNOWN state — the app must reconcile against room state, not retry blindly.
 */
export class CommitUnconfirmedError extends Error {
  constructor(readonly clientSeq: bigint) {
    super(
      `commit ${clientSeq} was never acknowledged after the maximum number of attempts; ` +
        `it may or may not be durable — reconcile against room state`,
    );
    this.name = 'CommitUnconfirmedError';
  }
}

/**
 * For {@link RoomOptions.reconnectDelayMs}: 100 ms, doubled for each attempt up to `maxMs`. Each wait is
 * between half of that and all of it, at random, so that a whole class does not come back at once.
 */
export const backoff =
  (maxMs: number) =>
  (attempt: number): number =>
    Math.min(maxMs, 100 * 2 ** attempt) * (0.5 + Math.random() / 2);

/** Ceiling on the growing response deadlines. */
const MAX_RESPONSE_MS = 60_000;
/** Deadline for the probe behind {@link Room.checkConnection}: someone is looking at the screen. */
const WAKE_PROBE_MS = 3000;
/** A new token is asked for at a random point between these two of a token's life. */
const REFRESH_FROM = 0.7;
const REFRESH_TO = 0.85;
/** checkConnection() may cut a backoff short, but only to this long after the last drop. */
const MIN_REDIAL_MS = 1000;

/** setTimeout fires AT ONCE for a delay it cannot represent, so "forever" has to mean "disabled". */
const delayOrOff = (ms: number): number => (ms > 0 && ms <= 0x7fffffff ? ms : 0);

type TimerName =
  | 'reconnectTimer'
  | 'retryTimer'
  | 'handshakeTimer'
  | 'keepAliveTimer'
  | 'probeTimer'
  | 'refreshTimer';

export class Room {
  /** What this Room and the hooks on it use of the browser, Node or React Native. */
  readonly platform: Platform;
  private readonly client: Client | undefined;
  private readonly dial: Dialer;
  private readonly roomId: string;
  /**
   * The gateway derives our client_id from this, so it lasts as long as the Room and is never shared:
   * the owner counts writes per client_id, and would take one Room's write for the other's.
   */
  private readonly nonce: string;
  private readonly onError: ((code: string, message: string) => void) | undefined;
  private readonly onEphemeral: ((originClientId: string, body: EphemeralBody) => void) | undefined;
  private readonly onStatus: ((live: boolean) => void) | undefined;
  private readonly reconnectDelayMs: (attempt: number) => number;
  private readonly commitRetryMs: number;
  private readonly commitMaxAttempts: number;
  private readonly keepAliveMs: number;
  private readonly responseTimeoutMs: number;

  private transport: Transport | undefined;
  private state: MaterializedState = emptyState();
  private classroom: ClassroomState = emptyClassroom();
  private cursor = 0n; // highest applied room_seq — the resume point
  private cursorAtSend = 0n; // the cursor when the head commit was last sent
  private version = 0; // bumped on every state change — the useSyncExternalStore snapshot (S5)
  private clientIdValue: string | undefined;
  private clientSeq = 0n; // last assigned per-client commit sequence
  private liveValue = false;
  private presenceIntervalValue = 0;

  private closedByUser = false;
  private paused = false;
  private joinPending = false; // a Join is on the wire and no Joined has come back yet
  private joined = false; // the CURRENT connection has answered our Join
  private inFlight: bigint | undefined; // the one commit currently on the wire (see sendHead)
  private reconnectAttempt = 0;
  private slowDials = 0; // in a row, that ran out of time; each doubles the time for the next one
  private hurried = 0; // dials in a row that checkConnection() gave up; each gets the next more time
  private dialAge: () => number = () => 0; // ms since the current transport was dialled
  private dialSeq = 0;
  private gapStreak = 0; // consecutive reconnects forced by a room_seq gap, with nothing applied since
  private heard = false; // a frame arrived since the last keepalive tick
  private commitPing: string | undefined; // the Ping sent right behind the head commit
  private commitRead = false; // …and its Pong came back, so the gateway has read the commit
  private probeStreak = 0; // deadlines missed with a write on the wire; each doubles the next one
  private droppedAt = 0; // when the pending reconnect was scheduled…
  private redialAt = 0; // …and when it is due
  private probeDueAt = 0; // when probeTimer fires
  private probeSeq = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private retryTimer: ReturnType<typeof setTimeout> | undefined;
  private handshakeTimer: ReturnType<typeof setTimeout> | undefined;
  private keepAliveTimer: ReturnType<typeof setTimeout> | undefined;
  private probeTimer: ReturnType<typeof setTimeout> | undefined;
  private refreshTimer: ReturnType<typeof setTimeout> | undefined;
  private tokenLife = 0; // ms that the token which counts now lasts in all
  private refreshPlan = 0; // counts the tokens that came into force

  private detach: (() => void) | undefined; // tells the client that this Room is done
  private connecting: Promise<void> | undefined; // the one connect() promise; makes connect() idempotent
  private joinWaiter: Waiter | undefined;
  private readonly pings = new Map<string, Waiter>();
  private readonly outstanding = new Map<bigint, Outstanding>(); // client_seq → un-acked commit
  private readonly listeners = new Listeners<[]>();
  private readonly connectionListeners = new Listeners<[]>();
  private readonly ephemeralListeners = new Listeners<Parameters<EphemeralListener>>();
  private readonly refusalListeners = new Listeners<[reason: NackReason]>();
  private notifiedStatus: ConnectionStatus = 'idle';
  private readonly mistakes = new Set<string>(); // those reported
  private closeErrorValue: Error | undefined;
  private lastCloseValue: CloseInfo | undefined;

  constructor(opts: RoomOptions | ClientRoomOptions) {
    const client = 'client' in opts ? opts.client : undefined;
    this.client = client;
    this.platform = platformWith(opts.platform, client?.platform);
    this.dial = client ? client.dialer(opts.roomId) : (opts as RoomOptions).dial;
    this.roomId = opts.roomId;
    this.nonce = this.platform.randomId();
    this.onError = opts.onError;
    this.onEphemeral = opts.onEphemeral;
    this.onStatus = opts.onStatus;
    this.reconnectDelayMs = opts.reconnectDelayMs ?? client?.reconnectDelayMs ?? backoff(5000);
    this.commitRetryMs = delayOrOff(opts.commitRetryMs ?? 5000);
    this.commitMaxAttempts = opts.commitMaxAttempts ?? 10;
    this.keepAliveMs = delayOrOff(opts.keepAliveMs ?? 30_000);
    this.responseTimeoutMs = delayOrOff(opts.responseTimeoutMs ?? 10_000);
  }

  /**
   * Dial, Join, and resolve on the first Joined. Drops thereafter auto-reconnect (see class docs).
   *
   * Idempotent: repeat calls return the SAME promise rather than dialing again. A second dial used
   * to overwrite `this.transport`, orphaning a fully-wired socket that nobody would ever close — and
   * when that orphan later dropped, its `onTransportClose` cleared the pointer to the *healthy*
   * connection, black-holing writes and reporting FROZEN over a live link. It also overwrote
   * `joinWaiter`, so the first caller's promise could never settle.
   */
  connect(): Promise<void> {
    if (this.closedByUser) return Promise.reject(new Error('room closed'));
    if (this.connecting) return this.connecting;
    this.connecting = new Promise<void>((resolve, reject) => {
      this.joinWaiter = { resolve, reject };
    });
    this.notifyStatus();
    if (this.closedByUser) return this.connecting; // by whoever heard of that
    this.detach = this.client?.attach(this); // it may pause this Room at once
    if (!this.paused) void this.openConnection();
    return this.connecting;
  }

  /** The materialized room state (last-write-wins key/value). Treat as read-only. */
  getState(): ReadonlyMap<string, Uint8Array> {
    return this.state;
  }

  /**
   * The classroom state (slide, mutes, raised hands, admin overrides). Immutable: the reference
   * changes only when a snapshot is adopted or an event changes it, so it is safe to compare.
   */
  getClassroom(): ClassroomState {
    return this.classroom;
  }

  /** The gateway-assigned client_id (stable across reconnects of this session), once joined. */
  clientId(): string | undefined {
    return this.clientIdValue;
  }

  /** Seconds between presence announcements that the server asks for; 0 if it has not said. */
  presenceIntervalSeconds(): number {
    return this.presenceIntervalValue;
  }

  /** The highest room_seq applied — the resume cursor. */
  currentSeq(): bigint {
    return this.cursor;
  }

  /** Whether the room is currently LIVE (true) or FROZEN / re-homing (false). */
  isLive(): boolean {
    return this.status() === 'live';
  }

  /** Where the connection stands; observe changes with {@link subscribeConnection}. */
  status(): ConnectionStatus {
    if (this.closedByUser) return 'closed';
    if (this.joined) return this.liveValue ? 'live' : 'frozen';
    if (this.clientIdValue !== undefined) return 'reconnecting'; // some Join has succeeded before
    return this.connecting ? 'connecting' : 'idle';
  }

  /** Commits issued but not yet confirmed durable. Non-zero means "saving…". */
  pendingCommits(): number {
    return this.outstanding.size;
  }

  /** Why the server or the sign-in refused this Room for good; undefined unless that is what closed it. */
  closeError(): Error | undefined {
    return this.closeErrorValue;
  }

  /**
   * How the last connection that was up ended; undefined if none has, or if it was the SDK that gave
   * up on it. It is for telling the user and for the next dial (which gets it as `lastClose`): the
   * Room reconnects whatever it says.
   *
   * A dial that fails does not change it, so a 4401 is still there for the dial after one that never
   * got as far as a new token. Nor does it show here: a handshake refused with 401 looks the same as
   * no network, in Node and in a browser. So drop a cached token after a failed dial too.
   */
  lastClose(): CloseInfo | undefined {
    return this.lastCloseValue;
  }

  /** A monotonically increasing version: changes whenever key/value or classroom state may have. */
  getVersion(): number {
    return this.version;
  }

  /** Subscribe to state changes; returns an unsubscribe. */
  subscribe(fn: StateListener): () => void {
    return this.listeners.add(fn);
  }

  /** Subscribe to changes of {@link status} or {@link pendingCommits}; returns an unsubscribe. */
  subscribeConnection(fn: StateListener): () => void {
    return this.connectionListeners.add(fn);
  }

  /** Subscribe to received broadcasts, alongside any `onEphemeral`; returns an unsubscribe. */
  subscribeEphemeral(fn: EphemeralListener): () => void {
    return this.ephemeralListeners.add(fn);
  }

  /** The server refused one of our broadcasts. It does not say which; nothing is sent again. */
  subscribeBroadcastRefused(fn: (reason: NackReason) => void): () => void {
    return this.refusalListeners.add(fn);
  }

  /**
   * Commit a durable event. Resolves when the committed Event fans back to us (fan-out is the ack);
   * rejects with a {@link NackError} if the server refuses it (except `UNAVAILABLE`, which is
   * transient — the commit stays buffered and is re-driven by recovery), or at once if the body is
   * over {@link MAX_BODY_BYTES}. Assigns the next per-client
   * `client_seq`, which together with `client_id` is the server's exactly-once dedup key.
   *
   * While the room is not live, only the newest unsent commit for the same slide, person's mute,
   * person's hand or key is kept. The promise of one that was replaced ends together with that of the
   * newest. With {@link MAX_WAITING_COMMITS} waiting, it rejects with a {@link QueueFullError}.
   */
  commit(body: EventBody): Promise<void> {
    // A closed Room can never re-drive anything: send() is a no-op with no transport and armRetry()
    // refuses to arm, so parking a waiter here would leave the promise unsettled forever. Reject
    // before burning a client_seq. Note `closedByUser` is also set by a terminal INVALID Join, so
    // this covers an app whose connect() failed and which never called close() itself.
    if (this.closedByUser) return Promise.reject(new Error('room closed'));
    // Also before burning a client_seq: once queued, it would block every later commit.
    // Queue a copy: the caller may change its object before this is sent, or re-sent.
    let copy: EventBody;
    try {
      copy = fromBinary(EventBodySchema, encodeBody(EventBodySchema, body, MAX_BODY_BYTES));
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }
    if (!this.isLive() && this.outstanding.size >= MAX_WAITING_COMMITS && !this.replaces(copy))
      return Promise.reject(new QueueFullError());
    this.clientSeq += 1n;
    const seq = this.clientSeq;
    return new Promise<void>((resolve, reject) => {
      const waiters = [{ resolve, reject }];
      this.outstanding.set(seq, { body: copy, waiters, attempts: 0, sent: false });
      if (!this.isLive()) this.dropReplaced();
      this.sendHead(); // queued behind any earlier un-acked commit — see sendHead
      this.armRetry();
      this.connectionListeners.emit();
    });
  }

  /**
   * Fire-and-forget an ephemeral broadcast (cursors, presence): lossy, unordered, never acked. One
   * over {@link MAX_BROADCAST_BYTES} is dropped and reported to `onError`.
   */
  broadcast(body: EphemeralBody): void {
    try {
      encodeBody(EphemeralBodySchema, body, MAX_BROADCAST_BYTES);
    } catch (error) {
      return this.reportError('bad_broadcast', (error as Error).message);
    }
    this.send({ case: 'broadcast', value: { roomId: this.roomId, body } });
  }

  /**
   * App-level keepalive/RTT probe: resolves when the matching Pong returns, rejects if the connection
   * drops first. `id` must be unique among in-flight pings (a duplicate rejects rather than orphaning
   * the earlier waiter), and there must be a live transport.
   */
  ping(id: string): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (this.pings.has(id)) {
        reject(new Error(`ping id ${id} already in flight`));
        return;
      }
      if (!this.transport) {
        reject(new Error('ping: not connected'));
        return;
      }
      this.pings.set(id, { resolve, reject });
      this.send({ case: 'ping', value: { id } });
    });
  }

  /**
   * Verify the connection now instead of at the next keepalive. Call it when something suggests the
   * link may have changed underneath us: the browser's `online`, or a tab becoming visible after the
   * laptop slept. Waiting out a backoff → dials now, or 1s after the drop if that was more recent (so
   * calling this whenever the room goes down cannot turn into a dial loop); connected → probes, and
   * replaces the connection if no answer comes; dialing for 3s or more → starts afresh, because a dial
   * from before the network changed can hang for a minute. The next one is then left alone for 6s, and
   * those after it for 12s, until one gets through: on a slow link a dial takes that long, however often
   * this is called. A no-op otherwise (just dialed, paused, closed).
   */
  checkConnection(): void {
    if (this.reconnectTimer) {
      const now = this.platform.now();
      const wait = Math.min(this.redialAt, this.droppedAt + MIN_REDIAL_MS) - now;
      if (wait > 0) return this.armReconnect(wait);
      this.clearTimer('reconnectTimer');
      void this.openConnection();
    } else if (this.joined) {
      // A write still uploading delays the Pong, so it gets the full deadline.
      const limit = this.responseTimeoutMs || WAKE_PROBE_MS;
      this.probe(this.inFlight === undefined ? Math.min(WAKE_PROBE_MS, limit) : limit);
    } else if (this.transport && this.dialAge() >= WAKE_PROBE_MS * 2 ** Math.min(this.hurried, 2)) {
      const hurried = this.hurried + 1;
      this.pause();
      this.resume();
      this.hurried = hurried;
    }
  }

  /**
   * Let go of the connection and make no new one until {@link resume}: for an app that stays in the
   * background. The Room keeps its state, its identity and its writes, and reads as `reconnecting`
   * (`connecting` if it never joined). Writes made meanwhile wait. The client of
   * `@aether-rt/react-native` uses these two itself, so with it a return to the screen resumes.
   */
  pause(): void {
    if (this.closedByUser || this.paused) return;
    this.paused = true;
    this.clearTimer('reconnectTimer');
    if (this.transport) this.replaceConnection(new Error('paused'));
  }

  /** Undo {@link pause}: dial now, as if for the first time. */
  resume(): void {
    if (this.closedByUser || !this.paused) return;
    this.paused = false;
    this.reconnectAttempt = this.slowDials = this.hurried = 0;
    if (this.connecting) void this.openConnection();
  }

  /** Stop reconnecting, close the connection, and reject anything in flight. Terminal. */
  close(): void {
    this.shutDown(new Error('room closed'));
  }

  /** The server or the sign-in said no for good. */
  private refuse(err: Error): void {
    const wasLive = this.liveValue;
    this.closeErrorValue = err;
    this.shutDown(err);
    if (!wasLive) return;
    this.liveValue = false;
    callApp(() => this.onStatus?.(false));
  }

  /** The one way to `closed`. */
  private shutDown(err: Error): void {
    if (this.closedByUser) return;
    this.closedByUser = true;
    this.clearTimer('reconnectTimer');
    this.clearTimer('retryTimer');
    const t = this.transport;
    this.dropTransport(); // first, so that whatever t reports while closing is ignored
    t?.close();
    this.detach?.();
    this.joinWaiter?.reject(err);
    this.joinWaiter = undefined;
    rejectAll(this.pings.values(), err);
    this.pings.clear();
    for (const o of this.outstanding.values()) rejectAll(o.waiters, err);
    this.outstanding.clear();
    this.notifiedStatus = 'closed';
    this.connectionListeners.emit();
  }

  // ===== connection lifecycle =====

  private async openConnection(): Promise<void> {
    if (this.closedByUser) return;
    // Defence in depth: never assign over a live transport without closing it. connect() is now
    // idempotent and the reconnect path is guarded by reconnectTimer, so this should be unreachable —
    // but an orphaned socket stays wired to our handlers, and its eventual drop would clear the
    // pointer to the healthy one.
    this.transport?.close();
    this.dropTransport();
    let t: Transport | undefined;
    // Every callback below first checks that `t` is still THE transport. One we already gave up on
    // (timed out, replaced) can still settle its open() or deliver a frame late, and acting on that
    // would clear or corrupt the healthy connection that took its place.
    const isCurrent = (): boolean => t !== undefined && this.transport === t;
    try {
      const seq = ++this.dialSeq;
      t = this.dial({ lastClose: this.lastCloseValue });
      // The app's own `dial` may have closed or paused the Room, or even resumed it with a new dial.
      if (this.paused || this.closedByUser || seq !== this.dialSeq) return t.close();
      this.transport = t;
      this.dialAge = timeSince(this.platform.now);
      this.armHandshakeTimer();
      await t.open({
        onMessage: (d) => {
          if (isCurrent()) this.receive(d);
        },
        onClose: (r, close) => {
          if (isCurrent()) this.onTransportClose(r, close);
        },
        openSocket: this.platform.openSocket,
        sendsHeaders: this.platform.sendsHeaders,
      });
      if (isCurrent()) this.sendJoin(this.cursor); // 0 on first connect, cursor on resume
    } catch (err) {
      if (t && !isCurrent()) return;
      if (isSignInRefused(err)) return this.refuse(err);
      this.dropTransport(); // a failed dial must not leave a dead transport behind
      this.reportMistake(err);
      this.scheduleReconnect();
    }
  }

  /** Bound the dial + Join: neither a hung connect nor an unanswered Join produces any event. */
  private armHandshakeTimer(): void {
    if (this.responseTimeoutMs <= 0) return;
    this.handshakeTimer = setTimeout(
      () => {
        this.handshakeTimer = undefined;
        this.slowDials++; // unlike one that failed at once, it may have been on a slow link
        this.replaceConnection(new Error('no answer to dial/Join in time'));
      },
      this.patient(this.responseTimeoutMs, this.slowDials),
    );
  }

  /** `ms` doubled per failure so far, up to the ceiling. */
  private patient(ms: number, failures: number): number {
    return Math.min(
      Math.max(MAX_RESPONSE_MS, this.responseTimeoutMs),
      ms * 2 ** Math.min(failures, 16),
    );
  }

  /** Give up on the current connection ourselves (its own onClose stays silent) and re-dial. */
  private replaceConnection(reason: Error): void {
    this.transport?.close();
    this.onTransportClose(reason);
  }

  private onTransportClose(reason?: Error, close?: CloseInfo): void {
    // A dial that failed or hung keeps it (see lastClose()). Once a Join is on its way, the server has
    // let the new connection in, so what ended the one before no longer matters.
    if (close || this.joined || this.joinPending) this.lastCloseValue = close;
    if (close?.code === CLOSE_REMOVED) return this.refuse(new RemovedError());
    // Pings are transient RTT probes — fail them. Outstanding commits SURVIVE for the resend on
    // reconnect (the whole point of recovery). A user close() is handled in close(), not here.
    this.dropTransport();
    this.scheduleReconnect();
    rejectAll(this.pings.values(), reason ?? new Error('connection closed'));
    this.pings.clear();
    this.setLive(false);
  }

  /**
   * Forget the current transport. Load-bearing for `ping()`, whose liveness check is
   * `this.transport`: leaving a dead transport in place made a ping issued while disconnected pass
   * the guard, park a waiter that never settled, and poison that ping id for the Room's lifetime.
   * Also clears the in-flight marker so the next connection re-sends the head commit, and every
   * timer that belongs to this connection rather than to the Room.
   */
  private dropTransport(): void {
    this.transport = undefined;
    this.inFlight = undefined;
    this.joined = false;
    this.joinPending = false;
    this.clearTimer('handshakeTimer');
    this.clearTimer('keepAliveTimer');
    this.clearTimer('probeTimer');
    this.clearTimer('refreshTimer');
  }

  private scheduleReconnect(): void {
    if (this.closedByUser || this.paused || this.reconnectTimer) return;
    this.droppedAt = this.platform.now();
    this.armReconnect(this.reconnectDelayMs(this.reconnectAttempt++));
  }

  private armReconnect(delay: number): void {
    this.clearTimer('reconnectTimer');
    this.redialAt = this.platform.now() + delay;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.openConnection();
    }, delay);
  }

  // ===== liveness =====

  private armKeepAlive(): void {
    this.clearTimer('keepAliveTimer');
    if (this.keepAliveMs <= 0) return;
    this.heard = false;
    this.keepAliveTimer = setTimeout(() => {
      this.keepAliveTimer = undefined;
      if (!this.heard) this.probe(this.responseTimeoutMs);
      this.armKeepAlive();
    }, this.keepAliveMs);
  }

  /**
   * Ask the server to say anything at all; ANY frame within the deadline proves the link works.
   * Returns the Ping's id. With no deadline (0) it still asks, but nothing happens if no answer comes.
   */
  private probe(deadlineMs: number): string {
    if (deadlineMs > 0) this.armProbeTimer(this.patient(deadlineMs, this.probeStreak));
    const id = `aether-probe-${++this.probeSeq}`;
    this.send({ case: 'ping', value: { id } });
    return id;
  }

  private armProbeTimer(deadlineMs: number): void {
    const now = this.platform.now();
    const dueAt = now + deadlineMs;
    // A probe already waiting keeps its deadline unless this one is sooner. Extending it would let
    // probes that repeat faster than they time out postpone the verdict forever.
    if (this.probeTimer && this.probeDueAt <= dueAt) return;
    this.clearTimer('probeTimer');
    this.probeDueAt = dueAt;
    this.probeTimer = setTimeout(() => {
      this.probeTimer = undefined;
      // Only a write can hold up a Pong for long, so only then is a miss a reason for patience.
      if (this.inFlight !== undefined) this.probeStreak++;
      this.replaceConnection(new Error('connection stopped responding'));
    }, deadlineMs);
  }

  // ===== a new token on the open connection =====

  /**
   * Ask for the next token in time: a whole class that signed in together must not ask, or reconnect, in
   * the same minute. The server says how long this one still counts, because a phone's clock can be wrong.
   * It says 0 if there is nothing to refresh, or if it is too old to take a new token.
   */
  private planRefresh(secondsLeft: number): void {
    this.clearTimer('refreshTimer');
    this.refreshPlan++;
    const tokens = this.transport?.tokens;
    if (!tokens || secondsLeft === 0) return;
    const spent = tokens.age();
    const left = secondsLeft * 1000;
    this.tokenLife = spent + left;
    // A token that is used again after a reconnect may be past that point. Then it is soon, but still spread.
    const from = Math.max(0, this.tokenLife * REFRESH_FROM - spent);
    const to = Math.max(left / 2, this.tokenLife * REFRESH_TO - spent);
    this.armRefresh(from + Math.random() * (to - from));
  }

  private armRefresh(ms: number): void {
    this.clearTimer('refreshTimer');
    this.refreshTimer = setTimeout(() => void this.refresh(), Math.min(ms, 0x7fffffff));
  }

  private async refresh(): Promise<void> {
    const t = this.transport;
    if (!t?.tokens) return;
    // Plan the next try before this one. Only a Refreshed that says yes calls it off, so it does not matter
    // how this one goes wrong. The old token stays good meanwhile, and there is time for two or three.
    const pause = this.tokenLife * (0.05 + Math.random() * 0.05);
    this.armRefresh(Math.max(pause, this.responseTimeoutMs));
    const plan = this.refreshPlan;
    try {
      const token = await t.tokens.next();
      if (this.transport === t && plan === this.refreshPlan)
        this.send({ case: 'refresh', value: { token } });
    } catch (err) {
      // The next dial asks for itself, and a newer token than this answer may be in force by now.
      if (this.transport !== t || plan !== this.refreshPlan) return;
      if (isSignInRefused(err)) return this.refuse(err);
      this.reportMistake(err);
    }
  }

  private onRefreshed({ refusal, tokenExpiresInSeconds }: Refreshed): void {
    if (refusal === RefreshRefusal.UNSPECIFIED) return this.planRefresh(tokenExpiresInSeconds);
    this.transport?.tokens?.refused();
    if (refusal === RefreshRefusal.UNAVAILABLE) return; // nobody's mistake
    const why = RefreshRefusal[refusal] ?? String(refusal);
    this.reportError('token_refused', `the server did not take the new token: ${why}`);
  }

  // ===== message handling =====

  private receive(data: Uint8Array): void {
    this.heard = true;
    this.clearTimer('probeTimer');
    this.handle(decodeServerMessage(data));
  }

  private handle(m: ServerMessage): void {
    switch (m.body.case) {
      case 'joined':
        this.onJoined(m.body.value);
        break;
      case 'event':
        this.onEvent(m.body.value);
        break;
      case 'nack':
        this.onNack(m.body.value);
        break;
      case 'roomStatus':
        this.onRoomStatus(m.body.value);
        break;
      case 'ephemeral':
        if (m.body.value.roomId === this.roomId && m.body.value.body) {
          const { originClientId, body } = m.body.value;
          callApp(() => this.onEphemeral?.(originClientId, body));
          this.ephemeralListeners.emit(originClientId, body);
        }
        break;
      case 'pong': {
        if (m.body.value.id === this.commitPing) {
          this.commitRead = true;
          this.probeStreak = 0;
        }
        const w = this.pings.get(m.body.value.id);
        if (w) {
          this.pings.delete(m.body.value.id);
          w.resolve();
        }
        break;
      }
      case 'refreshed':
        this.onRefreshed(m.body.value);
        break;
      case 'error':
        this.reportError(m.body.value.code, m.body.value.message);
        this.onServerError(m.body.value);
        break;
      default:
        break;
    }
  }

  /**
   * A server `Error` frame arriving while our Join is still unanswered means the Join FAILED — and
   * the gateway leaves the socket wide open when it happens (`handleJoin` replies Error and returns
   * without starting a relay), so no `onClose` fires and nothing else would ever retry. Left alone
   * the Room sat un-joined forever on a healthy-looking socket, `connect()` never settled, and every
   * later commit drew `Nack{NOT_JOINED}`.
   *
   * The codes split cleanly:
   *   UNAVAILABLE — no reachable owner / snapshot fetch failed: transient, so drop this connection
   *                 and let the reconnect backoff ride out the re-home.
   *   INVALID     — malformed frame, missing or mismatched session_nonce: retrying cannot help, so
   *                 fail `connect()` and stop.
   *   PERMISSION_DENIED — this principal may not enter this room: terminal for the same reason, and
   *                 a RemovedError if the server says that they were removed.
   * An unknown code is treated as transient: retrying is recoverable, giving up is not.
   */
  private onServerError({ code, message, reason }: ServerError): void {
    if (!this.joinPending || this.closedByUser) return;
    this.joinPending = false;

    if (code === 'INVALID' || code === 'PERMISSION_DENIED') {
      // Terminal: this session can never join.
      const removed = reason === ErrorReason.REMOVED;
      this.refuse(removed ? new RemovedError() : new Error(`join rejected: ${code}: ${message}`));
      return;
    }

    // Transient: tear the connection down so the normal reconnect path retries with backoff.
    this.lastCloseValue = undefined; // we end this one ourselves
    this.transport?.close();
    this.dropTransport();
    this.scheduleReconnect();
    this.setLive(false);
  }

  private onJoined(j: Joined): void {
    // Only the Joined that answers this connection's Join counts. Any other — a duplicated or
    // delayed frame, or a late answer to a Join this Room no longer waits for — is dropped: adopting
    // its snapshot would rewind state already applied. It changes no state, identity, handshake
    // timer or write; like every frame, it still counts as hearing from the server (receive()).
    if (!this.joinPending) return;
    this.clientIdValue = j.clientId;
    this.presenceIntervalValue = j.presenceIntervalSeconds;
    this.joinPending = false;
    this.joined = true;
    this.clearTimer('handshakeTimer');
    this.armKeepAlive();
    this.planRefresh(j.tokenExpiresInSeconds);
    // A successful join resets backoff, unless each join only leads to another gap.
    this.reconnectAttempt = this.gapStreak;
    this.slowDials = this.hurried = 0;
    if (j.snapshot && j.snapshot.roomSeq < this.cursor) {
      // The answer to our own Join, but behind what we already applied: the room's log was lost or
      // restored. Start over from it (the log is the truth), and say so: never silently.
      this.reportError(
        'snapshot_rewind',
        `joined at snapshot room_seq ${j.snapshot.roomSeq}, behind the applied cursor ${this.cursor}: starting over from the snapshot`,
      );
    }
    if (j.snapshot) {
      // Fresh join, or a deep resume where our cursor fell below the log's floor: adopt the snapshot
      // wholesale as the new base. Copy each value (protobuf-es decodes `bytes` as a view aliasing the
      // frame buffer) — matching the reducer's `fold`, so snapshot and folded state behave identically.
      this.state = emptyState();
      for (const [k, v] of Object.entries(j.snapshot.state?.entries ?? {}))
        this.state.set(k, v.slice());
      this.classroom = j.snapshot.state
        ? classroomFromRoomState(j.snapshot.state)
        : emptyClassroom();
      // The cursor is exactly the snapshot's materialized point. We deliberately do NOT advance it to
      // j.current_seq: current_seq can be the log head, ahead of the snapshot, and the relay streams
      // the events between them — jumping the cursor there would silently drop that backfill.
      this.cursor = j.snapshot.roomSeq;
    }
    // No snapshot ⇒ a resume from our cursor: keep the state we already have; the gateway streams the
    // events after `cursor` to backfill.
    this.setLive(true);
    this.bump();
    this.joinWaiter?.resolve(); // resolves the first connect(); a no-op on later reconnects
    this.joinWaiter = undefined;
    if (j.snapshot) this.settleUpTo(j.lastClientSeq);
    this.resendOutstanding(); // re-drive un-acked commits through the (re)connected owner
  }

  private onEvent(e: Event): void {
    // The owner leaves room_id empty on events. No ambiguity: each Room has a socket of its own.
    if (e.roomId !== '' && e.roomId !== this.roomId) return;
    // Fan-out is the ack: our own committed event returning resolves the outstanding commit. This runs
    // BEFORE the replay/gap gates below on purpose — the ack signals DURABILITY (the commit is in the
    // log), not local materialization. So an already-applied commit replayed during recovery still
    // acks even though its room_seq ≤ cursor, and a deep-resume that re-fans a subsumed commit resolves
    // it too. Local state may briefly lag the ack in a gap; the cursor-resume backfill reconciles it.
    if (e.originClientId === this.clientIdValue) this.ackCommit(e.originClientSeq);

    const expected = this.cursor + 1n;
    if (e.roomSeq < expected) return; // already applied — an idempotent replay
    if (e.roomSeq > expected) {
      // A gap: the log skipped ahead. Applying out of order would diverge from the Go reducer, so we
      // surface it and re-Join from the cursor, which makes the gateway backfill. The reconnect is
      // ours to start: the socket is healthy, so nothing else would, and every later event would be
      // refused as part of the same gap.
      this.reportError('seq_gap', `expected room_seq ${expected}, got ${e.roomSeq}`);
      if (this.closedByUser) return; // the app closed us from onError
      this.gapStreak++;
      this.replaceConnection(new Error('room_seq gap'));
      return;
    }
    if (e.body) {
      fold(this.state, e.body);
      this.classroom = foldClassroom(this.classroom, e.body);
    }
    this.cursor = e.roomSeq;
    this.gapStreak = 0;
    this.bump();
  }

  private onNack(n: Nack): void {
    if (n.roomId !== this.roomId) return;
    if (n.clientSeq === 0n) return this.refusalListeners.emit(n.reason); // writes count from 1
    const o = this.outstanding.get(n.clientSeq);
    if (!o) return;
    this.probeStreak = 0;
    if (this.inFlight === n.clientSeq) this.inFlight = undefined;
    // Both reasons the gateway can actually produce are TRANSIENT, so both stay buffered for the
    // retry timer / reconnect to re-drive:
    //   UNAVAILABLE — no reachable owner, i.e. mid-re-home.
    //   NOT_JOINED  — this connection has no relay for the room yet (its Join failed or is still in
    //                 flight). Rejecting here turned a failover the design is built to survive into
    //                 a permanent write failure for a commit the server never refused on the merits.
    // Every other reason is a real refusal → terminal.
    if (n.reason === NackReason.UNAVAILABLE || n.reason === NackReason.NOT_JOINED) {
      // UNAVAILABLE is an answer ("not now"), and it explains any silence before it, so the count
      // starts again: a long re-home must not reject a write. NOT_JOINED counts, since we hold a
      // Joined that says otherwise.
      o.attempts = n.reason === NackReason.NOT_JOINED ? o.attempts + 1 : 0;
      this.armRetry();
      return;
    }
    this.outstanding.delete(n.clientSeq);
    this.stopRetryIfDrained();
    rejectAll(o.waiters, new NackError(n.reason));
    this.sendHead();
    this.connectionListeners.emit();
  }

  private onRoomStatus(rs: RoomStatus): void {
    if (rs.roomId !== this.roomId) return;
    const live = rs.status === RoomStatus_Status.LIVE;
    this.setLive(live);
    // On the LIVE edge, re-drive immediately (a fast path over the retry timer).
    if (live) this.resendOutstanding();
  }

  /**
   * Commits that a snapshot already contains: their events come before it, so no replay will ever ack
   * them. `mark` is our highest client_seq in the snapshot. 0 is "none, or a server that does not
   * say"; then they are resent, and fail with {@link CommitUnconfirmedError} in the end.
   */
  private settleUpTo(mark: bigint): void {
    let settled = false;
    for (const [seq, o] of this.outstanding) {
      if (seq > mark || !o.sent) break; // in commit order; one never sent cannot be in there
      this.outstanding.delete(seq);
      resolveAll(o.waiters);
      settled = true;
    }
    if (!settled) return;
    this.stopRetryIfDrained();
    this.connectionListeners.emit();
  }

  /** Whether an unsent commit in the queue is for the same as `body`. */
  private replaces(body: EventBody): boolean {
    const what = target(body);
    if (what === undefined) return false;
    return [...this.outstanding.values()].some((o) => !o.sent && target(o.body) === what);
  }

  /**
   * Of the commits that were never sent, keep only the newest for each target. It stays where it is,
   * behind everything written before it, so the order between different targets holds. One that was
   * sent even once stays too: it may be in the log already.
   */
  private dropReplaced(): void {
    const latest = new Map<string, [seq: bigint, o: Outstanding]>();
    for (const [seq, o] of this.outstanding) {
      const what = o.sent ? undefined : target(o.body);
      if (what === undefined) continue;
      const older = latest.get(what);
      latest.set(what, [seq, o]);
      if (!older) continue;
      this.outstanding.delete(older[0]);
      // Onto the older list, which may be long: someone can drag a slider through a whole outage.
      for (const waiter of o.waiters) older[1].waiters.push(waiter);
      o.waiters = older[1].waiters;
    }
  }

  private ackCommit(clientSeq: bigint): void {
    const o = this.outstanding.get(clientSeq);
    if (o) {
      this.outstanding.delete(clientSeq);
      if (this.inFlight === clientSeq) this.inFlight = undefined;
      this.probeStreak = 0;
      this.stopRetryIfDrained();
      resolveAll(o.waiters);
      this.sendHead(); // the next queued commit may now go out
      this.connectionListeners.emit();
    }
  }

  /**
   * Send the lowest un-acked commit — and only that one.
   *
   * Strict one-at-a-time is load-bearing, not throttling. The owner dedups on a per-client
   * HIGH-WATER mark, so once client_seq N is applied every seq < N becomes permanently unappliable.
   * Letting N+1 reach a new owner while N is still buffered (say N drew a transient UNAVAILABLE
   * mid-re-home) burns a hole: N's resends are then silently swallowed as duplicates, no Event ever
   * fans back, and N's data never reaches the log — a lost write under an exactly-once contract.
   * Keeping exactly one commit on the wire makes that hole unconstructible, and mirrors the
   * one-op-in-flight-per-client contract the Go DST already models.
   */
  private sendHead(): void {
    // Not joined → nothing would reach an owner, and counting it as an attempt would exhaust
    // commitMaxAttempts during a long offline spell and reject a write nobody ever refused. The
    // next Joined re-drives the queue.
    if (!this.joined) return;
    if (this.inFlight !== undefined) return;
    const head = this.outstanding.entries().next();
    if (head.done) return;
    const [seq, o] = head.value;

    // A commit the owner has already deduped can never be acked by fan-out (see
    // CommitUnconfirmedError). Give up loudly rather than resending forever.
    if (this.commitMaxAttempts > 0 && o.attempts >= this.commitMaxAttempts) {
      this.outstanding.delete(seq);
      rejectAll(o.waiters, new CommitUnconfirmedError(seq));
      this.stopRetryIfDrained();
      this.sendHead(); // unblock whatever queued behind it
      this.connectionListeners.emit();
      return;
    }

    o.sent = true;
    this.cursorAtSend = this.cursor;
    this.inFlight = seq;
    this.commitPing = undefined;
    this.commitRead = false;
    this.sendCommit(seq, o.body);
  }

  /** Re-drive the head commit (recovery / retry timer): drop the in-flight marker, then re-send. */
  private resendOutstanding(): void {
    this.inFlight = undefined;
    this.sendHead();
  }

  // ===== commit retry timer (in-place, drop-less recovery) =====

  private armRetry(): void {
    if (this.closedByUser || this.retryTimer || this.commitRetryMs <= 0) return;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (this.outstanding.size === 0) return;
      this.chaseHead();
      this.armRetry(); // keep re-driving while anything is un-acked
    }, this.commitRetryMs);
  }

  /**
   * The head commit has gone unanswered for a while. Ask with a Ping before re-sending it: frames
   * arrive in order, so the Pong proves the gateway read the commit, and until it comes a second copy
   * would only queue behind the first (doubling the upload on the links that can least afford it). A
   * dead link is the probe deadline's job; the reconnect then re-sends.
   */
  private chaseHead(): void {
    if (this.inFlight !== undefined) {
      if (this.commitPing === undefined) {
        this.commitPing = this.probe(this.responseTimeoutMs);
        return;
      }
      if (!this.commitRead) return;
      const head = this.outstanding.get(this.inFlight);
      // Counted even while FROZEN. In a quiet room, LIVE may come only once an event flows (see top),
      // and that event may be the commit queued behind this one: waiting for LIVE would deadlock.
      // Not while events arrive, though: they come in order, so our ack may wait behind a backlog.
      if (head && this.cursor === this.cursorAtSend) head.attempts += 1;
    }
    this.resendOutstanding();
    if (this.inFlight !== undefined) this.commitPing = this.probe(this.responseTimeoutMs);
  }

  private stopRetryIfDrained(): void {
    if (this.outstanding.size === 0) this.clearTimer('retryTimer');
  }

  // ===== send helpers =====

  private send(body: ClientBody): void {
    try {
      this.transport?.send(encodeClientMessage(create(ClientMessageSchema, { body })));
    } catch {
      // Best-effort: a send racing a transport close/reopen is fine — recovery re-drives it.
    }
  }

  private sendJoin(fromSeq: bigint): void {
    this.joinPending = true;
    this.send({ case: 'join', value: { roomId: this.roomId, fromSeq, sessionNonce: this.nonce } });
  }

  private sendCommit(clientSeq: bigint, body: EventBody): void {
    this.send({ case: 'commit', value: { roomId: this.roomId, clientSeq, body } });
  }

  private setLive(live: boolean): void {
    if (this.liveValue !== live) {
      this.liveValue = live;
      if (!live) this.dropReplaced(); // what queued up before we knew
      callApp(() => this.onStatus?.(live));
    }
    this.notifyStatus(); // even if unchanged: frozen → reconnecting is not a change of `live`
  }

  private notifyStatus(): void {
    const now = this.status();
    if (now === this.notifiedStatus) return;
    this.notifiedStatus = now;
    this.connectionListeners.emit();
  }

  private clearTimer(which: TimerName): void {
    const t = this[which];
    if (t !== undefined) {
      clearTimeout(t);
      this[which] = undefined;
    }
  }

  private bump(): void {
    this.version++;
    this.listeners.emit();
  }

  private reportMistake(err: unknown): void {
    const code = mistakeCode(err);
    if (!code || this.mistakes.has(code)) return;
    this.mistakes.add(code);
    this.reportError(code, (err as Error).message);
  }

  private reportError(code: string, message: string): void {
    callApp(() => this.onError?.(code, message));
  }
}

/** Subscriptions that survive whatever a listener does: throw, unsubscribe, subscribe again. */
class Listeners<Args extends unknown[]> {
  // One object per subscription, so the same function subscribed twice is two subscriptions.
  private readonly entries = new Set<{ fn: (...args: Args) => void }>();

  add(fn: (...args: Args) => void): () => void {
    const entry = { fn };
    this.entries.add(entry);
    return () => this.entries.delete(entry);
  }

  emit(...args: Args): void {
    for (const entry of [...this.entries])
      if (this.entries.has(entry)) callApp(() => entry.fn(...args));
  }
}

/**
 * Run an app callback without letting it break the Room: one that throws mid-Join or mid-drop would
 * otherwise skip whatever recovery came after it. The error still surfaces as uncaught.
 */
function callApp(fn: () => void): void {
  try {
    fn();
  } catch (err) {
    queueMicrotask(() => {
      throw err;
    });
  }
}

function resolveAll(waiters: Iterable<Waiter>): void {
  for (const w of waiters) w.resolve();
}

/** Reject a batch of pending waiters with the same error. */
function rejectAll(waiters: Iterable<Waiter>, err: Error): void {
  for (const w of waiters) w.reject(err);
}
