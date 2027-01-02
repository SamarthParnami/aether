/**
 * Transport — the byte-frame seam under the Aether SDK.
 *
 * The SDK speaks the WebSocket envelope (length-implicit binary Protobuf frames) over an abstract
 * duplex byte-frame channel, NOT a concrete `WebSocket`. This is the TS counterpart of the Go
 * gateway's `frameConn` seam: production uses {@link webSocketTransport}, while every behaviour test
 * runs over {@link memoryTransportPair} with a scripted server — no real socket, deterministic,
 * fast. A Transport is single-use (like a WebSocket, it can't reopen); reconnection creates a fresh
 * one via a {@link Dialer}, mirroring the gateway relay re-dialing its owner.
 */
import { defaultPlatform, newSocket, type Platform, type SocketHeaders } from './platform.js';

/** How the other side, or the network, ended a WebSocket. */
export interface CloseInfo {
  /**
   * The WebSocket close code: {@link CLOSE_TOKEN_ENDED} or {@link CLOSE_REMOVED} from Aether, 1006
   * when the connection was lost without a goodbye. Treat one you do not know like 1006.
   */
  code: number;
  /** For logs only; may be empty. */
  reason: string;
}

/** From the server: the token's time is up. The next dial needs a new one. */
export const CLOSE_TOKEN_ENDED = 4401;

/** From the server: somebody removed this person from the room. They may not come back. */
export const CLOSE_REMOVED = 4403;

/** Callbacks the SDK registers when it opens a transport. */
export interface TransportHandlers {
  /** A binary frame arrived from the peer. */
  onMessage(data: Uint8Array): void;
  /**
   * The connection dropped (peer close, network error, or transport failure). Fires at most once.
   * `close` is what the WebSocket said about it, if there was one.
   */
  onClose(reason?: Error, close?: CloseInfo): void;
  /**
   * How the Room's platform opens a WebSocket, for a transport that needs one. If you wrap a
   * transport, pass these handlers on as they are, or spread them: without this it uses the default.
   */
  openSocket?: Platform['openSocket'];
  /** Whether that can send headers. */
  sendsHeaders?: Platform['sendsHeaders'];
}

/** Where an open connection gets its next token from, so that it can go on when the one it has ends. */
export interface TokenSource {
  /** How long ago the token that was offered last was asked for, in ms. */
  age(): number;
  /** A new token. Rejects like a dial: with a {@link SignInRefusedError} if there will be none. */
  next(): Promise<string>;
  /** The server did not take the last one: do not offer it again. */
  refused(): void;
}

/** A single-use duplex byte-frame channel to the gateway. */
export interface Transport {
  /** Open the channel and register handlers. Resolves when ready to {@link send}; rejects on connect failure. */
  open(handlers: TransportHandlers): Promise<void>;
  /** Send one binary frame. Throws if the transport is closed. */
  send(data: Uint8Array): void;
  /** Close locally. Idempotent; does NOT fire the local `onClose` (the SDK initiated it). */
  close(): void;
  /** Without it, the connection ends with its token (4401), and the Room dials again. */
  tokens?: TokenSource | undefined;
}

/**
 * Reject a dial with this when trying again cannot help: the user is signed out, or was removed from
 * the class. The room then closes, with this as its `closeError()`, and rejects the writes it still
 * holds. For anything that may pass, such as a sign-in service that is down, reject with any other
 * error and the room keeps trying.
 */
export class SignInRefusedError extends Error {
  constructor(message = 'sign-in refused', options?: ErrorOptions) {
    super(message, options);
    this.name = 'SignInRefusedError';
  }
}

/** By name: an app that mixes `import` and `require` has two copies of the class. */
export const isSignInRefused = (err: unknown): err is SignInRefusedError =>
  err instanceof Error && err.name === 'SignInRefusedError';

/** What a {@link Dialer} may want to know about the connection it replaces. */
export interface DialContext {
  /** The same as {@link Room.lastClose}. */
  lastClose: CloseInfo | undefined;
}

/**
 * Mints a fresh Transport per (re)connect attempt — the SDK never reuses a closed one. The Room always
 * passes the context. One that caches a token drops it when `lastClose` is {@link CLOSE_TOKEN_ENDED}.
 */
export type Dialer = (context?: DialContext) => Transport;

// ===== Production transport: browser / Node-22 global WebSocket =====

export interface WebSocketTransportOptions {
  /** Override the WebSocket constructor (defaults to the platform's) — for injection/tests. */
  WebSocketCtor?: typeof WebSocket;
  /**
   * Request headers, for a token that should not be in the URL. Like `url`, a function is called on
   * every dial. Node and React Native send them; in a browser, which cannot, every dial fails.
   */
  headers?: SocketHeaders | (() => SocketHeaders | Promise<SocketHeaders>);
}

/**
 * A {@link Transport} over a real WebSocket: the global one (browsers, Node ≥22 and React Native),
 * unless the Room's {@link Platform} opens sockets another way. With `binaryType='arraybuffer'`
 * frames arrive as bytes. Non-binary frames are dropped (the SDK envelope is binary-only, matching
 * the gateway's `errNonBinaryFrame` handling).
 *
 * A single connect attempt yields exactly ONE outcome: `open()` resolves on `onopen`, or rejects on a
 * pre-open `error`/`close` — never both, and a pre-open failure does NOT also fire `onClose` (which is
 * reserved for a drop *after* the connection was live). Post-close `send()` throws, matching the
 * {@link Transport.send} contract and the in-memory transport.
 *
 * An SDK-initiated `close()` is likewise silent: the socket's own `close` event is suppressed, so
 * `onClose` means "the peer or the network dropped us" and nothing else — the same semantics
 * {@link memoryTransportPair} has always had. Without that suppression `room.close()` bounced back
 * through `onTransportClose`, delivering an `onStatus(false)` to an app that had just torn the room
 * down, and every behaviour test (which runs on the memory pair) validated different semantics from
 * the transport that actually ships.
 *
 * `url` may be a function, called on every dial. That is where a short-lived credential belongs: a
 * browser cannot see that a handshake failed with 401, only that it failed, so the way back from an
 * expired token is to ask for a fresh URL each time rather than to react to the failure.
 * If the function rejects, that counts as a failed dial and is retried with backoff, silently. Reject
 * with a {@link SignInRefusedError} to stop for good instead.
 */
export function webSocketTransport(
  url: string | (() => string | Promise<string>),
  opts: WebSocketTransportOptions = {},
): Transport {
  let ws: WebSocket | undefined;
  let opened = false;
  let closed = false;
  let closedByUs = false;
  let opening = false;

  const dial = (target: string, h: TransportHandlers, headers?: SocketHeaders): Promise<void> =>
    new Promise<void>((resolve, reject) => {
      const sock = opts.WebSocketCtor
        ? newSocket(opts.WebSocketCtor, target, headers)
        : (h.openSocket ?? defaultPlatform.openSocket)(target, headers);
      sock.binaryType = 'arraybuffer';
      ws = sock;
      sock.onopen = () => {
        // React Native on Android ignores a close() before this, and would keep the connection.
        if (closedByUs) {
          sock.close();
          return reject(new Error('transport: closed before open'));
        }
        opened = true;
        resolve();
      };
      sock.onmessage = (ev: MessageEvent) => {
        if (ev.data instanceof ArrayBuffer) h.onMessage(new Uint8Array(ev.data));
      };
      sock.onclose = (ev?: Partial<CloseEvent>) => {
        closed = true;
        // Before open → settle open() as a failure, even if it was our own close() that got here
        // first; after a live connection → a drop, reported only when we did not initiate it.
        if (!opened) reject(new Error('websocket closed before open'));
        else if (!closedByUs)
          h.onClose(undefined, ev?.code ? { code: ev.code, reason: ev.reason ?? '' } : undefined);
      };
      // Pre-open error rejects open() once; post-open, onclose is the drop path (this reject is a no-op).
      sock.onerror = () => {
        if (!opened) reject(new Error('websocket error'));
      };
    });

  return {
    open: async (h) => {
      // Single-use, like the WebSocket it wraps: a transport that was closed (or already opened)
      // must not quietly construct a second socket that nothing will ever close.
      if (closed) throw new Error('transport: closed before open');
      if (opening) throw new Error('transport: already opened');
      opening = true;
      if (typeof url === 'string' && typeof opts.headers !== 'function')
        return dial(url, h, opts.headers);
      const target = typeof url === 'string' ? url : await url();
      const headers = typeof opts.headers === 'function' ? await opts.headers() : opts.headers;
      if (closed) throw new Error('transport: closed before open'); // closed while fetching those
      return dial(target, h, headers);
    },
    send: (data) => {
      if (closed || !ws) throw new Error('transport: send before open or after close');
      ws.send(data);
    },
    close: () => {
      closed = true;
      closedByUs = true;
      ws?.close();
    },
  };
}

// ===== Test transport: in-memory duplex pair with a pull-based server end =====

/** The scripted-server control end of a {@link memoryTransportPair}. */
export interface ServerEnd {
  /**
   * Await the next frame the client sent. Resolves `null` once the client end closed, or if
   * `signal` aborts first.
   *
   * Pass a `signal` for "assert nothing was sent" checks rather than racing this promise against a
   * timer: an abandoned `recv()` used to leave an un-cancellable waiter parked in the queue, which
   * then consumed the NEXT frame and handed it to a promise nobody was holding — silently losing a
   * frame a real socket would have delivered. An aborted `recv()` withdraws its waiter instead.
   */
  recv(opts?: { signal?: AbortSignal }): Promise<Uint8Array | null>;
  /** Push a frame to the client (delivered on a later microtask, like a real network turn). */
  send(data: Uint8Array): void;
  /** Drop the connection; the client's `onClose` fires with these. Idempotent. */
  close(reason?: Error, close?: CloseInfo): void;
}

/**
 * A minimal async FIFO of frames: the client pushes, the server end pulls. A pending `pull` resolves
 * the instant a frame arrives; after {@link close} every pending and future pull resolves `null`.
 */
class FrameQueue {
  private items: Uint8Array[] = [];
  private waiters: ((v: Uint8Array | null) => void)[] = [];
  private closed = false;

  push(data: Uint8Array): void {
    if (this.closed) return;
    const w = this.waiters.shift();
    if (w) w(data);
    else this.items.push(data);
  }

  pull(signal?: AbortSignal): Promise<Uint8Array | null> {
    const item = this.items.shift();
    if (item !== undefined) return Promise.resolve(item);
    if (this.closed) return Promise.resolve(null);
    if (signal?.aborted) return Promise.resolve(null);
    return new Promise((resolve) => {
      const waiter = (v: Uint8Array | null): void => {
        signal?.removeEventListener('abort', onAbort);
        resolve(v);
      };
      // Withdraw the waiter on abort, so the next frame is BUFFERED for a later pull instead of
      // being handed to a promise nobody is holding.
      const onAbort = (): void => {
        const i = this.waiters.indexOf(waiter);
        if (i !== -1) this.waiters.splice(i, 1);
        resolve(null);
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      this.waiters.push(waiter);
    });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const w of this.waiters.splice(0)) w(null);
  }
}

/**
 * An in-memory {@link Transport} paired with a {@link ServerEnd} for scripting a gateway in tests.
 * Client→server frames flow through a {@link FrameQueue} (pull with `server.recv()`); server→client
 * frames are delivered to `onMessage` on a microtask, so a `send` from within an `onMessage` handler
 * can't re-enter. This is the SDK's equivalent of the Go `framePipe` used by the gateway DST suite.
 */
export function memoryTransportPair(): { transport: Transport; server: ServerEnd } {
  const clientToServer = new FrameQueue();
  let handlers: TransportHandlers | undefined;
  let closed = false;

  const closeBoth = (reason: Error | undefined, notifyClient: boolean, close?: CloseInfo) => {
    if (closed) return;
    closed = true;
    clientToServer.close();
    // Defer onClose onto a microtask so any server→client frames sent just before close() (also
    // queued on microtasks) are delivered FIRST — a real socket flushes buffered frames before the
    // close event, and `server.send(frame); server.close()` must not silently lose `frame`.
    if (notifyClient) queueMicrotask(() => handlers?.onClose(reason, close));
  };

  const transport: Transport = {
    open: (h) => {
      handlers = h;
      return Promise.resolve();
    },
    send: (data) => {
      if (closed) throw new Error('transport: send after close');
      clientToServer.push(data);
    },
    close: () => closeBoth(undefined, false), // SDK-initiated: don't fire onClose back at the SDK
  };

  const server: ServerEnd = {
    recv: (o) => clientToServer.pull(o?.signal),
    // A frame accepted before close() is delivered even if close() runs before its microtask (see
    // closeBoth) — symmetric with client→server frames, which recv() still drains after close.
    send: (data) => {
      if (closed) return;
      queueMicrotask(() => handlers?.onMessage(data));
    },
    close: (reason, close) => closeBoth(reason ?? new Error('server closed'), true, close),
  };

  return { transport, server };
}
