/**
 * Platform — the few things the SDK needs that browsers, Node and React Native each do their own way.
 *
 * This is the only file of the SDK that may touch `window`, `document` or `crypto` (ESLint checks it).
 * Everything is looked up when it is used, not when this file loads, so the SDK can be imported and a
 * Room created anywhere. What a platform does not have is replaced through `RoomOptions.platform`.
 */
export interface Platform {
  /**
   * An id that nobody else has. It need not be secret, but a Room whose id repeats an earlier one has
   * its writes dropped as repeats. Asked for once in a Room's life.
   */
  readonly randomId: () => string;
  /** A clock in ms that is not set back. Only the difference between two readings means anything. */
  readonly now: () => number;
  /** Open a WebSocket. Throws if there are `headers` and the platform cannot send them. */
  readonly openSocket: (url: string, headers?: SocketHeaders) => WebSocket;
  /** Whether `openSocket` can send headers. If not, a token has to travel in the address. */
  readonly sendsHeaders: () => boolean;
  /** Out of sight right now. */
  readonly inBackground: () => boolean;
  /** Call `fn` when the app goes out of sight. Like the next two, returns a function that stops it. */
  readonly onBackground: (fn: () => void) => () => void;
  /** Call `fn` when the app is back on screen or the network changed: check the connection. */
  readonly onForeground: (fn: () => void) => () => void;
  /** Call `fn` when the page is going away, to say goodbye. It can come back: see `onForeground`. */
  readonly onClosing: (fn: () => void) => () => void;
}

export type SocketHeaders = Readonly<Record<string, string>>;

type Lifecycle = Pick<Platform, 'inBackground' | 'onBackground' | 'onForeground' | 'onClosing'>;

/**
 * How many ms have passed since this call, by whichever clock moved more. `now` stops while a phone
 * sleeps, and the time of day can be set back.
 */
export function timeSince(now: () => number): () => number {
  const [ticks, day] = [now(), Date.now()];
  return () => Math.max(now() - ticks, Date.now() - day);
}

let idsMade = 0;

function randomId(): string {
  // React Native has no `crypto`, and a page served over plain http has one without `randomUUID`.
  const { crypto } = globalThis as { crypto?: Partial<Crypto> };
  if (crypto?.randomUUID) return crypto.randomUUID();
  // The count keeps two ids of this process apart, the rest those of two processes.
  const random = (): string => Math.random().toString(36).slice(2);
  return `${Date.now().toString(36)}-${(++idsMade).toString(36)}-${random()}${random()}`;
}

/** Trying again cannot help: this platform, or what the app gave us, does not make a WebSocket. */
export class NoSocketError extends Error {
  override readonly name = 'NoSocketError';
}

/** `getToken` answered something that is neither a token nor null. */
export class NoTokenError extends Error {
  override readonly name = 'NoTokenError';
}

/**
 * The code for `onError` if a dial failed because of a mistake in the app. By name: an app that mixes
 * `import` and `require` has two copies of the classes.
 */
export function mistakeCode(err: unknown): string | undefined {
  const { name } = err instanceof Error ? err : { name: '' };
  return { NoSocketError: 'no_socket', NoTokenError: 'no_token' }[name];
}

/** `new Ctor(url)`, with headers where the platform can send them. */
export function newSocket(
  Ctor: typeof WebSocket | undefined,
  url: string,
  headers?: SocketHeaders,
): WebSocket {
  if (!Ctor) throw new NoSocketError('no WebSocket on this platform: set platform.openSocket');
  if (!headers) return new Ctor(url);
  // Node takes the options second and React Native third, and each ignores the other. A browser takes
  // the second for a protocol name and throws.
  const WithHeaders = Ctor as unknown as new (url: string, node: object, rn: object) => WebSocket;
  try {
    return new WithHeaders(url, { headers }, { headers });
  } catch {
    // Without the cause, which may quote the URL or a header, and so the token in it.
    throw new NoSocketError(
      'could not open a WebSocket with headers: a browser cannot send any; ' +
        'elsewhere, check the URL and the names and values of the headers',
    );
  }
}

function listen(target: EventTarget, types: readonly string[], fn: () => void): () => void {
  const listener = (): void => fn(); // one of its own, so that the same `fn` can be passed twice
  for (const type of types) target.addEventListener(type, listener);
  return () => {
    for (const type of types) target.removeEventListener(type, listener);
  };
}

/** The life of a page, from the events of its window. */
export function pageLifecycle(win: Window): Lifecycle {
  const { document } = win;
  const onVisibility = (state: DocumentVisibilityState, fn: () => void): (() => void) =>
    listen(document, ['visibilitychange'], () => {
      if (document.visibilityState === state) fn();
    });
  return {
    inBackground: () => document.visibilityState === 'hidden',
    onBackground: (fn) => onVisibility('hidden', fn),
    onForeground: (fn) => {
      // `offline` too: it turns a silent loss into a prompt "reconnecting" on screen.
      const stops = [
        listen(win, ['online', 'offline', 'pageshow'], fn),
        onVisibility('visible', fn),
      ];
      return () => stops.forEach((stop) => stop());
    },
    onClosing: (fn) => listen(win, ['pagehide'], fn),
  };
}

/** Node, or React Native without its lifecycle plugged in: always on screen, and nothing to tell. */
const never = (): (() => void) => () => undefined;
const noLifecycle: Lifecycle = {
  inBackground: () => false,
  onBackground: never,
  onForeground: never,
  onClosing: never,
};

/** The window, if there is a page around us. */
function pageWindow(): Window | undefined {
  // Not `typeof window`: React Native has a `window` as well, but no document and no events.
  const { window: win } = globalThis as { window?: Partial<Window> };
  const isPage =
    typeof win?.addEventListener === 'function' &&
    typeof win.document?.addEventListener === 'function';
  return isPage ? (win as Window) : undefined;
}

function lifecycle(): Lifecycle {
  const win = pageWindow();
  return win ? pageLifecycle(win) : noLifecycle;
}

/** Only Node and React Native are known to. Anything else is taken for a browser, or a worker of one. */
function sendsHeaders(): boolean {
  const { navigator, process } = globalThis as {
    navigator?: { product?: string };
    process?: { versions?: { node?: string } };
  };
  if (navigator?.product === 'ReactNative') return true; // even if some library made up a document
  if (pageWindow()) return false; // a desktop app's page can have `process` as well
  return typeof process?.versions?.node === 'string';
}

/** What a Room uses unless `RoomOptions.platform` says otherwise: whatever is there. */
export const defaultPlatform: Platform = {
  randomId,
  now: () => (globalThis as { performance?: Performance }).performance?.now() ?? Date.now(),
  openSocket: (url, headers) =>
    newSocket((globalThis as { WebSocket?: typeof WebSocket }).WebSocket, url, headers),
  sendsHeaders,
  inBackground: () => lifecycle().inBackground(),
  onBackground: (fn) => lifecycle().onBackground(fn),
  onForeground: (fn) => lifecycle().onForeground(fn),
  onClosing: (fn) => lifecycle().onClosing(fn),
};

/** What `own` brings, and `base` for the rest. `own` may be an object with methods. */
export function platformWith(own: Partial<Platform> = {}, base = defaultPlatform): Platform {
  const all = Object.entries(base) as [keyof Platform, unknown][];
  return Object.fromEntries(
    all.map(([name, standard]) => [name, own[name]?.bind(own) ?? standard]),
  ) as unknown as Platform;
}
