'use client';

import {
  type Client,
  type ConnectionStatus,
  type Dialer,
  Room,
  type RoomOptions,
  watchConnectivity,
} from '@aether-rt/client';
import {
  createContext,
  type ReactNode,
  useCallback,
  useContext,
  useEffect,
  useState,
  useSyncExternalStore,
} from 'react';

export const RoomContext = createContext<Room | undefined>(undefined);
const ClientContext = createContext<Client | undefined>(undefined);

/** Gives every RoomProvider inside it the app's {@link Client}. */
export function AetherProvider({
  client,
  children,
}: {
  client: Client;
  children?: ReactNode;
}): ReactNode {
  return <ClientContext.Provider value={client}>{children}</ClientContext.Provider>;
}

export interface RoomProviderProps {
  /** Changing it leaves the old room and joins the new one; no state carries over. */
  roomId: string;
  /**
   * How to connect, where there is no {@link AetherProvider}: mints a transport per (re)connect. May
   * be an inline function: a new identity does not reconnect.
   */
  dial?: Dialer;
  /** Timing knobs, the platform and `onError`, read when a Room is created. */
  options?: Pick<
    RoomOptions,
    | 'commitMaxAttempts'
    | 'commitRetryMs'
    | 'keepAliveMs'
    | 'onError'
    | 'platform'
    | 'reconnectDelayMs'
    | 'responseTimeoutMs'
  >;
  children?: ReactNode;
}

/** A Room plus who is using it. Lives outside React: effects only call `retain` and `setSource`. */
class RoomEntry {
  readonly room: Room;
  private dial: Dialer;
  /** Tells whoever looks after the Room to stop: its client, or else watchConnectivity. */
  private detach: (() => void) | undefined;
  /** Then the Room itself says when that begins and ends: from connect() to close(). */
  private readonly hasClient: boolean;
  private holds = 0; // mounted effects: 0, 1, or briefly 0 between StrictMode's two mounts
  private closed = false;

  constructor(
    readonly roomId: string,
    private source: Client | Dialer,
    options: RoomProviderProps['options'],
  ) {
    this.dial = this.dialer();
    this.hasClient = typeof source !== 'function';
    const dial: Dialer = (context) => this.dial(context);
    this.room = new Room(
      typeof source === 'function'
        ? { ...options, roomId, dial }
        : {
            ...options,
            roomId,
            client: { ...source, dialer: () => dial, attach: () => this.attach() },
          },
    );
  }

  private attach(): () => void {
    const { source, room } = this;
    this.detach = typeof source === 'function' ? watchConnectivity(room) : source.attach(room);
    return () => {
      const detach = this.detach;
      this.detach = undefined;
      detach?.();
    };
  }

  private dialer(): Dialer {
    const { source, roomId } = this;
    return typeof source === 'function' ? source : source.dialer(roomId);
  }

  setSource(source: Client | Dialer): void {
    if (source === this.source) return; // a client's dialer holds this Room's token
    this.source = source;
    this.dial = this.dialer();
    if (!this.detach) return;
    this.detach();
    this.attach();
  }

  /** Connect, and stay connected until the returned function is called. False if already closed. */
  retain(): (() => void) | false {
    if (this.closed) return false;
    this.holds++;
    queueMicrotask(() => {
      // A refused Join is reported through useConnection(), not as an unhandled rejection.
      if (this.holds > 0) this.room.connect().catch(() => undefined);
    });
    const unwatch = this.hasClient ? undefined : this.attach();
    return () => {
      unwatch?.();
      this.holds--;
      queueMicrotask(() => {
        if (this.holds > 0) return;
        this.closed = true;
        this.room.close();
      });
    };
  }
}

/**
 * Owns the Room for `roomId`: connects while mounted, closes on unmount.
 *
 * The Room is created during render, so hooks have it from the first render and a commit made in a
 * mount effect is queued rather than refused; creating one has no side effects. Connecting and
 * closing wait one microtask. StrictMode (and Fast Refresh) unmounts and remounts effects within one
 * task, so by the time the microtask runs the Room is held again and one mount costs exactly one
 * socket. A component that is gone before the microtask never dials at all.
 *
 * To join the same room as a different user, give the provider a `key` that changes with the user.
 */
export function RoomProvider({ roomId, dial, options, children }: RoomProviderProps): ReactNode {
  const client = useContext(ClientContext);
  const source = dial ?? client;
  if (!source) throw new Error('<RoomProvider> needs a client from <AetherProvider>, or a dial');
  const [entry, setEntry] = useState(() => new RoomEntry(roomId, source, options));
  // Adjusted during render, so no child ever sees the old room's state under the new room id.
  if (entry.roomId !== roomId) setEntry(new RoomEntry(roomId, source, options));

  useEffect(() => entry.setSource(source), [entry, source]);
  useEffect(() => {
    const release = entry.retain();
    if (release) return release;
    // Effects can be torn down and restored much later with state kept (<Activity>), and a closed
    // Room is terminal. No loop: a new entry is never closed.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setEntry(new RoomEntry(entry.roomId, source, options));
    // Only a new entry may re-run this; a new client, dial or options object must not reconnect.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [entry]);

  return <RoomContext.Provider value={entry.room}>{children}</RoomContext.Provider>;
}

/** The Room itself, for anything the other hooks do not cover. */
export function useRoom(): Room {
  const room = useContext(RoomContext);
  if (!room) throw new Error('Aether hooks must be used inside <RoomProvider>');
  return room;
}

/** What the server rendered from: a room that never connected. Hydration must start from the same. */
let blank: Room | undefined;
const blankRoom = (): Room =>
  (blank ??= new Room({
    roomId: '',
    dial: () => {
      throw new Error('never connected');
    },
  }));

/**
 * Read a value derived from the room. `select` must return the same reference while its answer has
 * not changed, and a new one when it has. `getState()` itself is changed in place, so return
 * something read from it (`room.getState().get(key)`), never the map.
 */
export function useRoomSelector<T>(select: (room: Room) => T): T {
  const room = useRoom();
  const subscribe = useCallback(
    (fn: () => void) => {
      const stops = [room.subscribe(fn), room.subscribeConnection(fn)];
      return () => stops.forEach((stop) => stop());
    },
    [room],
  );
  return useSyncExternalStore(
    subscribe,
    () => select(room),
    () => select(blankRoom()),
  );
}

export interface Connection {
  status: ConnectionStatus;
  /** Writes made in this tab that are not confirmed durable yet; non-zero means "saving…". */
  pendingCommits: number;
  /** Why the server or the sign-in refused this room for good, if it did. */
  error: Error | undefined;
}

/** Connection status, for a banner. A room recovers by itself: show it, never ask for a reload. */
export function useConnection(): Connection {
  const room = useRoom();
  const subscribe = useCallback((fn: () => void) => room.subscribeConnection(fn), [room]);
  const status = useSyncExternalStore(
    subscribe,
    () => room.status(),
    () => blankRoom().status(),
  );
  const pendingCommits = useSyncExternalStore(
    subscribe,
    () => room.pendingCommits(),
    () => blankRoom().pendingCommits(),
  );
  const error = useSyncExternalStore(
    subscribe,
    () => room.closeError(),
    () => undefined,
  );
  return { status, pendingCommits, error };
}
