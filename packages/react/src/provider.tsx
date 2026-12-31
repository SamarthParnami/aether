'use client';

import {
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

export interface RoomProviderProps {
  /** Changing it leaves the old room and joins the new one; no state carries over. */
  roomId: string;
  /** Mints a transport per (re)connect. May be an inline function: a new identity does not reconnect. */
  dial: Dialer;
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

/** A Room plus who is using it. Lives outside React: effects only call `retain` and `setDial`. */
class RoomEntry {
  readonly room: Room;
  private holds = 0; // mounted effects: 0, 1, or briefly 0 between StrictMode's two mounts
  private closed = false;

  constructor(
    readonly roomId: string,
    private dial: Dialer,
    options: RoomProviderProps['options'],
  ) {
    this.room = new Room({ ...options, roomId, dial: (context) => this.dial(context) });
  }

  setDial(dial: Dialer): void {
    this.dial = dial;
  }

  /** Connect, and stay connected until the returned function is called. False if already closed. */
  retain(): (() => void) | false {
    if (this.closed) return false;
    this.holds++;
    queueMicrotask(() => {
      // A refused Join is reported through useConnection(), not as an unhandled rejection.
      if (this.holds > 0) this.room.connect().catch(() => undefined);
    });
    const unwatch = watchConnectivity(this.room);
    return () => {
      unwatch();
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
  const [entry, setEntry] = useState(() => new RoomEntry(roomId, dial, options));
  // Adjusted during render, so no child ever sees the old room's state under the new room id.
  if (entry.roomId !== roomId) setEntry(new RoomEntry(roomId, dial, options));

  useEffect(() => entry.setDial(dial), [entry, dial]);
  useEffect(() => {
    const release = entry.retain();
    if (release) return release;
    // Effects can be torn down and restored much later with state kept (<Activity>), and a closed
    // Room is terminal. No loop: a new entry is never closed.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setEntry(new RoomEntry(entry.roomId, dial, options));
    // Only a new entry may re-run this; a new dial or options object must not reconnect.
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
