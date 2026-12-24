import type { Room } from '@aether/client';
import { useCallback, useMemo, useRef } from 'react';

import { type Codec, jsonCodec } from './codecs.js';
import { type CommitState, useCommit } from './commit.js';
import { useRoom, useRoomSelector } from './provider.js';

/** A new value, or a function of the latest one (including this hook's own unconfirmed write). */
export type Update<T> = T | ((previous: T | undefined) => T);

/**
 * Shared, durable room state under `key`: `useState`, except that everyone in the room has it.
 *
 * `value` is what the room has confirmed, so it is the same on every screen; `undefined` means never
 * set. Setting commits durably, and `value` changes once the write comes back, with `pending` true
 * until then. Concurrent writers: last one in the room's log wins.
 */
export function useRoomState<T>(
  key: string,
  codec: Codec<T> = jsonCodec as Codec<T>,
): [T | undefined, (update: Update<T>) => Promise<void>, CommitState] {
  const room = useRoom();
  // eslint-disable-next-line react-hooks/exhaustive-deps -- a new room starts a new cache
  const select = useMemo(() => stableEntry(key), [key, room]);
  const bytes = useRoomSelector(select);

  const decoded = useMemo((): { value?: T; error?: Error } => {
    if (!bytes) return {};
    try {
      return { value: codec.decode(bytes) };
    } catch (cause) {
      // Written by another client, so it must not be able to crash this one's render.
      return { error: new Error(`room state "${key}" could not be decoded`, { cause }) };
    }
  }, [bytes, codec, key]);

  const [commit, commitState] = useCommit();
  const unconfirmed = useRef<{ room: Room; key: string; value: T } | undefined>(undefined);
  const set = useCallback(
    (update: Update<T>): Promise<void> => {
      let next: T;
      if (typeof update === 'function') {
        const mine = unconfirmed.current;
        const stored = room.getState().get(key);
        const previous =
          mine?.room === room && mine.key === key ? mine.value : stored && codec.decode(stored);
        next = (update as (previous: T | undefined) => T)(previous);
      } else {
        next = update;
      }
      const write = { room, key, value: next };
      const done = commit({ kind: { case: 'kvSet', value: { key, value: codec.encode(next) } } });
      unconfirmed.current = write;
      const clear = (): void => {
        if (unconfirmed.current === write) unconfirmed.current = undefined;
      };
      done.then(clear, clear);
      return done;
    },
    [commit, room, key, codec],
  );

  return [
    decoded.value,
    set,
    { pending: commitState.pending, error: commitState.error ?? decoded.error },
  ];
}

/**
 * Selects `key`'s bytes, keeping the old array while the content is equal. A snapshot (after a
 * reconnect) replaces every array, so without this every decoded value would change identity.
 */
function stableEntry(key: string): (room: Room) => Uint8Array | undefined {
  let last: Uint8Array | undefined;
  return (room) => {
    const next = room.getState().get(key);
    if (!last || !next || !sameBytes(last, next)) last = next;
    return last;
  };
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  return a === b || (a.length === b.length && a.every((byte, i) => byte === b[i]));
}
