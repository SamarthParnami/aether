'use client';

import type { Room } from '@aether-rt/client';
import { useCallback, useMemo, useRef } from 'react';

import { type Codec, jsonCodec } from './codecs.js';
import { type CommitState, useCommitScope } from './commit.js';
import { useRoom, useRoomSelector } from './provider.js';

/** A new value, or a function of the latest one (including this hook's own unconfirmed write). */
export type Update<T> = T | ((previous: T | undefined) => T);

/**
 * Shared, durable room state under `key`: `useState`, except that everyone in the room has it.
 *
 * `value` is what the room has confirmed, so it is the same on every screen; `undefined` means never
 * set, or not readable with this codec (see `error`). Setting commits durably, and `value` changes once the write comes back, with `pending` true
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

  const decoded = useMemo(() => read(bytes, codec), [bytes, codec]);
  const [run, commitState] = useCommitScope(key);
  const unconfirmed = useRef<{ room: Room; key: string; value: T } | undefined>(undefined);
  const set = useCallback(
    (update: Update<T>): Promise<void> => {
      let write: { room: Room; key: string; value: T } | undefined;
      const done = run(() => {
        let value = update as T;
        if (typeof update === 'function') {
          const mine = unconfirmed.current;
          const latest =
            mine?.room === room && mine.key === key
              ? mine.value
              : read(room.getState().get(key), codec).value;
          value = (update as (previous: T | undefined) => T)(latest);
        }
        const bytes = codec.encode(value);
        write = { room, key, value };
        return { kind: { case: 'kvSet', value: { key, value: bytes } } };
      });
      if (!write) return done; // the updater or the codec threw
      unconfirmed.current = write;
      const clear = (): void => {
        if (unconfirmed.current === write) unconfirmed.current = undefined;
      };
      done.then(clear, clear);
      return done;
    },
    [run, room, key, codec],
  );

  return [
    decoded.value,
    set,
    { pending: commitState.pending, error: commitState.error ?? decoded.error },
  ];
}

/** Bytes another client wrote must not be able to crash this one: unreadable ones are an error. */
function read<T>(bytes: Uint8Array | undefined, codec: Codec<T>): { value?: T; error?: Error } {
  if (!bytes) return {};
  try {
    return { value: codec.decode(bytes) };
  } catch (cause) {
    return { error: new Error('the stored value could not be decoded', { cause }) };
  }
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
