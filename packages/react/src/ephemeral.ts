import type { EphemeralListener } from '@aether/client';
import { EphemeralBodySchema } from '@aether/protocol';
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { useCallback, useEffect, useRef } from 'react';

import { useRoom } from './provider.js';

/** A lossy signal, as `create(EphemeralBodySchema, …)` accepts it. */
export type EphemeralInit = MessageInitShape<typeof EphemeralBodySchema>;

/**
 * Send a lossy signal to everyone in the room now; dropped if there is no connection.
 *
 * With `minIntervalMs`, calls in between are replaced by the latest one, which is always sent in the
 * end. Use it for anything driven by the pointer: each send is delivered to every participant.
 */
export function useBroadcast(minIntervalMs = 0): (signal: EphemeralInit) => void {
  const room = useRoom();
  const throttle = useRef<{ next: EphemeralInit | undefined; timer: Timer | undefined }>({
    next: undefined,
    timer: undefined,
  });

  useEffect(() => {
    const t = throttle.current;
    return () => {
      clearTimeout(t.timer);
      t.timer = undefined;
      t.next = undefined;
    };
  }, [room, minIntervalMs]);

  return useCallback(
    (signal) => {
      const send = (s: EphemeralInit): void => room.broadcast(create(EphemeralBodySchema, s));
      if (minIntervalMs <= 0) return send(signal);
      const t = throttle.current;
      if (t.timer !== undefined) {
        t.next = signal;
        return;
      }
      const flush = (): void => {
        t.timer = undefined;
        if (!t.next) return;
        send(t.next);
        t.next = undefined;
        t.timer = setTimeout(flush, minIntervalMs);
      };
      send(signal);
      t.timer = setTimeout(flush, minIntervalMs);
    },
    [room, minIntervalMs],
  );
}

type Timer = ReturnType<typeof setTimeout>;

/** Receive lossy signals, including our own. `handler` may be an inline function. */
export function useEphemeral(handler: EphemeralListener): void {
  const room = useRoom();
  const latest = useRef(handler);
  useEffect(() => {
    latest.current = handler;
  }, [handler]);
  useEffect(() => room.subscribeEphemeral((from, body) => latest.current(from, body)), [room]);
}
