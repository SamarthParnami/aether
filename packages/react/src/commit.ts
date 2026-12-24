import type { Room } from '@aether/client';
import { type EventBody, EventBodySchema } from '@aether/protocol';
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { useCallback, useState } from 'react';

import { useRoom } from './provider.js';

/** A durable event, as `create(EventBodySchema, …)` accepts it. */
export type EventInit = MessageInitShape<typeof EventBodySchema>;

export interface CommitState {
  /** This hook has a write that is not confirmed durable yet. */
  pending: boolean;
  /** Why this hook's latest failed write failed; cleared by its next write. */
  error: Error | undefined;
}

/**
 * Durably commit events. The promise resolves once the event is in the log and rejects if the server
 * refused it. It may be ignored: failures also show up in `error`, never as an unhandled rejection.
 * A write made while offline stays pending and is sent after the reconnect.
 */
export function useCommit(): [(event: EventInit) => Promise<void>, CommitState] {
  const room = useRoom();
  // Tagged with its room: a write to a room we have since left must not mark the current one.
  const [state, setState] = useState<{ room: Room; count: number; error: Error | undefined }>({
    room,
    count: 0,
    error: undefined,
  });

  const commit = useCallback(
    (event: EventInit): Promise<void> => {
      const body: EventBody = create(EventBodySchema, event);
      const done = room.commit(body);
      setState((s) => ({ room, count: (s.room === room ? s.count : 0) + 1, error: undefined }));
      const settle = (error?: Error): void =>
        setState((s) =>
          s.room === room ? { room, count: s.count - 1, error: error ?? s.error } : s,
        );
      done.then(() => settle(), settle);
      return done;
    },
    [room],
  );

  const current = state.room === room;
  return [
    commit,
    { pending: current && state.count > 0, error: current ? state.error : undefined },
  ];
}
