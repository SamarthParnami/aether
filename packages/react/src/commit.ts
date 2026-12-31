'use client';

import { EventBodySchema } from '@aether-rt/protocol';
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

type Commit = (event: EventInit) => Promise<void>;

/**
 * Durably commit events. The promise resolves once the event is in the log, or a newer one for the same
 * thing that replaced it before it was sent. It rejects if the server refused it. It may be ignored:
 * failures also show up in `error`, never as an unhandled rejection. A write made while offline stays
 * pending and is sent after the reconnect.
 */
export function useCommit(): [Commit, CommitState] {
  const [run, state] = useCommitScope('');
  const commit = useCallback<Commit>((event) => run(() => event), [run]);
  return [commit, state];
}

/**
 * `useCommit` whose `pending` and `error` start afresh when the room or `scope` changes: neither may
 * show the outcome of a write to something this component has since moved on from. A `build` that
 * throws is a failed write like any other.
 */
export function useCommitScope(
  scope: string,
): [(build: () => EventInit) => Promise<void>, CommitState] {
  const room = useRoom();
  const fresh = () => ({ room, scope, slot: {}, count: 0, error: undefined as Error | undefined });
  const [stored, setState] = useState(fresh);
  let state = stored;
  if (state.room !== room || state.scope !== scope) setState((state = fresh()));

  const { slot } = state;
  const run = useCallback(
    (build: () => EventInit): Promise<void> => {
      const update = (by: number, error?: Error): void =>
        setState((s) => (s.slot === slot ? { ...s, count: s.count + by, error } : s));
      let done: Promise<void>;
      try {
        done = room.commit(create(EventBodySchema, build()));
      } catch (cause) {
        const error = cause instanceof Error ? cause : new Error(String(cause));
        done = Promise.reject(error);
        done.catch(() => undefined);
        update(0, error);
        return done;
      }
      update(1);
      done.then(
        () => setState((s) => (s.slot === slot ? { ...s, count: s.count - 1 } : s)),
        (error: Error) => update(-1, error),
      );
      return done;
    },
    [room, slot],
  );
  return [run, { pending: state.count > 0, error: state.error }];
}
