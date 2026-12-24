'use client';

import { useCallback, useEffect, useState } from 'react';

import { useBroadcast, useEphemeral } from './ephemeral.js';
import { useRoom } from './provider.js';

export interface CursorPosition {
  participantId: string;
  /** 0 = left edge of the slide, 1 = right. */
  x: number;
  /** 0 = top edge of the slide, 1 = bottom. */
  y: number;
  slideIndex: number;
}

/** A pointer that stops being reported is gone: its "hidden" may have been the message that got lost. */
const EXPIRE_MS = 10_000;
/** 10 a second. Each one is delivered to the whole room; CSS can smooth the steps in between. */
const DEFAULT_INTERVAL_MS = 100;

/**
 * Report our pointer: `move(x, y, slideIndex)` on pointer moves, `hide()` when it leaves the slide.
 * Lossy and throttled; the last position of a burst is always sent.
 */
export function useCursorSender(
  participantId: string,
  minIntervalMs = DEFAULT_INTERVAL_MS,
): { move: (x: number, y: number, slideIndex: number) => void; hide: () => void } {
  const broadcast = useBroadcast(minIntervalMs);
  const move = useCallback(
    (x: number, y: number, slideIndex: number) =>
      broadcast({ kind: { case: 'cursor', value: { participantId, x, y, slideIndex } } }),
    [broadcast, participantId],
  );
  const hide = useCallback(
    () => broadcast({ kind: { case: 'cursor', value: { participantId, hidden: true } } }),
    [broadcast, participantId],
  );
  return { move, hide };
}

const NONE: ReadonlyMap<string, CursorPosition> = new Map();

/**
 * Other people's pointers, by participant. Re-renders on every move, so use it in a small component
 * that draws only the pointers.
 */
export function useCursors(): ReadonlyMap<string, CursorPosition> {
  const room = useRoom();
  const [state, setState] = useState({ room, cursors: NONE });
  const [seenAt] = useState(() => new Map<string, number>());

  const update = useCallback(
    (change: (cursors: Map<string, CursorPosition>) => void) =>
      setState((s) => {
        const cursors = new Map(s.room === room ? s.cursors : NONE);
        change(cursors);
        return { room, cursors };
      }),
    [room],
  );

  useEphemeral((from, body) => {
    if (body.kind.case !== 'cursor' || from === room.clientId()) return;
    const { participantId, x, y, slideIndex, hidden } = body.kind.value;
    if (participantId === '') return;
    seenAt.set(participantId, Date.now());
    update((c) =>
      hidden ? c.delete(participantId) : c.set(participantId, { participantId, x, y, slideIndex }),
    );
  });

  const any = state.room === room && state.cursors.size > 0;
  useEffect(() => {
    if (!any) return;
    const timer = setInterval(() => {
      const gone = [...seenAt].filter(([, at]) => Date.now() - at > EXPIRE_MS).map(([id]) => id);
      if (gone.length === 0) return;
      for (const id of gone) seenAt.delete(id);
      update((c) => gone.forEach((id) => c.delete(id)));
    }, EXPIRE_MS / 2);
    return () => clearInterval(timer);
  }, [any, seenAt, update]);

  return state.room === room ? state.cursors : NONE;
}
