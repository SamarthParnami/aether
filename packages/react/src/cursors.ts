'use client';

import { useCallback, useEffect, useMemo, useState } from 'react';

import { type EphemeralInit, useBroadcast, useEphemeral } from './ephemeral.js';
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
const EXPIRE_MS = 20_000;
/** A pointer held still is reported this often, so that it does not count as gone. */
const REPEAT_MS = 8000;
/** 10 a second. Each one is delivered to the whole room; CSS can smooth the steps in between. */
const DEFAULT_INTERVAL_MS = 100;

/**
 * Report our pointer: `move(x, y, slideIndex)` on pointer moves, `hide()` when it leaves the slide.
 * Lossy and throttled; the last position of a burst is always sent, and repeated while it stays.
 */
export function useCursorSender(
  participantId: string,
  minIntervalMs = DEFAULT_INTERVAL_MS,
): { move: (x: number, y: number, slideIndex: number) => void; hide: () => void } {
  const broadcast = useBroadcast(minIntervalMs);
  const sender = useMemo(
    () => new PointerSender(broadcast, participantId),
    [broadcast, participantId],
  );
  useEffect(() => sender.start(), [sender]);
  return sender;
}

/** One per room and participant, so a call that comes late cannot bring a pointer back. */
class PointerSender {
  private running = false;
  private repeat: ReturnType<typeof setInterval> | undefined;

  constructor(
    private readonly broadcast: (signal: EphemeralInit) => void,
    private readonly participantId: string,
  ) {}

  start(): () => void {
    this.running = true;
    const onVisibility = (): void => {
      if (document.visibilityState === 'hidden') this.hide();
    };
    document.addEventListener('visibilitychange', onVisibility);
    return () => {
      document.removeEventListener('visibilitychange', onVisibility);
      this.hide();
      this.running = false;
    };
  }

  readonly move = (x: number, y: number, slideIndex: number): void => {
    if (!this.running || document.visibilityState === 'hidden') return;
    const { participantId } = this;
    const report = (): void =>
      this.broadcast({ kind: { case: 'cursor', value: { participantId, x, y, slideIndex } } });
    clearInterval(this.repeat);
    this.repeat = setInterval(report, REPEAT_MS);
    report();
  };

  readonly hide = (): void => {
    if (this.repeat === undefined) return; // nothing is showing
    clearInterval(this.repeat);
    this.repeat = undefined;
    const { participantId } = this;
    this.broadcast({ kind: { case: 'cursor', value: { participantId, hidden: true } } });
  };
}

const NONE: ReadonlyMap<string, CursorPosition> = new Map();

/**
 * The pointers of everyone else (and of our own other tabs), by participant; with two tabs, the one
 * moved last. Re-renders on every move, so use it in a small component
 * that draws only the pointers.
 */
export function useCursors(): ReadonlyMap<string, CursorPosition> {
  const room = useRoom();
  const [state, setState] = useState({ room, cursors: NONE }); // by connection
  const [seenAt] = useState(() => new Map<string, number>());

  const update = useCallback(
    (change: (cursors: Map<string, CursorPosition>) => boolean) =>
      setState((s) => {
        const cursors = new Map(s.room === room ? s.cursors : NONE);
        return change(cursors) ? { room, cursors } : s;
      }),
    [room],
  );

  useEphemeral((from, body) => {
    if (body.kind.case !== 'cursor' || from === room.clientId()) return;
    const { participantId, x, y, slideIndex, hidden } = body.kind.value;
    if (participantId === '') return;
    seenAt.set(from, Date.now());
    update((c) => {
      const old = c.get(from);
      const same = old?.x === x && old.y === y && old.slideIndex === slideIndex;
      if (!hidden && same && old.participantId === participantId) return false;
      c.delete(from); // the one moved last goes last
      if (!hidden) c.set(from, { participantId, x, y, slideIndex });
      return true;
    });
  });

  const any = state.room === room && state.cursors.size > 0;
  useEffect(() => {
    if (!any) return;
    const timer = setInterval(() => {
      const gone = [...seenAt].filter(([, at]) => Date.now() - at > EXPIRE_MS).map(([id]) => id);
      if (gone.length === 0) return;
      for (const id of gone) seenAt.delete(id);
      update((c) => gone.filter((id) => c.delete(id)).length > 0);
    }, EXPIRE_MS / 4);
    return () => clearInterval(timer);
  }, [any, seenAt, update]);

  return useMemo(() => {
    if (state.room !== room) return NONE;
    return new Map([...state.cursors.values()].map((c) => [c.participantId, c]));
  }, [state, room]);
}
