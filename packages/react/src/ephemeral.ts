'use client';

import type { EphemeralListener, Room } from '@aether-rt/client';
import { EphemeralBodySchema } from '@aether-rt/protocol';
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { useEffect, useMemo, useRef } from 'react';

import { useRoom } from './provider.js';

/** A lossy signal, as `create(EphemeralBodySchema, …)` accepts it. */
export type EphemeralInit = MessageInitShape<typeof EphemeralBodySchema>;

/**
 * Send a lossy signal to everyone in the room now; dropped if there is no connection.
 *
 * With `minIntervalMs`, calls in between are replaced by the latest one, which is sent when the
 * interval ends (unless the component is gone by then). Use it for anything driven by the pointer: each send is delivered to every participant.
 */
export function useBroadcast(minIntervalMs = 0): (signal: EphemeralInit) => void {
  const room = useRoom();
  const throttle = useMemo(() => new Throttle(room), [room]);
  useEffect(() => throttle.start(), [throttle]);
  useEffect(() => throttle.setInterval(minIntervalMs), [throttle, minIntervalMs]);
  return throttle.send;
}

/** One per room, so nothing held back for a room can end up in the next one. */
class Throttle {
  private ms = 0;
  private running = false;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private next: EphemeralInit | undefined;

  constructor(private readonly room: Room) {}

  start(): () => void {
    this.running = true;
    return () => {
      this.running = false;
      clearTimeout(this.timer);
      this.timer = this.next = undefined;
    };
  }

  /** A shorter interval counts from the next send on; 0 releases what is held back at once. */
  setInterval(ms: number): void {
    this.ms = ms;
    if (ms > 0 || this.timer === undefined) return;
    clearTimeout(this.timer);
    this.flush();
  }

  readonly send = (signal: EphemeralInit): void => {
    this.next = signal;
    if (this.timer === undefined) this.flush();
  };

  private readonly flush = (): void => {
    this.timer = undefined;
    if (!this.next) return;
    const signal = this.next;
    this.next = undefined;
    this.room.broadcast(create(EphemeralBodySchema, signal));
    if (this.running && this.ms > 0) this.timer = setTimeout(this.flush, this.ms);
  };
}

/** Receive lossy signals, including our own. `handler` may be an inline function. */
export function useEphemeral(handler: EphemeralListener): void {
  const room = useRoom();
  const latest = useRef(handler);
  useEffect(() => {
    latest.current = handler;
  }, [handler]);
  useEffect(() => room.subscribeEphemeral((from, body) => latest.current(from, body)), [room]);
}
