'use client';

import type { Room } from '@aether/client';
import { type EphemeralBody, EphemeralBodySchema, Role } from '@aether/protocol';
import { create } from '@bufbuild/protobuf';
import {
  createContext,
  type ReactNode,
  useContext,
  useEffect,
  useState,
  useSyncExternalStore,
} from 'react';

import { useRoom } from './provider.js';

export interface Participant {
  participantId: string;
  displayName: string;
  /** For display only: it is what their client claims, never proof of permission. */
  role: Role;
}

// Every announcement is delivered to everyone, so the cost of a class grows with the square of its
// size: 30 people announcing every 30s is 30 small deliveries a second for the room, and one a
// second for each client. Slower beats cost less but show a crash later; a clean exit is instant.
const DEFAULT_SECONDS = 30;
/** Browsers slow a hidden tab's timers to one a minute: with less than this it would seem to leave. */
const MIN_SECONDS = 20;
const MAX_SECONDS = 120; // the server refuses more
/** How long someone who announces every `seconds` may be silent. The server uses the same rule. */
const patienceMs = (seconds: number): number => (3 * (seconds || DEFAULT_SECONDS) + 10) * 1000;
const SWEEP_MS = 5000;
/** Newcomers are answered within this window, once for all of them, so a mass join stays linear. */
const ANSWER_MS = 3000;

/**
 * Who is in the room, from lossy announcements: we send ours, collect the others', and drop anyone
 * who falls silent. Kept per connection (`originClientId`), so closing one of a person's two tabs
 * does not make them disappear.
 */
export class PresenceTracker {
  private readonly peers = new Map<string, Participant & { seenAt: number; patience: number }>();
  private readonly listeners = new Set<() => void>();
  private snapshot: readonly Participant[];
  private beatTimer: ReturnType<typeof setTimeout> | undefined;
  private beatAt = 0;
  private sweepTimer: ReturnType<typeof setInterval> | undefined;
  private answerTimer: ReturnType<typeof setTimeout> | undefined;
  private stops: (() => void)[] = [];
  private joined = false;
  private readonly initial: readonly Participant[];

  constructor(
    private readonly room: Room,
    private me: Participant,
    private seconds?: number,
  ) {
    this.snapshot = this.initial = [me];
  }

  start(): void {
    const { room } = this;
    this.stops = [
      room.subscribeEphemeral((from, body) => this.receive(from, body)),
      room.subscribeConnection(() => this.onConnection()),
    ];
    const leave = (): void => this.announce(true);
    const back = (): void => this.announce();
    window.addEventListener('pagehide', leave);
    window.addEventListener('pageshow', back);
    this.stops.push(() => {
      window.removeEventListener('pagehide', leave);
      window.removeEventListener('pageshow', back);
    });
    this.onConnection();
  }

  stop(): void {
    this.announce(true);
    clearTimeout(this.beatTimer);
    clearInterval(this.sweepTimer);
    clearTimeout(this.answerTimer);
    this.answerTimer = undefined;
    for (const stop of this.stops) stop();
    this.stops = [];
    this.joined = false;
    this.peers.clear();
    this.publish();
  }

  update(me: Participant, seconds?: number): void {
    if (sameParticipant(me, this.me) && seconds === this.seconds) return;
    this.me = me;
    this.seconds = seconds;
    if (this.joined) this.beat();
    this.publish();
  }

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  /** Everyone here, ourselves included, ordered by id; the same reference until that changes. */
  getSnapshot = (): readonly Participant[] => this.snapshot;
  /** What a server renders: only ourselves. */
  getServerSnapshot = (): readonly Participant[] => this.initial;

  private onConnection(): void {
    // `frozen` still carries lossy signals, and a quiet room can stay frozen for long.
    const joined = ['live', 'frozen'].includes(this.room.status());
    if (joined === this.joined) return;
    this.joined = joined;
    clearTimeout(this.beatTimer);
    clearInterval(this.sweepTimer);
    if (!joined) return;
    this.sweepTimer = setInterval(() => this.sweep(), SWEEP_MS);
    this.forgive();
    this.beat();
  }

  /** We heard nothing while away or asleep, which says nothing about the others: start afresh. */
  private forgive(): void {
    for (const peer of this.peers.values()) peer.seenAt = Date.now();
  }

  /** The app's own choice, else the server's, else 30. */
  private interval(): number {
    return this.seconds ?? (this.room.presenceIntervalSeconds() || DEFAULT_SECONDS);
  }

  /** Our own beat is so late that this page cannot have been running. */
  private overslept(): boolean {
    return Date.now() - this.beatAt > patienceMs(this.interval()) - this.interval() * 1000;
  }

  /** Drop the silent. */
  private sweep(): void {
    if (this.overslept()) return; // the beat that is due comes first, and forgives
    for (const [id, peer] of this.peers)
      if (Date.now() - peer.seenAt > peer.patience) this.peers.delete(id);
    this.publish();
  }

  /** Announce ourselves, and do it again in a while. */
  private beat(): void {
    if (this.overslept()) this.forgive();
    this.beatAt = Date.now();
    clearTimeout(this.beatTimer);
    // Uneven, or everyone who answered the same newcomer would keep announcing at the same moment.
    const wait = this.interval() * 1000 * (0.8 + Math.random() * 0.4);
    this.beatTimer = setTimeout(() => this.beat(), wait);
    this.announce();
  }

  private receive(from: string, body: EphemeralBody): void {
    if (body.kind.case !== 'presence' || from === this.room.clientId()) return;
    const { participantId, displayName, role, leaving, intervalSeconds } = body.kind.value;
    if (participantId === '') return;
    if (leaving) {
      this.peers.delete(from);
    } else {
      if (!this.peers.has(from)) this.answer();
      const patience = patienceMs(intervalSeconds);
      this.peers.set(from, { participantId, displayName, role, seenAt: Date.now(), patience });
    }
    this.publish();
  }

  private answer(): void {
    this.answerTimer ??= setTimeout(() => {
      this.answerTimer = undefined;
      if (this.joined) this.beat(); // in place of the next one, so an answer costs little extra
    }, Math.random() * ANSWER_MS);
  }

  private announce(leaving = false): void {
    const { participantId, displayName, role } = this.me;
    const value = { participantId, displayName, role, leaving, intervalSeconds: this.interval() };
    this.room.broadcast(create(EphemeralBodySchema, { kind: { case: 'presence', value } }));
  }

  private publish(): void {
    const byId = new Map<string, Participant>();
    for (const { participantId, displayName, role } of this.peers.values())
      byId.set(participantId, { participantId, displayName, role });
    byId.set(this.me.participantId, this.me); // our own word on ourselves wins
    const next = [...byId.values()].sort((a, b) => (a.participantId < b.participantId ? -1 : 1));
    if (
      next.length === this.snapshot.length &&
      next.every((p, i) => sameParticipant(p, this.snapshot[i]))
    )
      return;
    this.snapshot = next;
    for (const fn of this.listeners) fn();
  }
}

function sameParticipant(a: Participant, b: Participant | undefined): boolean {
  return (
    a.participantId === b?.participantId && a.displayName === b.displayName && a.role === b.role
  );
}

const PresenceContext = createContext<PresenceTracker | undefined>(undefined);

/** Announces `me` while mounted, and collects everyone else. One per RoomProvider, inside it. */
export function PresenceProvider({
  me,
  intervalSeconds,
  children,
}: {
  me: Participant;
  /**
   * Seconds between our announcements, 20 to 120. Left out: what the server says, or 30. Twice as
   * long costs half, and someone who vanishes without a goodbye is listed 90 s longer (README).
   */
  intervalSeconds?: number;
  children?: ReactNode;
}): ReactNode {
  if (
    intervalSeconds !== undefined &&
    !(
      Number.isInteger(intervalSeconds) &&
      intervalSeconds >= MIN_SECONDS &&
      intervalSeconds <= MAX_SECONDS
    )
  )
    throw new RangeError(`intervalSeconds must be ${MIN_SECONDS} to ${MAX_SECONDS}`);
  const room = useRoom();
  const track = () => ({ room, tracker: new PresenceTracker(room, me, intervalSeconds) });
  const [entry, setEntry] = useState(track);
  if (entry.room !== room) setEntry(track());
  const { tracker } = entry;

  useEffect(() => tracker.update(me, intervalSeconds), [tracker, me, intervalSeconds]);
  useEffect(() => {
    tracker.start();
    return () => tracker.stop();
  }, [tracker]);

  return <PresenceContext.Provider value={tracker}>{children}</PresenceContext.Provider>;
}

/** Everyone in the room, ourselves included, one entry per person however many tabs they have. */
export function useParticipants(): readonly Participant[] {
  const tracker = useContext(PresenceContext);
  if (!tracker) throw new Error('useParticipants must be used inside <PresenceProvider>');
  return useSyncExternalStore(tracker.subscribe, tracker.getSnapshot, tracker.getServerSnapshot);
}
