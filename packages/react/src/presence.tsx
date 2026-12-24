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
const BEAT_MS = 30_000;
/** Browsers slow a background tab's timers to one a minute, so a quiet minute is not an absence. */
const EXPIRE_MS = 100_000;
/** Newcomers are answered within this window, once for all of them, so a mass join stays linear. */
const ANSWER_MS = 3000;

/**
 * Who is in the room, from lossy announcements: we send ours, collect the others', and drop anyone
 * who falls silent. Kept per connection (`originClientId`), so closing one of a person's two tabs
 * does not make them disappear.
 */
export class PresenceTracker {
  private readonly peers = new Map<string, Participant & { seenAt: number }>();
  private readonly listeners = new Set<() => void>();
  private snapshot: readonly Participant[];
  private beatTimer: ReturnType<typeof setTimeout> | undefined;
  private beatAt = 0;
  private answerTimer: ReturnType<typeof setTimeout> | undefined;
  private stops: (() => void)[] = [];
  private joined = false;
  private readonly initial: readonly Participant[];

  constructor(
    private readonly room: Room,
    private me: Participant,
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
    clearTimeout(this.answerTimer);
    this.answerTimer = undefined;
    for (const stop of this.stops) stop();
    this.stops = [];
    this.joined = false;
    this.peers.clear();
    this.publish();
  }

  setMe(me: Participant): void {
    if (sameParticipant(me, this.me)) return;
    this.me = me;
    if (this.joined) this.announce();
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
    if (!joined) return;
    this.forgive();
    this.beat();
  }

  /** We heard nothing while away or asleep, which says nothing about the others: start afresh. */
  private forgive(): void {
    for (const peer of this.peers.values()) peer.seenAt = Date.now();
  }

  /** Announce ourselves, drop the silent, and do it again in a while. */
  private beat(): void {
    if (Date.now() - this.beatAt > EXPIRE_MS - BEAT_MS) this.forgive();
    this.beatAt = Date.now();
    clearTimeout(this.beatTimer);
    // Uneven, or everyone who answered the same newcomer would keep announcing at the same moment.
    this.beatTimer = setTimeout(() => this.beat(), BEAT_MS * (0.8 + Math.random() * 0.4));
    this.announce();
    for (const [id, peer] of this.peers)
      if (Date.now() - peer.seenAt > EXPIRE_MS) this.peers.delete(id);
    this.publish();
  }

  private receive(from: string, body: EphemeralBody): void {
    if (body.kind.case !== 'presence' || from === this.room.clientId()) return;
    const { participantId, displayName, role, leaving } = body.kind.value;
    if (participantId === '') return;
    if (leaving) {
      this.peers.delete(from);
    } else {
      if (!this.peers.has(from)) this.answer();
      this.peers.set(from, { participantId, displayName, role, seenAt: Date.now() });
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
    this.room.broadcast(
      create(EphemeralBodySchema, {
        kind: { case: 'presence', value: { participantId, displayName, role, leaving } },
      }),
    );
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
  children,
}: {
  me: Participant;
  children?: ReactNode;
}): ReactNode {
  const room = useRoom();
  const [entry, setEntry] = useState(() => ({ room, tracker: new PresenceTracker(room, me) }));
  if (entry.room !== room) setEntry({ room, tracker: new PresenceTracker(room, me) });
  const { tracker } = entry;

  useEffect(() => tracker.setMe(me), [tracker, me]);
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
