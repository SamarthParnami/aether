import { create } from '@bufbuild/protobuf';

import {
  type AdminOverride,
  type EventBody,
  type HandRaise,
  type MuteSet,
  type OverrideRelease,
  type RemovalSet,
  type RoomState,
  RoomStateSchema,
  type SlideSet,
} from './gen/aether/v1/events_pb.js';

/**
 * Classroom state — the client-side mirror of the typed fields the Go `roomcore` reducer folds.
 * The shared golden vectors (testdata/golden/classroom.json) keep the two in step.
 *
 * Unlike the key/value `MaterializedState`, this state is IMMUTABLE. {@link foldClassroom} returns
 * the same reference when nothing changed, and keeps every sub-object that did not change, so a
 * React hook can select a part of it and compare by reference.
 *
 * `participantId` is the application's identity for a person, not `clientId`. The fold does not
 * check permission: a server must reject an unauthorised commit before it is appended.
 */
export interface ClassroomState {
  /** The ordinary slide. Read {@link effectiveSlide} for the one to show. */
  readonly slide: SlidePosition | undefined;
  /** Ordinary mute state; an unmute is an explicit false. Read {@link isMuted} for the one to apply. */
  readonly mutes: ReadonlyMap<string, boolean>;
  /** Participants with a hand up, in the order the hands went up. */
  readonly raisedHands: readonly string[];
  /** Participants who were removed and may not come in, in the order they were removed. */
  readonly removed: readonly string[];
  /** Values an admin has pinned; undefined when nothing is pinned, never present-but-empty. */
  readonly overrides: ClassroomOverrides | undefined;
}

export interface SlidePosition {
  readonly deckId: string;
  /** Zero-based. */
  readonly slideIndex: number;
}

export interface SlidePin extends SlidePosition {
  readonly reason: string;
}

export interface MutePin {
  readonly muted: boolean;
  readonly reason: string;
}

export interface ClassroomOverrides {
  readonly slide: SlidePin | undefined;
  readonly mutes: ReadonlyMap<string, MutePin>;
}

/** A fresh classroom: no slide, nobody muted, no hands up, nobody removed, nothing pinned. */
export function emptyClassroom(): ClassroomState {
  return {
    slide: undefined,
    mutes: new Map(),
    raisedHands: [],
    removed: [],
    overrides: undefined,
  };
}

/** Fold one event body. Returns `state` itself when the event changes nothing. */
export function foldClassroom(state: ClassroomState, body: EventBody): ClassroomState {
  const { kind } = body;
  if (kind.value === undefined) return state; // unset or unknown kind, or a missing submessage
  switch (kind.case) {
    case 'slideSet':
      return foldSlide(state, kind.value);
    case 'muteSet':
      return foldMute(state, kind.value);
    case 'handRaise':
      return foldHand(state, kind.value);
    case 'adminOverride':
      return foldOverride(state, kind.value);
    case 'removalSet':
      return foldRemoval(state, kind.value);
    default:
      return state;
  }
}

/** The slide to show: the pinned one if there is a pin, otherwise the ordinary one. */
export function effectiveSlide(state: ClassroomState): SlidePosition | undefined {
  return state.overrides?.slide ?? state.slide;
}

/** Whether a participant is muted: the pin if there is one, otherwise the ordinary value. */
export function isMuted(state: ClassroomState, participantId: string): boolean {
  return (
    state.overrides?.mutes.get(participantId)?.muted ?? state.mutes.get(participantId) ?? false
  );
}

/** Read the classroom part of a wire RoomState (a snapshot). Copies; never aliases the message. */
export function classroomFromRoomState(room: RoomState): ClassroomState {
  const pin = room.overrides?.slide;
  return {
    slide: room.slide && position(room.slide),
    mutes: new Map(Object.entries(room.mutes)),
    raisedHands: [...room.raisedHands],
    removed: [...room.removed],
    overrides: canonical({
      slide: pin?.slide && { ...position(pin.slide), reason: pin.reason },
      mutes: new Map(
        Object.entries(room.overrides?.mutes ?? {}).map(([id, { muted, reason }]) => [
          id,
          { muted, reason },
        ]),
      ),
    }),
  };
}

/** The inverse of {@link classroomFromRoomState}. `entries` is left empty: it is not classroom state. */
export function classroomToRoomState(state: ClassroomState): RoomState {
  const overrides = state.overrides && canonical(state.overrides);
  const pin = overrides?.slide;
  return create(RoomStateSchema, {
    ...(state.slide && { slide: position(state.slide) }),
    mutes: Object.fromEntries(state.mutes),
    raisedHands: [...state.raisedHands],
    removed: [...state.removed],
    ...(overrides && {
      overrides: {
        ...(pin && { slide: { slide: position(pin), reason: pin.reason } }),
        mutes: Object.fromEntries(
          [...overrides.mutes].map(([id, { muted, reason }]) => [id, { muted, reason }]),
        ),
      },
    }),
  });
}

// ===== fold rules =====

function foldSlide(state: ClassroomState, next: SlideSet): ClassroomState {
  if (state.slide && samePosition(state.slide, next)) return state;
  return { ...state, slide: position(next) };
}

function foldMute(state: ClassroomState, { participantId, muted }: MuteSet): ClassroomState {
  if (participantId === '' || state.mutes.get(participantId) === muted) return state;
  return { ...state, mutes: new Map(state.mutes).set(participantId, muted) };
}

/** Raising a raised hand keeps its place; lowering keeps the order of the others. */
function foldHand(
  state: ClassroomState,
  { participantId, raised }: Pick<HandRaise, 'participantId' | 'raised'>,
): ClassroomState {
  if (participantId === '' || state.raisedHands.includes(participantId) === raised) return state;
  return {
    ...state,
    raisedHands: raised
      ? [...state.raisedHands, participantId]
      : state.raisedHands.filter((id) => id !== participantId),
  };
}

/** Keeps the removed in the order they were removed. Their hand goes down with them. */
function foldRemoval(
  state: ClassroomState,
  { participantId, removed }: RemovalSet,
): ClassroomState {
  if (participantId === '') return state;
  const now = removed ? foldHand(state, { participantId, raised: false }) : state;
  if (now.removed.includes(participantId) === removed) return now;
  return {
    ...now,
    removed: removed
      ? [...now.removed, participantId]
      : now.removed.filter((id) => id !== participantId),
  };
}

/** Pins and releases touch only the overlay; the base keeps folding underneath. */
function foldOverride(state: ClassroomState, { action, reason }: AdminOverride): ClassroomState {
  if (action.value === undefined) return state;
  const current = state.overrides ?? { slide: undefined, mutes: new Map<string, MutePin>() };
  switch (action.case) {
    case 'slide': {
      const pin = current.slide;
      if (pin && samePosition(pin, action.value) && pin.reason === reason) return state;
      return {
        ...state,
        overrides: { ...current, slide: { ...position(action.value), reason } },
      };
    }
    case 'mute': {
      const { participantId, muted } = action.value;
      if (participantId === '') return state;
      const pin = current.mutes.get(participantId);
      if (pin?.muted === muted && pin.reason === reason) return state;
      const mutes = new Map(current.mutes).set(participantId, { muted, reason });
      return { ...state, overrides: { ...current, mutes } };
    }
    case 'release':
      return foldRelease(state, action.value);
    default:
      return state;
  }
}

function foldRelease(state: ClassroomState, { target }: OverrideRelease): ClassroomState {
  const current = state.overrides;
  if (!current) return state;
  switch (target.case) {
    case 'slide':
      // A marker: false releases nothing.
      if (!target.value || !current.slide) return state;
      return { ...state, overrides: canonical({ ...current, slide: undefined }) };
    case 'muteParticipantId': {
      if (!current.mutes.has(target.value)) return state;
      const mutes = new Map(current.mutes);
      mutes.delete(target.value);
      return { ...state, overrides: canonical({ ...current, mutes }) };
    }
    default:
      return state;
  }
}

// ===== helpers =====

/** Nothing pinned is `undefined`, so "pinned then released" equals "never pinned". */
function canonical(o: ClassroomOverrides): ClassroomOverrides | undefined {
  return o.slide || o.mutes.size > 0 ? o : undefined;
}

function position({ deckId, slideIndex }: SlidePosition): SlidePosition {
  return { deckId, slideIndex };
}

function samePosition(a: SlidePosition, b: SlidePosition): boolean {
  return a.deckId === b.deckId && a.slideIndex === b.slideIndex;
}
