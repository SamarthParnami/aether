'use client';

import type { Room } from '@aether-rt/client';
import {
  type ClassroomOverrides,
  type ClassroomState,
  effectiveSlide,
  isMuted,
  type MutePin,
  type SlidePin,
  type SlidePosition,
} from '@aether-rt/protocol';
import { useCallback } from 'react';

import { type CommitState, useCommit, useCommitScope } from './commit.js';
import { useRoomSelector } from './provider.js';

// Typed hooks for the durable classroom events. Who may write what is decided by the server: a
// refused write rejects with a NackError and shows up in `error`.

const selectClassroom = (room: Room): ClassroomState => room.getClassroom();
const selectSlide = (room: Room): SlidePosition | undefined => effectiveSlide(room.getClassroom());
const selectSlidePin = (room: Room): SlidePin | undefined => room.getClassroom().overrides?.slide;
const selectHands = (room: Room): readonly string[] => room.getClassroom().raisedHands;
const selectOverrides = (room: Room): ClassroomOverrides | undefined =>
  room.getClassroom().overrides;

/** The whole classroom state. Prefer the narrower hooks: this one re-renders on every change. */
export function useClassroom(): ClassroomState {
  return useRoomSelector(selectClassroom);
}

/** The slide to show, and a setter. While an admin has pinned one (`pin`), that is the one shown. */
export function useSlide(): [
  SlidePosition | undefined,
  (slide: SlidePosition) => Promise<void>,
  CommitState & { pin: SlidePin | undefined },
] {
  const slide = useRoomSelector(selectSlide);
  const pin = useRoomSelector(selectSlidePin);
  const [commit, state] = useCommit();
  const set = useCallback(
    ({ deckId, slideIndex }: SlidePosition) =>
      commit({ kind: { case: 'slideSet', value: { deckId, slideIndex } } }),
    [commit],
  );
  return [slide, set, { ...state, pin }];
}

/** Whether a participant is muted, and a setter. `pin` is set while an admin decides it instead. */
export function useMuted(
  participantId: string,
): [boolean, (muted: boolean) => Promise<void>, CommitState & { pin: MutePin | undefined }] {
  const muted = useRoomSelector(
    useCallback((room: Room) => isMuted(room.getClassroom(), participantId), [participantId]),
  );
  const pin = useRoomSelector(
    useCallback(
      (room: Room) => room.getClassroom().overrides?.mutes.get(participantId),
      [participantId],
    ),
  );
  const [run, state] = useCommitScope(participantId);
  const set = useCallback(
    (value: boolean) =>
      run(() => ({ kind: { case: 'muteSet', value: { participantId, muted: value } } })),
    [run, participantId],
  );
  return [muted, set, { ...state, pin }];
}

/** Whether a participant's hand is up, and a setter. */
export function useHand(
  participantId: string,
): [boolean, (raised: boolean) => Promise<void>, CommitState] {
  const raised = useRoomSelector(
    useCallback(
      (room: Room) => room.getClassroom().raisedHands.includes(participantId),
      [participantId],
    ),
  );
  const [run, state] = useCommitScope(participantId);
  const set = useCallback(
    (value: boolean) =>
      run(() => ({ kind: { case: 'handRaise', value: { participantId, raised: value } } })),
    [run, participantId],
  );
  return [raised, set, state];
}

/** Everyone with a hand up, first raised first. */
export function useRaisedHands(): readonly string[] {
  return useRoomSelector(selectHands);
}

export interface AdminOverrideControls extends CommitState {
  /** What is pinned now; undefined when nothing is. */
  overrides: ClassroomOverrides | undefined;
  pinSlide: (slide: SlidePosition, reason: string) => Promise<void>;
  /** Back to the ordinary slide, as it is by then (it kept moving under the pin). */
  releaseSlide: (reason?: string) => Promise<void>;
  pinMute: (participantId: string, muted: boolean, reason: string) => Promise<void>;
  releaseMute: (participantId: string, reason?: string) => Promise<void>;
}

/** Pin values over the ordinary state, and release them. */
export function useAdminOverride(): AdminOverrideControls {
  const overrides = useRoomSelector(selectOverrides);
  const [commit, state] = useCommit();
  const pinSlide = useCallback(
    ({ deckId, slideIndex }: SlidePosition, reason: string) =>
      commit({
        kind: {
          case: 'adminOverride',
          value: { reason, action: { case: 'slide', value: { deckId, slideIndex } } },
        },
      }),
    [commit],
  );
  const releaseSlide = useCallback(
    (reason = '') =>
      commit({
        kind: {
          case: 'adminOverride',
          value: {
            reason,
            action: { case: 'release', value: { target: { case: 'slide', value: true } } },
          },
        },
      }),
    [commit],
  );
  const pinMute = useCallback(
    (participantId: string, muted: boolean, reason: string) =>
      commit({
        kind: {
          case: 'adminOverride',
          value: { reason, action: { case: 'mute', value: { participantId, muted } } },
        },
      }),
    [commit],
  );
  const releaseMute = useCallback(
    (participantId: string, reason = '') =>
      commit({
        kind: {
          case: 'adminOverride',
          value: {
            reason,
            action: {
              case: 'release',
              value: { target: { case: 'muteParticipantId', value: participantId } },
            },
          },
        },
      }),
    [commit],
  );
  return { overrides, ...state, pinSlide, releaseSlide, pinMute, releaseMute };
}
