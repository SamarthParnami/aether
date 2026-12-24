import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import {
  create,
  equals,
  fromBinary,
  fromJson,
  type JsonValue,
  type MessageInitShape,
  toBinary,
} from '@bufbuild/protobuf';
import { describe, expect, it } from 'vitest';

import {
  classroomFromRoomState,
  type ClassroomState,
  classroomToRoomState,
  effectiveSlide,
  emptyClassroom,
  foldClassroom,
  isMuted,
} from './classroom.js';
import {
  type EventBody,
  EventBodySchema,
  type RoomState,
  RoomStateSchema,
} from './gen/aether/v1/events_pb.js';
import { emptyState, fold } from './reducer.js';

interface GoldenSuite {
  cases: { name: string; snapshot?: JsonValue; events: JsonValue[]; expected: JsonValue }[];
}
// Resolved relative to THIS file so a package-scoped run still finds it. A missing file throws here
// and fails the run; `has cases` fails on an empty one.
const goldenPath = fileURLToPath(
  new URL('../../../testdata/golden/classroom.json', import.meta.url),
);
const suite = JSON.parse(readFileSync(goldenPath, 'utf8')) as GoldenSuite;

type Kind = NonNullable<MessageInitShape<typeof EventBodySchema>['kind']>;
const body = (kind: Kind): EventBody => create(EventBodySchema, { kind });

const slide = (slideIndex: number, deckId = 'd1') =>
  body({ case: 'slideSet', value: { deckId, slideIndex } });
const mute = (participantId: string, muted: boolean) =>
  body({ case: 'muteSet', value: { participantId, muted } });
const hand = (participantId: string, raised: boolean) =>
  body({ case: 'handRaise', value: { participantId, raised } });
const pinSlide = (slideIndex: number, reason = 'exam') =>
  body({
    case: 'adminOverride',
    value: { reason, action: { case: 'slide', value: { deckId: 'd1', slideIndex } } },
  });
const pinMute = (participantId: string, muted: boolean, reason = 'noise') =>
  body({
    case: 'adminOverride',
    value: { reason, action: { case: 'mute', value: { participantId, muted } } },
  });
const releaseSlide = (value = true) =>
  body({
    case: 'adminOverride',
    value: { action: { case: 'release', value: { target: { case: 'slide', value } } } },
  });
const releaseMute = (value: string) =>
  body({
    case: 'adminOverride',
    value: { action: { case: 'release', value: { target: { case: 'muteParticipantId', value } } } },
  });

const foldAll = (state: ClassroomState, ...bodies: EventBody[]) =>
  bodies.reduce(foldClassroom, state);

/** Every part of the state is set. */
const full = () =>
  foldAll(
    emptyClassroom(),
    slide(1),
    mute('p1', true),
    hand('p1', true),
    hand('p2', true),
    pinSlide(9),
    pinMute('p2', true),
  );

/** Fold through both TS reducers and rebuild the whole wire RoomState. */
function materialize(snapshot: RoomState, events: EventBody[]): RoomState {
  const entries = emptyState();
  for (const [k, v] of Object.entries(snapshot.entries)) entries.set(k, v);
  let classroom = classroomFromRoomState(snapshot);
  for (const e of events) {
    fold(entries, e);
    classroom = foldClassroom(classroom, e);
  }
  const out = classroomToRoomState(classroom);
  out.entries = Object.fromEntries(entries);
  return out;
}

describe('classroom golden vectors (TS ↔ Go parity)', () => {
  it('has cases', () => {
    expect(suite.cases.length).toBeGreaterThan(0);
  });

  for (const tc of suite.cases) {
    it(tc.name, () => {
      const snapshot = fromJson(RoomStateSchema, tc.snapshot ?? {});
      const events = tc.events.map((e) => fromJson(EventBodySchema, e));
      const want = fromJson(RoomStateSchema, tc.expected);

      const got = materialize(snapshot, events);
      // toEqual first for a readable diff; equals is the protobuf definition of the same thing.
      expect(got).toEqual(want);
      expect(equals(RoomStateSchema, got, want)).toBe(true);

      // A snapshot taken at any point must not change the outcome.
      for (let k = 0; k <= events.length; k++) {
        const wire = toBinary(RoomStateSchema, materialize(snapshot, events.slice(0, k)));
        const resumed = materialize(fromBinary(RoomStateSchema, wire), events.slice(k));
        expect(resumed, `snapshot after ${k} events`).toEqual(want);
      }
    });
  }
});

describe('foldClassroom: reference stability', () => {
  const noKind = create(EventBodySchema);
  // Field 99, length-delimited: a kind from a newer build.
  const unknownKind = fromBinary(EventBodySchema, Uint8Array.of(0x9a, 0x06, 0x02, 0x08, 0x01));

  const noOps: [string, EventBody][] = [
    ['unset kind', noKind],
    ['unknown kind', unknownKind],
    ['kv_set', body({ case: 'kvSet', value: { key: 'k', value: Uint8Array.of(1) } })],
    ['unset override action', body({ case: 'adminOverride', value: { reason: 'x' } })],
    [
      'unset release target',
      body({ case: 'adminOverride', value: { action: { case: 'release', value: {} } } }),
    ],
    ['the slide it is already on', slide(1)],
    ['the mute it already has', mute('p1', true)],
    ['raising a raised hand', hand('p1', true)],
    ['lowering a hand that is not up', hand('p3', false)],
    ['the same slide pin', pinSlide(9)],
    ['the same mute pin', pinMute('p2', true)],
    ['release.slide = false', releaseSlide(false)],
    ['release of a mute that is not pinned', releaseMute('p1')],
    ['empty id: mute_set', mute('', true)],
    ['empty id: hand_raise', hand('', true)],
    ['empty id: override mute', pinMute('', true)],
    ['empty id: release', releaseMute('')],
  ];
  it.each(noOps)('returns the same state for %s', (_name, event) => {
    const state = full();
    expect(foldClassroom(state, event)).toBe(state);
  });

  it('returns the same state for a slide release when only a mute is pinned', () => {
    const state = foldAll(emptyClassroom(), pinMute('p1', true));
    expect(foldClassroom(state, releaseSlide())).toBe(state);
  });

  it.each([
    ['slide', releaseSlide()],
    ['mute', releaseMute('p1')],
  ])('returns the same state for a %s release when nothing is pinned', (_name, event) => {
    const state = foldAll(emptyClassroom(), slide(1));
    expect(foldClassroom(state, event)).toBe(state);
  });

  it.each([
    ['slide', slide(2)],
    ['mutes', mute('p1', false)],
    ['raisedHands', hand('p1', false)],
    ['raisedHands', hand('p3', true)],
    ['overrides', pinSlide(9, 'another reason')],
    ['overrides', pinMute('p2', true, 'another reason')],
    ['overrides', releaseSlide()],
  ] as const)('replaces only %s when it changes', (changed, event) => {
    const before = full();
    const after = foldClassroom(before, event);
    for (const key of ['slide', 'mutes', 'raisedHands', 'overrides'] as const) {
      if (key === changed) expect(after[key]).not.toBe(before[key]);
      else expect(after[key]).toBe(before[key]);
    }
  });

  it('keeps the half of the overlay that did not change', () => {
    const before = full();
    expect(foldClassroom(before, pinMute('p3', true)).overrides?.slide).toBe(
      before.overrides?.slide,
    );
    expect(foldClassroom(before, releaseMute('p2')).overrides?.slide).toBe(before.overrides?.slide);
    expect(foldClassroom(before, pinSlide(3)).overrides?.mutes).toBe(before.overrides?.mutes);
    expect(foldClassroom(before, releaseSlide()).overrides?.mutes).toBe(before.overrides?.mutes);
  });

  it('never mutates the previous state', () => {
    const state = full();
    for (const event of [
      slide(5),
      mute('p1', false),
      mute('p9', true),
      hand('p1', false),
      hand('p9', true),
      pinSlide(5),
      pinMute('p9', true),
      releaseSlide(),
      releaseMute('p2'),
    ]) {
      foldClassroom(state, event);
      expect(state).toEqual(full());
    }
  });
});

describe('classroom state and the wire RoomState', () => {
  it('does not alias the event', () => {
    const base = slide(1);
    const pin = pinSlide(2);
    const state = foldAll(emptyClassroom(), base, pin);
    if (base.kind.case === 'slideSet') base.kind.value.slideIndex = 99;
    if (pin.kind.case === 'adminOverride' && pin.kind.value.action.case === 'slide')
      pin.kind.value.action.value.slideIndex = 99;
    expect(state.slide?.slideIndex).toBe(1);
    expect(state.overrides?.slide?.slideIndex).toBe(2);
  });

  const scribble = (room: RoomState) => {
    room.slide!.slideIndex = 99;
    room.mutes['p1'] = false;
    room.raisedHands.push('X');
    room.overrides!.slide!.slide!.slideIndex = 99;
    room.overrides!.mutes['p2']!.muted = false;
  };

  it('does not alias the snapshot it was read from', () => {
    const room = classroomToRoomState(full());
    const state = classroomFromRoomState(room);
    scribble(room);
    expect(state).toEqual(full());
  });

  it('does not alias the RoomState it writes', () => {
    const state = full();
    scribble(classroomToRoomState(state));
    expect(state).toEqual(full());
  });

  it('writes no overrides for a hand-built empty overlay', () => {
    const room = classroomToRoomState({
      ...emptyClassroom(),
      overrides: { slide: undefined, mutes: new Map() },
    });
    expect(room.overrides).toBeUndefined();
  });
});

describe('reading through the overlay', () => {
  it('effectiveSlide: the pin wins, and a release shows the latest base', () => {
    let s = emptyClassroom();
    expect(effectiveSlide(s)).toBeUndefined();
    s = foldAll(s, slide(1));
    expect(effectiveSlide(s)).toEqual({ deckId: 'd1', slideIndex: 1 });
    s = foldAll(s, pinSlide(9), slide(4));
    expect(effectiveSlide(s)).toMatchObject({ deckId: 'd1', slideIndex: 9 });
    s = foldAll(s, releaseSlide());
    expect(effectiveSlide(s)).toEqual({ deckId: 'd1', slideIndex: 4 });
  });

  it('isMuted: the pin wins in both directions, and only for its participant', () => {
    let s = foldAll(emptyClassroom(), mute('p1', true), mute('p2', true));
    expect(isMuted(s, 'nobody')).toBe(false);
    s = foldAll(s, pinMute('p1', false), pinMute('p3', true));
    expect([isMuted(s, 'p1'), isMuted(s, 'p2'), isMuted(s, 'p3')]).toEqual([false, true, true]);
    s = foldAll(s, releaseMute('p1'), releaseMute('p3'));
    expect([isMuted(s, 'p1'), isMuted(s, 'p2'), isMuted(s, 'p3')]).toEqual([true, true, false]);
  });
});
