import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import {
  classroomToRoomState,
  ClientMessageSchema,
  emptyClassroom,
  type EventBody,
  EventBodySchema,
  type RoomState,
  RoomStateSchema,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether/protocol';
import { create, equals, fromBinary, fromJson, type JsonValue, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { Room } from './room.js';
import { memoryTransportPair, type ServerEnd } from './transport.js';

// The classroom vectors driven END TO END through Room: the snapshot arrives in Joined, each event as
// a live durable Event, and getClassroom()/getState() must equal the golden expected.
interface GoldenSuite {
  cases: { name: string; snapshot?: JsonValue; events: JsonValue[]; expected: JsonValue }[];
}
// Resolved relative to THIS file so a package-scoped run still finds it. A missing file throws here
// and fails the run; `has cases` fails on an empty one.
const goldenPath = fileURLToPath(
  new URL('../../../testdata/golden/classroom.json', import.meta.url),
);
const suite = JSON.parse(readFileSync(goldenPath, 'utf8')) as GoldenSuite;

function sendServer(server: ServerEnd, msg: ServerMessage): void {
  server.send(toBinary(ServerMessageSchema, msg));
}

const SNAPSHOT_SEQ = 41n; // not zero, so an event folded from the wrong cursor shows

function joined(state?: RoomState): ServerMessage {
  return create(ServerMessageSchema, {
    body: {
      case: 'joined',
      value: {
        roomId: 'r',
        clientId: 'c1',
        ...(state && { currentSeq: SNAPSHOT_SEQ, snapshot: { roomSeq: SNAPSHOT_SEQ, state } }),
      },
    },
  });
}

function eventMsg(roomSeq: bigint, body: EventBody): ServerMessage {
  return create(ServerMessageSchema, {
    body: { case: 'event', value: { roomId: 'r', roomSeq, originClientId: 'other', body } },
  });
}

async function join(state?: RoomState): Promise<{ room: Room; server: ServerEnd }> {
  const { transport, server } = memoryTransportPair();
  const room = new Room({ dial: () => transport, roomId: 'r', sessionNonce: 'n' });
  const connected = room.connect();
  const frame = await server.recv();
  if (frame === null) throw new Error('expected the Join');
  fromBinary(ClientMessageSchema, frame);
  sendServer(server, joined(state));
  await connected;
  return { room, server };
}

async function stream(room: Room, server: ServerEnd, events: EventBody[]): Promise<void> {
  let seq = room.currentSeq();
  for (const e of events) sendServer(server, eventMsg(++seq, e));
  await vi.waitFor(() => expect(room.currentSeq()).toBe(seq));
}

const slide = (slideIndex: number) =>
  create(EventBodySchema, { kind: { case: 'slideSet', value: { deckId: 'd', slideIndex } } });

describe('SDK ↔ Go parity (classroom golden vectors through Room)', () => {
  it('has cases', () => {
    expect(suite.cases.length).toBeGreaterThan(0);
  });

  for (const tc of suite.cases) {
    it(tc.name, async () => {
      const { room, server } = await join(
        tc.snapshot === undefined ? undefined : fromJson(RoomStateSchema, tc.snapshot),
      );
      await stream(
        room,
        server,
        tc.events.map((e) => fromJson(EventBodySchema, e)),
      );

      const got = classroomToRoomState(room.getClassroom());
      got.entries = Object.fromEntries(room.getState());
      room.close();
      const want = fromJson(RoomStateSchema, tc.expected);
      expect(got).toEqual(want);
      expect(equals(RoomStateSchema, got, want)).toBe(true);
    });
  }
});

describe('Room.getClassroom', () => {
  it('is empty before the join', () => {
    const room = new Room({ dial: () => memoryTransportPair().transport, roomId: 'r' });
    expect(room.getClassroom()).toEqual(emptyClassroom());
  });

  it('keeps its reference across an event that does not change it', async () => {
    const { room, server } = await join();
    await stream(room, server, [slide(1)]);
    const before = room.getClassroom();
    const kv = create(EventBodySchema, {
      kind: { case: 'kvSet', value: { key: 'k', value: Uint8Array.of(1) } },
    });
    await stream(room, server, [kv, slide(1)]);
    expect(room.getClassroom()).toBe(before);
    await stream(room, server, [slide(2)]);
    expect(room.getClassroom()).not.toBe(before);
    room.close();
  });

  it('does not fold a replayed event or one past a gap', async () => {
    const { room, server } = await join();
    await stream(room, server, [slide(1), slide(2)]);
    const before = room.getClassroom();
    sendServer(server, eventMsg(1n, slide(8))); // replay
    await stream(room, server, [create(EventBodySchema)]); // changes nothing; proves it was read
    expect(room.getClassroom()).toBe(before);
    sendServer(server, eventMsg(9n, slide(9))); // gap: re-joins instead of folding
    await vi.waitFor(() => expect(room.isLive()).toBe(false));
    expect(room.getClassroom()).toBe(before);
    room.close();
  });

  it('adopts the snapshot of a deep resume, and keeps its state on a plain resume', async () => {
    const ends = [memoryTransportPair(), memoryTransportPair(), memoryTransportPair()] as const;
    let dials = 0;
    const room = new Room({
      dial: () => ends[dials++]!.transport,
      roomId: 'r',
      reconnectDelayMs: () => 0,
    });
    const connected = room.connect();
    await ends[0].server.recv();
    sendServer(ends[0].server, joined());
    await connected;
    await stream(room, ends[0].server, [slide(1)]);
    const before = room.getClassroom();

    ends[0].server.close();
    await ends[1].server.recv();
    sendServer(ends[1].server, joined()); // no snapshot: resume from the cursor
    await vi.waitFor(() => expect(room.isLive()).toBe(true));
    expect(room.getClassroom()).toBe(before);

    ends[1].server.close();
    await ends[2].server.recv();
    const state = create(RoomStateSchema, { raisedHands: ['p1'] });
    sendServer(ends[2].server, joined(state)); // replaces everything, the old slide included
    await vi.waitFor(() => expect(room.currentSeq()).toBe(SNAPSHOT_SEQ));
    expect(room.getClassroom()).toEqual({ ...emptyClassroom(), raisedHands: ['p1'] });
    room.close();
  });
});
