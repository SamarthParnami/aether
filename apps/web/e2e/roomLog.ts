import {
  classroomFromRoomState,
  type ClassroomState,
  ClientMessageSchema,
  emptyClassroom,
  type Event,
  type EventBody,
  EventBodySchema,
  EventSchema,
  foldClassroom,
  RoomStateSchema,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';

type Body = MessageInitShape<typeof ClientMessageSchema>['body'];

const LOG_KEY = 'log';

/** Writes event 1, without the SDK, so that the room is there. `readLog` leaves it out. */
export async function openLog(port: number, room: string): Promise<void> {
  await session(port, room, (send, m) => {
    if (m.case === 'joined')
      send({
        case: 'commit',
        value: {
          roomId: room,
          clientSeq: 1n,
          body: create(EventBodySchema, {
            kind: { case: 'kvSet', value: { key: LOG_KEY, value: new Uint8Array([1]) } },
          }),
        },
      });
    return m.case === 'event';
  });
}

/**
 * Every event that the room was ever given, straight from the server's disk: without the SDK, which is what is on
 * trial here, and with those that the room has dropped since. It keeps only its last few hundred.
 */
export async function readLog(port: number, room: string): Promise<Event[]> {
  const res = await fetch(`http://127.0.0.1:${port}/v1/dev/log?room=${encodeURIComponent(room)}`);
  if (!res.ok) throw new Error(`reading the log: ${res.status} ${await res.text()}`);
  const stored = ((await res.json()) as { events: string[] | null }).events ?? [];
  const events = stored.map((e) => fromBinary(EventSchema, Buffer.from(e, 'base64')));
  if (events.length === 0) throw new Error('the log is empty: event 1 is gone');
  events.forEach(({ roomSeq }, i) => {
    if (roomSeq !== BigInt(i + 1)) throw new Error(`event ${i + 1} of the log is ${roomSeq}`);
  });
  return events.slice(1);
}

/** What the server gives to someone who comes now. `readLog` goes past the room, so this is what asks it. */
export async function askRoom(
  port: number,
  room: string,
): Promise<{ seq: bigint; entries: Record<string, string>; classroom: ClassroomState }> {
  let seq = 0n;
  let state = create(RoomStateSchema);
  await session(port, room, (_, m) => {
    if (m.case !== 'joined') return false;
    seq = m.value.snapshot?.roomSeq ?? 0n;
    state = m.value.snapshot?.state ?? state;
    return true;
  });
  const entries = Object.entries(state.entries).map(([k, v]) => [k, new TextDecoder().decode(v)]);
  return {
    seq,
    entries: Object.fromEntries(entries) as Record<string, string>,
    classroom: classroomFromRoomState(state),
  };
}

/** The key/value state after these events, and `openLog`'s before them. */
export function foldEntries(events: Event[]): Record<string, string> {
  const entries: Record<string, string> = { [LOG_KEY]: '\u0001' };
  for (const { body } of events)
    if (body?.kind.case === 'kvSet')
      entries[body.kind.value.key] = new TextDecoder().decode(body.kind.value.value);
  return entries;
}

/** What every screen should show after these events. */
export function foldLog(events: Event[]): ClassroomState {
  return events.reduce((s, e) => (e.body ? foldClassroom(s, e.body) : s), emptyClassroom());
}

/** The bodies one client wrote, in log order. */
export function writtenBy(events: Event[], clientId: string): (EventBody | undefined)[] {
  return events.filter((e) => e.originClientId === clientId).map((e) => e.body);
}

/** A token that lets `sub` into the room, or several, as an admin, for `ttlSeconds`. */
export async function mint(
  port: number,
  rooms: string | string[],
  sub: string,
  ttlSeconds?: number,
): Promise<string> {
  const res = await fetch(`http://127.0.0.1:${port}/v1/dev/mint`, {
    method: 'POST',
    body: JSON.stringify({ sub, role: 'admin', rooms: [rooms].flat(), ttl_seconds: ttlSeconds }),
  });
  return ((await res.json()) as { token: string }).token;
}

/** The address that lets `sub` into the room as an admin. */
export async function signIn(port: number, roomId: string, sub: string): Promise<string> {
  return `ws://127.0.0.1:${port}/v1/ws?access_token=${await mint(port, roomId, sub)}`;
}

type Received = ReturnType<typeof decode>;
const decode = (data: ArrayBuffer) => fromBinary(ServerMessageSchema, new Uint8Array(data)).body;

async function session(
  port: number,
  roomId: string,
  onMessage: (send: (body: Body) => void, m: Received) => boolean,
): Promise<void> {
  const ws = new WebSocket(await signIn(port, roomId, 'auditor'));
  ws.binaryType = 'arraybuffer';
  const send = (body: Body): void =>
    ws.send(toBinary(ClientMessageSchema, create(ClientMessageSchema, body ? { body } : {})));
  try {
    await new Promise<void>((done, fail) => {
      const timer = setTimeout(
        () => fail(new Error('the server did not answer the auditor')),
        10_000,
      );
      ws.onopen = () => send({ case: 'join', value: { roomId, sessionNonce: 'auditor' } });
      ws.onclose = () => fail(new Error('the server hung up on the auditor'));
      ws.onmessage = (m: MessageEvent<ArrayBuffer>) => {
        if (!onMessage(send, decode(m.data))) return;
        clearTimeout(timer);
        done();
      };
    });
  } finally {
    ws.onclose = null;
    ws.close();
  }
}
