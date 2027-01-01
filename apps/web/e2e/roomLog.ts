import {
  type ClassroomState,
  ClientMessageSchema,
  emptyClassroom,
  type Event,
  type EventBody,
  EventBodySchema,
  foldClassroom,
  ServerMessageSchema,
} from '@aether-rt/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';

type Body = MessageInitShape<typeof ClientMessageSchema>['body'];

const LOG_KEY = 'log';

/**
 * Reads a room's whole log straight from the server, without the SDK, which is what is on
 * trial here. A resume replays only what comes after its cursor, so `openLog` first writes
 * event 1, and `readLog` resumes from there.
 */
export async function openLog(port: number, room: string): Promise<void> {
  await session(port, room, 0n, (send, m) => {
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

export async function readLog(port: number, room: string): Promise<Event[]> {
  let head = 0n; // only a fresh join says where the log ends
  await session(port, room, 0n, (_, m) => {
    if (m.case === 'joined') head = m.value.snapshot?.roomSeq ?? 0n;
    return m.case === 'joined';
  });
  if (head === 0n) throw new Error('the log is empty: event 1 is gone');
  const events: Event[] = [];
  if (head > 1n)
    await session(port, room, 1n, (_, m) => {
      if (m.case === 'event') events.push(m.value);
      return BigInt(1 + events.length) >= head;
    });
  return events;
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
  fromSeq: bigint,
  onMessage: (send: (body: Body) => void, m: Received) => boolean,
): Promise<void> {
  const ws = new WebSocket(await signIn(port, roomId, 'auditor'));
  ws.binaryType = 'arraybuffer';
  const send = (body: Body): void =>
    ws.send(toBinary(ClientMessageSchema, create(ClientMessageSchema, body ? { body } : {})));
  try {
    await new Promise<void>((done, fail) => {
      const timer = setTimeout(() => fail(new Error('reading the log took too long')), 10_000);
      ws.onopen = () => send({ case: 'join', value: { roomId, fromSeq, sessionNonce: 'auditor' } });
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
