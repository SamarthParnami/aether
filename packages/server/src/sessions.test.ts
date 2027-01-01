/**
 * Recorded sessions: what a server and a backend do, when, and what the live rooms make of it. They are in
 * `testdata/sessions`, and the Python package plays back the same ones, so the two stay alike.
 *
 * `do` is written by hand. The rest is what this package did:
 *
 *     UPDATE_SESSIONS=1 yarn vitest run packages/server/src/sessions.test.ts
 *
 * records it again. Read the difference before you commit it: it is a change of behaviour, and Python needs
 * it too.
 */
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { ClientMessageSchema, ServerMessageSchema } from '@aether-rt/protocol';
import { fromBinary, fromJson, type JsonObject, toBinary, toJson } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { AetherError } from './error.js';
import { type LiveRoom, LiveRooms } from './live.js';
import type { SignInToken } from './tokens.js';

/** One thing that happens. */
type Step =
  /** `up` takes each dial, and answers each Ping. `deaf` takes each dial and says nothing by itself. */
  | { server: 'up' | 'deaf' | 'down' | 'hangs' }
  /**
   * What the next questions for a token are answered with: how many seconds it lasts, or an error. Those asked
   * while it is `later` are answered with what comes after that.
   */
  | { tokens: number | string }
  | { join: string; signals?: boolean }
  | { leave: string }
  /** The writes are w1, w2 and so on, over all rooms. */
  | { write: string; event: JsonObject }
  /** A ServerMessage. */
  | { says: JsonObject }
  /** The WebSocket close code. */
  | { drops: number }
  /** So many ms pass. */
  | { wait: number };

interface Recorded {
  why: string;
  do: Step[];
  /** What the server sees. Each with the time in ms at which it happens. */
  wire: [number, unknown][];
  /** What the backend hears, by room. */
  rooms: Record<string, [number, unknown][]>;
  /** How each room is in the end. */
  end: Record<string, unknown>;
}

const folder = new URL('../../../testdata/sessions/', import.meta.url);
const files = readdirSync(fileURLToPath(folder)).filter((f) => f.endsWith('.json'));
const update = process.env.UPDATE_SESSIONS !== undefined;

beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0.5);
  vi.spyOn(crypto, 'randomUUID').mockReturnValue('nonce' as ReturnType<Crypto['randomUUID']>);
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

async function play(steps: Step[]): Promise<Omit<Recorded, 'why' | 'do'>> {
  const start = Date.now();
  const wire: Recorded['wire'] = [];
  const rooms: Recorded['rooms'] = {};
  const sees = (what: unknown): void => void wire.push([Date.now() - start, what]);
  const hears = (room: string, what: unknown): void =>
    void (rooms[room] ??= []).push([Date.now() - start, what]);

  let server: 'up' | 'deaf' | 'down' | 'hangs' = 'up';
  let tokens: number | string = 300;
  let asked = 0;
  const held: ((_: unknown) => void)[] = [];
  let socket: FakeSocket | undefined;

  class FakeSocket {
    onopen?: (e: object) => void;
    onclose?: (e: object) => void;
    onmessage?: (e: object) => void;
    open = false;

    constructor(_: string, options: { headers: Record<string, string> }) {
      sees({ dials: options.headers.Authorization?.replace('Bearer ', '') });
      queueMicrotask(() => {
        if (server === 'down') return this.onclose?.({ code: 1006 });
        if (server === 'hangs') return;
        socket = this; // eslint-disable-line @typescript-eslint/no-this-alias
        this.open = true;
        this.onopen?.({});
      });
    }
    send(data: Uint8Array): void {
      const message = fromBinary(ClientMessageSchema, data);
      sees({ sends: toJson(ClientMessageSchema, message) });
      if (message.body.case === 'ping' && server === 'up')
        says({ pong: { id: message.body.value.id } });
    }
    close(): void {
      if (this.open) sees('hangs up');
      if (socket === this) socket = undefined;
      this.onclose?.({ code: 1000 });
    }
  }
  vi.stubGlobal('WebSocket', FakeSocket);

  const says = (json: JsonObject): void => {
    const data = toBinary(ServerMessageSchema, fromJson(ServerMessageSchema, json)).slice();
    const to = socket;
    queueMicrotask(() => {
      if (to && socket === to) to.onmessage?.({ data: data.buffer });
    });
  };

  const live = new LiveRooms('http://aether.test', () => {
    sees('asks for a token');
    if (tokens === 'later') return new Promise((answer) => held.push(answer)).then(token);
    return token();
  });
  const token = (): Promise<SignInToken> => {
    if (typeof tokens === 'string')
      return Promise.reject(
        new AetherError(tokens, 'no token', { retryable: tokens === 'UNAVAILABLE' }),
      );
    return Promise.resolve({ token: `t${++asked}`, expiresInSeconds: tokens });
  };
  const inside = new Map<string, LiveRoom>();
  let writes = 0;

  const join = async (id: string, signals: boolean): Promise<void> => {
    try {
      const room = await live.join(id, { signals });
      inside.set(id, room);
      hears(id, 'in');
      room.on('event', ({ type, ...event }) => hears(id, { [type]: plain(event) }));
      room.on('signal', ({ type, ...signal }) => hears(id, { signal: type, ...plain(signal) }));
      room.on('reset', () => hears(id, 'reset'));
      room.on('status', (status, error) => hears(id, error ? { [status]: error.code } : status));
    } catch (err) {
      hears(id, { 'not in': (err as AetherError).code });
    }
  };

  for (const step of steps) {
    if ('server' in step) server = step.server;
    else if ('tokens' in step) {
      tokens = step.tokens;
      for (const answer of held.splice(0)) answer(undefined);
    } else if ('join' in step) void join(step.join, step.signals ?? false);
    else if ('leave' in step) inside.get(step.leave)!.leave();
    else if ('says' in step) says(step.says);
    else if ('drops' in step) {
      const gone = socket;
      socket = undefined;
      if (gone) gone.open = false;
      gone?.onclose?.({ code: step.drops, reason: '' });
    } else if ('write' in step) {
      const name = `w${++writes}`;
      write(inside.get(step.write)!, step.event).then(
        () => hears(step.write, `${name} is in`),
        (err: AetherError) => hears(step.write, { [`${name} is not in`]: err.code }),
      );
    }
    await vi.advanceTimersByTimeAsync('wait' in step ? step.wait : 0);
  }
  const end = Object.fromEntries(
    [...inside].map(([id, room]) => [id, { status: room.status(), ...plain(room.state()) }]),
  );
  return { wire, rooms, end };
}

/** As JSON has it. */
const plain = (value: object): object =>
  Object.fromEntries(
    Object.entries(value).map(([key, v]) => [
      key,
      v instanceof Uint8Array ? Buffer.from(v).toString('base64') : (v ?? null),
    ]),
  );

/** The call that writes this event. */
function write(room: LiveRoom, event: JsonObject): Promise<void> {
  const [[kind, value]] = Object.entries(event) as [[string, Record<string, never>]];
  switch (kind) {
    case 'slideSet':
      return room.setSlide(value as unknown as { deckId: string; slideIndex: number });
    case 'muteSet':
      return room.setMuted(value.participantId!, value.muted!);
    case 'handRaise':
      return room.setHand(value.participantId!, value.raised!);
    case 'removalSet':
      return value.removed
        ? room.removeParticipant(value.participantId!)
        : room.readmitParticipant(value.participantId!);
    case 'kvSet':
      return room.setValue(value.key!, Buffer.from(value.value!, 'base64'));
    default:
      throw new Error(`no call writes ${kind}`);
  }
}

describe('a recorded session goes as it did', () => {
  it.each(files)('%s', async (name) => {
    const file = new URL(name, folder);
    const session = JSON.parse(readFileSync(file, 'utf8')) as Recorded;
    const now = await play(session.do);
    if (update) writeFileSync(file, print({ why: session.why, do: session.do, ...now }));
    else expect(now).toEqual({ wire: session.wire, rooms: session.rooms, end: session.end });
  });

  it('there are some', () => expect(files.length).toBeGreaterThan(10));
});

/** One step, or one thing that happened, on each line. */
function print({ why, do: steps, wire, rooms, end }: Recorded): string {
  const lines = (list: unknown[], indent: string): string =>
    `[\n${list.map((x) => `${indent}  ${JSON.stringify(x)}`).join(',\n')}\n${indent}]`;
  const byRoom = Object.entries(rooms).map(
    ([id, heard]) => `    ${JSON.stringify(id)}: ${lines(heard, '    ')}`,
  );
  return `{
  "why": ${JSON.stringify(why)},
  "do": ${lines(steps, '  ')},
  "wire": ${lines(wire, '  ')},
  "rooms": {\n${byRoom.join(',\n')}\n  },
  "end": ${JSON.stringify(end)}
}
`;
}
