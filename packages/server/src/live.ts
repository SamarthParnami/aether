/** Live rooms: a backend that stays in them, in as many as it likes, on one connection. */
import {
  CommitUnconfirmedError,
  type ConnectionStatus,
  JoinRejectedError,
  MAX_BODY_BYTES,
  NackError,
  QueueFullError,
  RemovedError,
  Room,
  SignInRefusedError,
} from '@aether-rt/client';
import { createSharedClient, type SharedClient } from '@aether-rt/client/shared';
import {
  effectiveSlide,
  type EphemeralBody,
  type Event,
  EventBodySchema,
  isMuted,
  NackReason,
  Role,
} from '@aether-rt/protocol';
import { fromJson } from '@bufbuild/protobuf';

import { AetherError, invalid } from './error.js';
import type { SignInToken } from './tokens.js';
import { type RoomWrites, writes } from './writes.js';

export interface JoinOptions {
  /**
   * True if you also want the signals: where people point, and who is there. They are most of what
   * happens in a room, by far, so leave them out if you have no use for them.
   */
  signals?: boolean | undefined;
}

/** A slide of a deck. `slideIndex` counts from 0. */
export interface Slide {
  deckId: string;
  slideIndex: number;
}

/**
 * Something that happened in the room, and is part of it for good. There may be new types one day: leave
 * alone what you do not know.
 */
export type RoomEvent = {
  /** Counts the events of this room, from 1. */
  seq: number;
  /** You wrote it yourself, through this `Aether`. */
  own: boolean;
} & (
  | ({ type: 'slide' } & Slide)
  | { type: 'muted'; participantId: string; muted: boolean }
  | { type: 'hand'; participantId: string; raised: boolean }
  | { type: 'value'; key: string; value: Uint8Array }
  /** Somebody was taken out of the room, or may come in again. */
  | { type: 'removed'; participantId: string; removed: boolean }
  /** An admin holds the room on this slide, whatever the tutor turns to. */
  | ({ type: 'slidePinned'; reason: string } & Slide)
  | { type: 'slideUnpinned'; reason: string }
  /** An admin has muted somebody, or lets them speak, whatever the tutor says. */
  | { type: 'mutePinned'; participantId: string; muted: boolean; reason: string }
  | { type: 'muteUnpinned'; participantId: string; reason: string }
);

/** Something quick that may also get lost, and that the room does not keep. */
export type RoomSignal = {
  /** The connection that it comes from. Somebody with two tabs has two. */
  clientId: string;
} & (
  | {
      type: 'cursor';
      participantId: string;
      /** On the slide, from 0 (left, top) to 1 (right, bottom). */
      x: number;
      y: number;
      slideIndex: number;
      hidden: boolean;
    }
  | {
      type: 'presence';
      participantId: string;
      name: string;
      role: 'student' | 'tutor' | 'admin' | undefined;
      leaving: boolean;
    }
  | { type: 'value'; key: string; value: Uint8Array }
);

/** How the room is now, with what an admin has pinned counted in. */
export interface RoomState {
  /** The slide that everybody sees. */
  slide: Slide | undefined;
  /** Who is muted, in the order of their ids. */
  muted: string[];
  /** Whose hand is up, the first one first. */
  raisedHands: string[];
  /** Who was taken out of the room. */
  removed: string[];
}

/**
 * - `live`: what you have is what the room has.
 * - `waiting`: the connection, or the server behind it, is being replaced. It comes back by itself. The state
 *   may be behind, and what you write waits.
 * - `closed`: for good. You have left, or Aether will not let you in any more.
 */
export type LiveStatus = 'live' | 'waiting' | 'closed';

export interface LiveRoomListeners {
  /** Each event once, in order, and when the state has it already. Also those missed during a reconnect. */
  event: (event: RoomEvent) => void;
  /** Only if you joined with `signals: true`. */
  signal: (signal: RoomSignal) => void;
  /**
   * Some events will not come: you were away for very long, or nothing at all had happened in the room before
   * you lost the connection. The state is right: read it again.
   */
  reset: () => void;
  /** With `closed` comes why, unless it was you who left. */
  status: (status: LiveStatus, error?: AetherError) => void;
}

/**
 * A room that your backend is in. It reconnects by itself, and misses nothing. Nobody in the room sees you
 * among the people.
 *
 * A write is done once the room has it for good, and it counts once however often it had to be sent. Writes go
 * out in the order of your calls. While the room is `waiting` they wait too, and of several for the same thing,
 * such as the slide, only the last one is sent.
 */
export interface LiveRoom extends RoomWrites<[]> {
  readonly id: string;
  /** What happens from now on; what happened before is in the `state`. Returns a function that ends it. */
  on<K extends keyof LiveRoomListeners>(what: K, listener: LiveRoomListeners[K]): () => void;
  state(): RoomState;
  /** A value that somebody has set with `setValue`. */
  value(key: string): Uint8Array | undefined;
  status(): LiveStatus;
  /** Leaves the room for good. Writes that are not done yet fail, though they may still have got in. */
  leave(): void;
}

/** A join that is not through by then fails. */
const JOIN_MS = 30_000;

/** The rooms that one `Aether` is in, and the connection that they share. */
export class LiveRooms {
  readonly #client: SharedClient;
  readonly #rooms = new Map<string, Room>();
  #trouble: string | undefined; // why there is no token

  /** `token` has to be a new one each time: the connection keeps it for as long as it is any good. */
  constructor(url: string, token: () => Promise<SignInToken>) {
    this.#client = createSharedClient({
      url: `${url.replace(/^http/, 'ws')}/v1/ws`,
      getToken: async () => {
        try {
          const answer = await token();
          this.#trouble = undefined;
          return answer;
        } catch (err) {
          const why = asAetherError(err);
          if (!why.retryable) throw new SignInRefusedError(why.message, { cause: why });
          this.#trouble = why.message;
          throw why;
        }
      },
    });
  }

  async join(roomId: string, { signals = false }: JoinOptions = {}): Promise<LiveRoom> {
    if (typeof roomId !== 'string' || roomId === '') throw invalid('the id of the room is missing');
    // The server hangs up on a frame that is far too big, and all our rooms are on that connection.
    const id = Buffer.from(roomId);
    if (id.length > MAX_BODY_BYTES || id.toString() !== roomId)
      throw invalid('this cannot be the id of a room');
    if (this.#rooms.has(roomId)) throw invalid('this Aether is in that room already');
    let refusal: string | undefined;
    const room = new Room({
      client: this.#client,
      roomId,
      signals,
      onError: (_, message) => (refusal = message),
    });
    this.#rooms.set(roomId, room);
    room.subscribeConnection(() => {
      if (room.status() === 'closed') this.#rooms.delete(roomId);
    });
    let timer: NodeJS.Timeout | undefined;
    const tooLate = new Promise<never>((_, fail) => {
      timer = setTimeout(() => {
        const why =
          this.#trouble ??
          refusal ??
          'no connection. Check that url is right, and that everything in between lets WebSockets through';
        fail(
          new AetherError('UNAVAILABLE', `could not join in ${JOIN_MS / 1000} seconds: ${why}`, {
            retryable: true,
          }),
        );
      }, JOIN_MS);
    });
    try {
      await Promise.race([room.connect(), tooLate]);
    } catch (err) {
      room.close();
      throw asAetherError(err);
    } finally {
      clearTimeout(timer);
    }
    return liveRoom(roomId, room);
  }
}

function liveRoom(id: string, room: Room): LiveRoom {
  const ended = (): AetherError | undefined => {
    const err = room.closeError();
    return err && asAetherError(err);
  };
  const on: { [K in keyof LiveRoomListeners]: (fn: LiveRoomListeners[K]) => () => void } = {
    event: (fn) =>
      room.subscribeEvent((e) => {
        const event = roomEvent(e, room.clientId());
        if (event) fn(event);
      }),
    signal: (fn) =>
      room.subscribeEphemeral((clientId, body) => {
        const signal = roomSignal(clientId, body);
        if (signal) fn(signal);
      }),
    reset: (fn) => room.subscribeReset(fn),
    status: (fn) => {
      let last = liveStatus(room.status());
      return room.subscribeConnection(() => {
        const now = liveStatus(room.status());
        if (now === last) return;
        last = now;
        fn(now, now === 'closed' ? ended() : undefined);
      });
    },
  };
  return {
    id,
    ...writes(async (event) => {
      try {
        await room.commit(fromJson(EventBodySchema, event));
      } catch (err) {
        throw ended() ?? asAetherError(err);
      }
    }),
    on: (what, listener) => {
      if (!Object.hasOwn(on, what)) throw invalid(`there is no '${what}' to listen to`);
      return on[what](listener);
    },
    state: () => {
      const classroom = room.getClassroom();
      const slide = effectiveSlide(classroom);
      const known = new Set([
        ...classroom.mutes.keys(),
        ...(classroom.overrides?.mutes.keys() ?? []),
      ]);
      return {
        slide: slide && { deckId: slide.deckId, slideIndex: slide.slideIndex },
        muted: [...known].filter((who) => isMuted(classroom, who)).sort(),
        raisedHands: [...classroom.raisedHands],
        removed: [...classroom.removed],
      };
    },
    value: (key) => room.getState().get(key)?.slice(),
    status: () => liveStatus(room.status()),
    leave: () => room.close(),
  };
}

const liveStatus = (status: ConnectionStatus): LiveStatus =>
  status === 'live' || status === 'closed' ? status : 'waiting';

function roomEvent(e: Event, me: string | undefined): RoomEvent | undefined {
  const kind = e.body?.kind;
  const about = { seq: Number(e.roomSeq), own: e.originClientId === me };
  switch (kind?.case) {
    case 'slideSet': {
      const { deckId, slideIndex } = kind.value;
      return { ...about, type: 'slide', deckId, slideIndex };
    }
    case 'muteSet': {
      const { participantId, muted } = kind.value;
      return { ...about, type: 'muted', participantId, muted };
    }
    case 'handRaise': {
      const { participantId, raised } = kind.value;
      return { ...about, type: 'hand', participantId, raised };
    }
    case 'kvSet': {
      const { key, value } = kind.value;
      return { ...about, type: 'value', key, value: value.slice() }; // not a part of the whole frame
    }
    case 'removalSet': {
      const { participantId, removed } = kind.value;
      return { ...about, type: 'removed', participantId, removed };
    }
    case 'adminOverride': {
      const { action, reason } = kind.value;
      if (action.case === 'slide') {
        const { deckId, slideIndex } = action.value;
        return { ...about, type: 'slidePinned', deckId, slideIndex, reason };
      }
      if (action.case === 'mute') {
        const { participantId, muted } = action.value;
        return { ...about, type: 'mutePinned', participantId, muted, reason };
      }
      const target = action.value?.target;
      if (target?.case === 'slide') return { ...about, type: 'slideUnpinned', reason };
      if (target?.case === 'muteParticipantId')
        return { ...about, type: 'muteUnpinned', participantId: target.value, reason };
      return undefined;
    }
    default:
      return undefined; // from a newer server
  }
}

const ROLES = {
  [Role.UNSPECIFIED]: undefined,
  [Role.STUDENT]: 'student',
  [Role.TEACHER]: 'tutor',
  [Role.ADMIN]: 'admin',
} as const;

function roomSignal(clientId: string, { kind }: EphemeralBody): RoomSignal | undefined {
  switch (kind.case) {
    case 'cursor': {
      const { participantId, x, y, slideIndex, hidden } = kind.value;
      return { clientId, type: 'cursor', participantId, x, y, slideIndex, hidden };
    }
    case 'presence': {
      const { participantId, displayName: name, role, leaving } = kind.value;
      return { clientId, type: 'presence', participantId, name, role: ROLES[role], leaving };
    }
    case 'kvSet': {
      const { key, value } = kind.value;
      return { clientId, type: 'value', key, value: value.slice() };
    }
    default:
      return undefined;
  }
}

/** What the client says went wrong, in the words of this package. */
function asAetherError(err: unknown): AetherError {
  if (err instanceof AetherError) return err;
  const { cause, message } = err as Error;
  if (cause instanceof AetherError) return cause;
  const unavailable = (text: string): AetherError =>
    new AetherError('UNAVAILABLE', text, { retryable: true });
  if (err instanceof JoinRejectedError)
    return err.code === 'PERMISSION_DENIED'
      ? new AetherError('NOT_ALLOWED', message)
      : invalid(message);
  if (err instanceof RemovedError) return new AetherError('NOT_ALLOWED', message);
  if (err instanceof NackError)
    switch (err.reason) {
      case NackReason.PERMISSION_DENIED:
      case NackReason.OVERRIDDEN:
        return new AetherError('NOT_ALLOWED', message);
      case NackReason.INVALID:
        return invalid(message);
      default:
        return unavailable(message);
    }
  if (err instanceof QueueFullError) return unavailable(message);
  if (err instanceof CommitUnconfirmedError)
    return unavailable('the room did not confirm this write: it may have it, or not');
  if (err instanceof RangeError || err instanceof TypeError) return invalid(message); // too big
  return invalid('you have left this room');
}
