import { randomUUID } from 'node:crypto';

import { AetherError } from './error.js';
import type { Http } from './http.js';
import { createServiceToken } from './tokens.js';

export interface CallOptions {
  /**
   * Makes a repeat count once: calls of your backend with the same key, for the same room, are one call,
   * also from two copies of your backend, or after one was started again. Name what it is for, such as
   * `start-${lessonId}`. It goes by the key alone: with another slide, the same key still does nothing.
   *
   * Without one, every call counts. What the package itself tries again counts once in any case.
   */
  idempotencyKey?: string | undefined;
}

/**
 * A room, for a backend that is not in it. Each call is one request, and is done once the room has it for
 * good: everybody in the room sees it, and whoever joins later too. They all fail with an
 * {@link AetherError}.
 *
 * Calls that are under way at the same time may arrive in either order: `await` the first if it matters.
 */
export interface RoomCalls {
  /** Turns the room to a slide. `slideIndex` counts from 0. */
  setSlide(slide: { deckId: string; slideIndex: number }, options?: CallOptions): Promise<void>;
  /** Mutes somebody, or lets them speak again. */
  setMuted(participantId: string, muted: boolean, options?: CallOptions): Promise<void>;
  /** Raises somebody's hand, or lowers it. */
  setHand(participantId: string, raised: boolean, options?: CallOptions): Promise<void>;
  /**
   * Takes somebody out of the room: their connections are closed, and the room refuses them from then
   * on, whatever token they have. Their app gets a `RemovedError`. Stop making tokens for them as well,
   * or they can still enter other rooms.
   */
  removeParticipant(participantId: string, options?: CallOptions): Promise<void>;
  /** Lets somebody back in who was removed. Their app has to open the room again. */
  readmitParticipant(participantId: string, options?: CallOptions): Promise<void>;
  /** Sets a value of your own, which everybody in the room can read. A text is stored as UTF-8. */
  setValue(key: string, value: string | Uint8Array, options?: CallOptions): Promise<void>;
}

/** A new token is fetched this long before the old one ends, while calls still go out with the old one. */
const AHEAD_MS = 60_000;
/** With less left than this, a call waits for the new one: the old one could end on the way. */
const LEAST_MS = 5_000;

/** This backend's own token, which the calls share. The secret itself is sent only to get one. */
class OwnToken {
  readonly #http: Http;
  #token = '';
  #ends = 0;
  #ahead = 0;
  #next: Promise<string> | undefined;

  constructor(http: Http) {
    this.#http = http;
  }

  get(): string | Promise<string> {
    const left = this.#ends - performance.now();
    if (left > this.#ahead) return this.#token;
    const next = (this.#next ??= this.#fetch().finally(() => (this.#next = undefined)));
    if (left <= Math.min(LEAST_MS, this.#ahead)) return next;
    next.catch(() => undefined); // the old one is still good, and the next call asks again
    return this.#token;
  }

  /** Aether did not take this token. Another call may have got a new one since. */
  refused(token: string): void {
    if (token === this.#token) this.#ends = 0;
  }

  async #fetch(): Promise<string> {
    const asked = performance.now(); // its time runs from before the answer, never from after it
    const { token, expiresInSeconds } = await createServiceToken(this.#http);
    const lasts = expiresInSeconds * 1000;
    this.#token = token;
    this.#ends = asked + lasts;
    this.#ahead = Math.min(AHEAD_MS, lasts / 5);
    return token;
  }
}

/** The calls into all rooms of one `Aether`. */
export class Calls {
  readonly #http: Http;
  readonly #own: OwnToken;

  constructor(http: Http) {
    this.#http = http;
    this.#own = new OwnToken(http);
  }

  room(roomId: string): RoomCalls {
    const commit = (event: object, options?: CallOptions): Promise<void> =>
      this.#commit(roomId, event, options?.idempotencyKey);
    return {
      setSlide: async ({ deckId, slideIndex }, options) => {
        // Aether takes a field that is not there for its zero value: the wrong slide, and no error.
        if (typeof deckId !== 'string') throw invalid('deckId must be a string');
        if (!Number.isInteger(slideIndex) || slideIndex < 0 || slideIndex > 0xffff_ffff)
          throw invalid('slideIndex must be a whole number from 0 up');
        await commit({ slideSet: { deckId, slideIndex } }, options);
      },
      setMuted: async (participantId, muted, options) => {
        about(participantId, muted);
        await commit({ muteSet: { participantId, muted } }, options);
      },
      setHand: async (participantId, raised, options) => {
        about(participantId, raised);
        await commit({ handRaise: { participantId, raised } }, options);
      },
      removeParticipant: async (participantId, options) => {
        about(participantId, true);
        await commit({ removalSet: { participantId, removed: true } }, options);
      },
      readmitParticipant: async (participantId, options) => {
        about(participantId, false);
        await commit({ removalSet: { participantId, removed: false } }, options);
      },
      setValue: async (key, value, options) => {
        if (typeof key !== 'string' || key === '') throw invalid('key must be a text');
        if (typeof value !== 'string' && !(value instanceof Uint8Array))
          throw invalid('value must be a string or a Uint8Array');
        await commit({ kvSet: { key, value: Buffer.from(value).toString('base64') } }, options);
      },
    };
  }

  async #commit(roomId: string, event: object, key?: string): Promise<void> {
    // Aether takes an empty one for none.
    if (key !== undefined && (typeof key !== 'string' || key === ''))
      throw invalid('idempotencyKey must be a text, or left out');
    const call = { roomId, event, idempotencyKey: key ?? randomUUID() };
    for (let second = false; ; second = true) {
      const token = await this.#own.get();
      try {
        const { repeated } = await this.#http.post('/v1/commit', call, token);
        if (typeof repeated === 'boolean') return;
        throw new AetherError('UNEXPECTED_ANSWER', 'the answer is not one of Aether’s: check url');
      } catch (err) {
        if (!(err instanceof AetherError) || err.code !== 'TOKEN_REFUSED') throw err;
        // The key that signed it is gone, or it ended sooner than this clock says: a new one helps.
        this.#own.refused(token);
        // Only for a minute, while servers that know of a change of keys and servers that do not are mixed.
        if (second)
          throw new AetherError('UNAVAILABLE', 'Aether refused a token that it had just made', {
            retryable: true,
          });
      }
    }
  }
}

const invalid = (message: string): AetherError => new AetherError('INVALID_REQUEST', message);

function about(participantId: string, value: boolean): void {
  if (typeof participantId !== 'string' || participantId === '')
    throw invalid('participantId is missing');
  if (typeof value !== 'boolean') throw invalid('it takes true or false');
}
