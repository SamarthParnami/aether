import { randomUUID } from 'node:crypto';

import { AetherError, invalid } from './error.js';
import type { Http } from './http.js';
import { type JoinOptions, type LiveRoom, LiveRooms } from './live.js';
import { createServiceToken, type SignInToken } from './tokens.js';
import { type RoomWrites, writes } from './writes.js';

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
export interface RoomCalls extends RoomWrites<[options?: CallOptions]> {
  /**
   * Goes into the room and stays there, for a backend that needs to know what happens in it. All rooms that
   * one `Aether` joins share one connection, up to 1,000 of them. Tries for half a minute.
   */
  join(options?: JoinOptions): Promise<LiveRoom>;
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
  #next: Promise<SignInToken> | undefined;

  constructor(http: Http) {
    this.#http = http;
  }

  get(): string | Promise<string> {
    const left = this.#ends - performance.now();
    if (left > this.#ahead) return this.#token;
    const next = this.fresh();
    if (left <= Math.min(LEAST_MS, this.#ahead)) return next.then(({ token }) => token);
    next.catch(() => undefined); // the old one is still good, and the next call asks again
    return this.#token;
  }

  /** A new one, or the one that is on its way. */
  fresh(): Promise<SignInToken> {
    return (this.#next ??= this.#fetch().finally(() => (this.#next = undefined)));
  }

  /** Aether did not take this token. Another call may have got a new one since. */
  refused(token: string): void {
    if (token === this.#token) this.#ends = 0;
  }

  async #fetch(): Promise<SignInToken> {
    const asked = performance.now(); // its time runs from before the answer, never from after it
    const answer = await createServiceToken(this.#http);
    const lasts = answer.expiresInSeconds * 1000;
    this.#token = answer.token;
    this.#ends = asked + lasts;
    this.#ahead = Math.min(AHEAD_MS, lasts / 5);
    return answer;
  }
}

/** The calls into all rooms of one `Aether`. */
export class Calls {
  readonly #http: Http;
  readonly #own: OwnToken;
  readonly #live: LiveRooms;

  constructor(url: string, http: Http) {
    this.#http = http;
    this.#own = new OwnToken(http);
    this.#live = new LiveRooms(url, () => this.#own.fresh());
  }

  room(roomId: string): RoomCalls {
    return {
      ...writes((event, options?: CallOptions) =>
        this.#commit(roomId, event, options?.idempotencyKey),
      ),
      join: (options) => this.#live.join(roomId, options),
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
