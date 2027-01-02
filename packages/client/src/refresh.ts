/** The next token, on the connection that is open: see {@link TokenRefresh}. */
import { type Refreshed, RefreshRefusal } from '@aether-rt/protocol';

import { isSignInRefused, type TokenSource } from './transport.js';

/** A new token is asked for at a random point between these two of a token's life. */
const REFRESH_FROM = 0.7;
const REFRESH_TO = 0.85;

/** What it needs of the connection that it works for. */
export interface RefreshHost {
  /** Hand the token over on the open connection. */
  send(token: string): void;
  /** There will be no more tokens: this user may not be here any longer. */
  refuse(err: Error): void;
  /** There is none now, and maybe the app is to blame. */
  failed(err: unknown): void;
  /** The server did not take one, and that was not the server's own trouble. */
  notTaken(why: string): void;
  /** The least time between two tries, in ms. */
  readonly leastPauseMs: number;
}

/**
 * Asks for the next token in time: a whole class that signed in together must not ask, or reconnect, in
 * the same minute. The server says how long one still counts, because a phone's clock can be wrong. It
 * says 0 if there is nothing to refresh, or if it is too old to take a new token.
 */
export class TokenRefresh {
  private timer: ReturnType<typeof setTimeout> | undefined;
  private tokens: TokenSource | undefined;
  private life = 0; // ms that the token which counts now lasts in all
  private plans = 0; // counts the tokens that came into force, and the connections that ended

  constructor(private readonly host: RefreshHost) {}

  /** The token of `tokens` that was offered last counts for so long from now on. */
  plan(tokens: TokenSource | undefined, secondsLeft: number): void {
    this.stop();
    if (!tokens || secondsLeft === 0) return;
    this.tokens = tokens;
    const spent = tokens.age();
    const left = secondsLeft * 1000;
    this.life = spent + left;
    // A token that is used again after a reconnect may be past that point. Then it is soon, but still spread.
    const from = Math.max(0, this.life * REFRESH_FROM - spent);
    const to = Math.max(left / 2, this.life * REFRESH_TO - spent);
    this.arm(from + Math.random() * (to - from));
  }

  /** The connection is gone. */
  stop(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.tokens = undefined;
    this.plans++;
  }

  /** The server's answer to the last token. */
  answered({ refusal, tokenExpiresInSeconds }: Refreshed): void {
    const tokens = this.tokens;
    if (refusal === RefreshRefusal.UNSPECIFIED) return this.plan(tokens, tokenExpiresInSeconds);
    tokens?.refused();
    if (refusal === RefreshRefusal.UNAVAILABLE) return; // nobody's mistake
    this.host.notTaken(RefreshRefusal[refusal] ?? String(refusal));
  }

  private arm(ms: number): void {
    clearTimeout(this.timer);
    this.timer = setTimeout(() => void this.ask(), Math.min(ms, 0x7fffffff));
  }

  private async ask(): Promise<void> {
    const { tokens, plans } = this;
    if (!tokens) return;
    // Plan the next try before this one. Only a Refreshed that says yes calls it off, so it does not matter
    // how this one goes wrong. The old token stays good meanwhile, and there is time for two or three.
    const pause = this.life * (0.05 + Math.random() * 0.05);
    this.arm(Math.max(pause, this.host.leastPauseMs));
    try {
      const token = await tokens.next();
      if (plans === this.plans) this.host.send(token);
    } catch (err) {
      // The next dial asks for itself, and a newer token than this answer may be in force by now.
      if (plans !== this.plans) return;
      if (isSignInRefused(err)) return this.host.refuse(err);
      this.host.failed(err);
    }
  }
}
