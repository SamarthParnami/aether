import { AetherError } from './error.js';

/** How long one try may take. An answer takes a few milliseconds, so by then it is not coming. */
const TRY_MS = 2_000;
/** The second try waits this long, at random, up to half a second. */
const MIN_PAUSE_MS = 50;
const MAX_PAUSE_MS = 500;
/** Time alone brings back one try in this long, so at most so many more calls in an outage. */
const TRY_BACK_MS = 20_000;

/**
 * Whether a second try is worth it. One helps when a server just went away, as in every deploy. While
 * all of Aether is down it would only double the calls, at the moment when every app asks its backend
 * again and again: so failures use up the tries, and only answers bring them back, or time, for a
 * backend that has little to ask.
 */
class Tries {
  #left = 10;
  #at = performance.now();

  #add(tries: number): void {
    const now = performance.now();
    this.#left = Math.max(0, Math.min(10, this.#left + (now - this.#at) / TRY_BACK_MS) + tries);
    this.#at = now;
  }

  answered(): void {
    this.#add(0.1);
  }

  /** Counts a failure, and says if it may be tried again. */
  failed(): boolean {
    this.#add(-1);
    return this.#left > 5;
  }
}

/** Calls to Aether with this backend's secret, or with a token that it got for it. */
export class Http {
  readonly #url: string;
  readonly #secret: string;
  readonly #tries = new Tries();

  constructor(url: string, secret: string) {
    this.#url = url;
    this.#secret = secret;
  }

  /**
   * Posts JSON and returns the JSON that comes back. Only for calls that may safely happen twice. It
   * sends the secret, unless there is a token.
   */
  async post(path: string, request: object, token?: string): Promise<Record<string, unknown>> {
    const body = json(request);
    for (let second = false; ; second = true) {
      try {
        const answer = await this.#once(path, body, token ?? this.#secret);
        this.#tries.answered();
        return answer;
      } catch (err) {
        const again = err instanceof AetherError && err.retryable && this.#tries.failed();
        if (!again || second) throw err;
      }
      const pause = MIN_PAUSE_MS + Math.random() * (MAX_PAUSE_MS - MIN_PAUSE_MS);
      await new Promise((resolve) => setTimeout(resolve, pause));
    }
  }

  async #once(path: string, body: string, bearer: string): Promise<Record<string, unknown>> {
    let status: number;
    let text: string;
    try {
      const res = await fetch(this.#url + path, {
        method: 'POST',
        headers: { Authorization: `Bearer ${bearer}`, 'Content-Type': 'application/json' },
        body,
        // Following one would send the secret to wherever it points.
        redirect: 'manual',
        signal: AbortSignal.timeout(TRY_MS),
      });
      status = res.status;
      text = await res.text();
    } catch (err) {
      const why = withoutTokens(withoutSecrets(reasons(err).join(': ')));
      throw new AetherError('UNAVAILABLE', `could not reach Aether: ${why}`, { retryable: true });
    }
    // Whatever answered was sent the secret, so make sure that it is not in what it says.
    const answer = jsonObject(withoutSecrets(text));
    if (status === 200 && answer) return answer;
    // 502 to 504 and 429 come from something in between, mostly as a page of HTML.
    if (status >= 500 || status === 429)
      throw new AetherError('UNAVAILABLE', said(answer, `Aether answered ${status}`), {
        retryable: true,
      });
    // Aether's own codes look like this. Something in between may have a `code` too.
    if (answer && typeof answer.code === 'string' && /^[A-Z][A-Z0-9_]{0,63}$/.test(answer.code))
      throw new AetherError(answer.code, said(answer, answer.code));
    throw new AetherError(
      'UNEXPECTED_ANSWER',
      `got ${status} from something that is not Aether’s address for backends, or too old for this: check url`,
    );
  }
}

/**
 * What went wrong, from the outside in: `fetch failed`, and then why. Only the texts: the error itself can
 * hold everything that came back, and whatever answered may have sent our own request back.
 */
function reasons(err: unknown): string[] {
  if (!(err instanceof Error)) return [String(err)];
  const { code } = err as { code?: unknown };
  const own = err.message || (typeof code === 'string' ? code : err.name);
  return err.cause === undefined ? [own] : [own, ...reasons(err.cause)];
}

/** Any secret, also one that is cut short. */
const withoutSecrets = (text: string): string => text.replace(/aether_sk_\w*/gi, 'aether_sk_…');

/** Any token. Not for whole answers: one of them brings the token that was asked for. */
const withoutTokens = (text: string): string => text.replace(/eyJ[\w-]*(\.[\w-]*){0,2}/g, 'eyJ…');

const said = (answer: Record<string, unknown> | undefined, otherwise: string): string =>
  withoutTokens(typeof answer?.message === 'string' ? answer.message : otherwise).slice(0, 500);

function json(request: object): string {
  try {
    return JSON.stringify(request);
  } catch {
    throw new AetherError('INVALID_REQUEST', 'the request has something in it that JSON has not');
  }
}

function jsonObject(text: string): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}
