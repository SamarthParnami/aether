import { AetherError } from './error.js';
import { Http } from './http.js';
import { Calls, type RoomCalls } from './rooms.js';
import { createToken, type Tokens } from './tokens.js';

export interface AetherOptions {
  /**
   * Where Aether answers backends: the address of its token listener, such as
   * `https://aether.internal.example.com`. It is not the one that apps connect to.
   */
  url: string | undefined;
  /**
   * The secret of this backend, `aether_sk_…`. Keep it in the settings of your server, never in code
   * that reaches a browser or a phone.
   */
  secret: string | undefined;
}

/**
 * Aether, for your backend. Make one when the server starts, and use it for every request.
 *
 * ```ts
 * const aether = new Aether({ url: process.env.AETHER_URL, secret: process.env.AETHER_SECRET });
 * ```
 */
export class Aether {
  readonly tokens: Tokens;
  readonly #calls: Calls;

  constructor(options: AetherOptions) {
    refuseOutsideAServer();
    // The secret goes in there and is no property of anything, so that printing this object, or an
    // error with it, does not show it.
    const url = address(options.url);
    const http = new Http(url, checkedSecret(options.secret));
    this.tokens = { create: (request) => createToken(http, request) };
    this.#calls = new Calls(url, http);
  }

  /**
   * A room to act in, without joining it or after you `join()`. This asks nobody yet. Your secret must allow
   * the role `admin`.
   *
   * ```ts
   * await aether.room('maths-7b').setSlide({ deckId: 'algebra-1', slideIndex: 0 });
   * ```
   */
  room(roomId: string): RoomCalls {
    return this.#calls.room(roomId);
  }
}

/** Whoever has the secret can sign in as anybody, so it must never be in an app that people install. */
function refuseOutsideAServer(): void {
  // Only a server runtime says so itself. A bundler's stand-in for `process` has no Node version, and a
  // test that pretends to be a browser still has one.
  const { process } = globalThis as { process?: { versions?: Record<string, string | undefined> } };
  const versions = process?.versions;
  if (versions?.node && !versions.electron && !versions.nw) return;
  throw new AetherError(
    'INVALID_OPTIONS',
    '@aether-rt/server needs a server with Node 22 or newer: in a browser or an app, everybody could read the ' +
      'secret. Use @aether-rt/client there, and get its token from your backend.',
  );
}

function address(url: string | undefined): string {
  let parsed: URL | undefined;
  try {
    parsed = new URL(url ?? '');
  } catch {
    // Said below, without repeating it: somebody may have mixed up the two settings.
  }
  if (!parsed || !/^https?:$/.test(parsed.protocol))
    throw new AetherError(
      'INVALID_OPTIONS',
      'url must be the http(s) address where Aether answers backends',
    );
  if (parsed.username || parsed.password || parsed.search || parsed.hash)
    throw new AetherError('INVALID_OPTIONS', 'url must be an address alone: no user, ? or #');
  return parsed.href.replace(/\/+$/, '');
}

const BASE62 = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';

/** Finds a secret that is missing, cut short or mistyped when the server starts, not at the first user. */
function checkedSecret(secret: string | undefined): string {
  if (!secret) throw new AetherError('INVALID_OPTIONS', 'secret is missing');
  if (
    !/^aether_sk_[0-9A-Za-z]{49}$/.test(secret) ||
    checksum(secret.slice(0, -6)) !== secret.slice(-6)
  )
    throw new AetherError(
      'INVALID_OPTIONS',
      'secret is not one of Aether’s (aether_sk_ and 49 characters), or it has a mistake in it',
    );
  return secret;
}

/** The CRC-32 (IEEE) of the text in base 62, as `aether-node new-secret` ends each secret with. */
export function checksum(text: string): string {
  let crc = ~0;
  for (let i = 0; i < text.length; i++) {
    crc ^= text.charCodeAt(i);
    for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ (crc & 1 ? 0xedb88320 : 0);
  }
  let rest = ~crc >>> 0;
  let out = '';
  for (let i = 0; i < 6; i++) {
    out = (BASE62[rest % 62] ?? '') + out;
    rest = Math.floor(rest / 62);
  }
  return out;
}
