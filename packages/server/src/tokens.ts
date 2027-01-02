import { AetherError } from './error.js';
import type { Http } from './http.js';

/** What somebody may do in a room. `tutor` is who the wire format calls a teacher. */
export type Role = 'student' | 'tutor' | 'admin';

/** A length of time in seconds, minutes or hours: `'90s'`, `'15m'`, `'1h'`. */
export type Ttl = `${number}${'s' | 'm' | 'h'}`;

export interface TokenRequest {
  /** Your own id of the user, always the same one for the same person. Up to 256 bytes. */
  participantId: string;
  /** What others in the room see. */
  name?: string | undefined;
  role: Role;
  /** The ids of the rooms it opens, up to 50. An admin can have `['*']`, every room. */
  rooms: readonly string[];
  /**
   * How long it lasts: 10 seconds or more, up to what your secret allows. A quarter of an hour if you
   * leave it out, or less if your secret allows less. Aether ends each up to a tenth early, at random.
   */
  ttl?: Ttl | undefined;
}

/** What `getToken` of the app's client takes as its answer. */
export interface SignInToken {
  token: string;
  /** How long it lasts from now on. */
  expiresInSeconds: number;
}

export interface Tokens {
  /**
   * A token that lets one user into these rooms. Check first that this user may be there: Aether does
   * not know your classes.
   *
   * It fails with an {@link AetherError}. Then answer your app with an error, not with an empty token
   * or `null`, which means "signed out": on an error, the app goes on trying by itself.
   */
  create(request: TokenRequest): Promise<SignInToken>;
}

export async function createToken(http: Http, request: TokenRequest): Promise<SignInToken> {
  const { participantId, name, role, rooms, ttl } = request;
  const ttlSeconds = ttl === undefined ? undefined : seconds(ttl);
  return signInToken(
    await http.post('/v1/token', { participantId, name, role, rooms, ttlSeconds }),
  );
}

/** A token for the backend itself: an admin in all the rooms of its secret. */
export async function createServiceToken(http: Http): Promise<SignInToken> {
  return signInToken(await http.post('/v1/service-token', {}));
}

function signInToken({ token, expiresInSeconds }: Record<string, unknown>): SignInToken {
  if (typeof token !== 'string' || token === '' || typeof expiresInSeconds !== 'number')
    throw new AetherError(
      'UNEXPECTED_ANSWER',
      'the answer has no token in it: check that url is Aether’s address for backends',
    );
  return { token, expiresInSeconds };
}

const UNITS = { s: 1, m: 60, h: 3600 };

function seconds(ttl: Ttl): number {
  const [, count, unit] = /^(\d{1,9})([smh])$/.exec(ttl) ?? [];
  if (!count || !unit)
    throw new AetherError('INVALID_REQUEST', "ttl must be a length like '90s', '15m' or '1h'");
  return Number(count) * UNITS[unit as keyof typeof UNITS];
}
