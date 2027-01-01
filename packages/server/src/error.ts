/**
 * What went wrong, for a program to act on. These never change their meaning; new ones may come.
 *
 * - `SECRET_REFUSED`: Aether does not know this secret, or no longer. Put the current one in the settings.
 * - `NOT_ALLOWED`: this secret may not ask for that role, one of those rooms, or that long a token. For a call
 *   into a room, it has to allow the role `admin`, and that room.
 * - `INVALID_REQUEST`: this can never work, such as an empty user id.
 * - `INVALID_OPTIONS`: `new Aether()` got something it cannot use, or runs where it must not.
 * - `UNAVAILABLE`: Aether could not be reached, or cannot answer now. Try again later.
 * - `UNEXPECTED_ANSWER`: something answered that is not Aether. Look at `url`.
 */
export type AetherErrorCode =
  | 'SECRET_REFUSED'
  | 'NOT_ALLOWED'
  | 'INVALID_REQUEST'
  | 'INVALID_OPTIONS'
  | 'UNAVAILABLE'
  | 'UNEXPECTED_ANSWER'
  | (string & {}); // one that a newer server knows and this version does not

/** Every error of this package. It never has the secret in it. */
export class AetherError extends Error {
  /** For a program. The `message` is for people, and may change. */
  readonly code: AetherErrorCode;
  /** Whether the same call may work later. If not, something has to change first. */
  readonly retryable: boolean;

  constructor(
    code: AetherErrorCode,
    message: string,
    { retryable = false }: { retryable?: boolean } = {},
  ) {
    super(message); // never with a `cause`: that would be printed too, and can hold anything
    this.name = 'AetherError';
    this.code = code;
    this.retryable = retryable;
  }
}

export const invalid = (message: string): AetherError =>
  new AetherError('INVALID_REQUEST', message);
