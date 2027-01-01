"""The one error of this package."""

from typing import Literal, TypeAlias

AetherErrorCode: TypeAlias = (
    Literal[
        "SECRET_REFUSED",
        "NOT_ALLOWED",
        "INVALID_REQUEST",
        "INVALID_OPTIONS",
        "UNAVAILABLE",
        "UNEXPECTED_ANSWER",
    ]
    | str  # one that a newer server knows and this version does not
)
"""What went wrong, for a program to act on. These never change their meaning; new ones may come.

- ``SECRET_REFUSED``: Aether does not know this secret, or no longer. Put the current one in the
  settings.
- ``NOT_ALLOWED``: this secret may not ask for that role, one of those rooms, or that long a token.
  For a call into a room, it has to allow the role ``admin``, and that room.
- ``INVALID_REQUEST``: this can never work, such as an empty user id.
- ``INVALID_OPTIONS``: the client got something it cannot use, or runs where it must not.
- ``UNAVAILABLE``: Aether could not be reached, or cannot answer now. Try again later.
- ``UNEXPECTED_ANSWER``: something answered that is not Aether. Look at ``url``.
"""


class AetherError(Exception):
    """Every error of this package. It never has the secret in it.

    ``code`` is for a program. The message is for people, and may change. ``retryable`` says whether
    the same call may work later; if not, something has to change first.
    """

    def __init__(self, code: AetherErrorCode, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable

    def __reduce__(self) -> tuple[object, ...]:
        # A process pool pickles what its workers raise.
        return _rebuild, (self.code, str(self), self.retryable)


def _rebuild(code: str, message: str, retryable: bool) -> AetherError:
    return AetherError(code, message, retryable=retryable)
