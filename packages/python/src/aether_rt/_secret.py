"""A backend's secret and its token, in wrappers that do not show them."""

import re
import zlib

from ._errors import AetherError

_FORM = re.compile(r"aether_sk_[0-9A-Za-z]{49}", re.ASCII)
_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_CHECK_LENGTH = 6


class Secret:
    """Holds the secret so that printing it, or an object with it, does not show it."""

    __slots__ = ("_value",)

    def __init__(self, value: str | None) -> None:
        if not value:
            raise AetherError("INVALID_OPTIONS", "secret is missing")
        # Found when the server starts, not at the first user.
        if not _FORM.fullmatch(value) or checksum(value[:-_CHECK_LENGTH]) != value[-_CHECK_LENGTH:]:
            message = (
                "secret is not one of Aether's (aether_sk_ and 49 characters), "
                "or it has a mistake in it"
            )
            raise AetherError("INVALID_OPTIONS", message)
        self._value = value

    def reveal(self) -> str:
        """Return the secret itself, for the one header that it goes into."""
        return self._value

    def __repr__(self) -> str:
        return "Secret(aether_sk_…)"


class Token:
    """Holds the backend's own token in the same way."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        """Return the token itself, for the one header that it goes into."""
        return self._value

    def __repr__(self) -> str:
        return "Token(eyJ…)"


def without_tokens(text: str) -> str:
    """Take out any token, and any secret. Not for whole answers: one of them brings the token."""
    return re.sub(r"eyJ[\w-]*(\.[\w-]*){0,2}", "eyJ…", without_secrets(text), flags=re.ASCII)


def without_secrets(text: str) -> str:
    """Take out any secret, also one that is cut short, of a text that came from elsewhere."""
    return re.sub(r"aether_sk_\w*", "aether_sk_…", text, flags=re.ASCII | re.IGNORECASE)


def checksum(text: str) -> str:
    """Return the CRC-32 of the text in base 62: what ``aether-node new-secret`` ends each with."""
    rest = zlib.crc32(text.encode())
    digits = ""
    for _ in range(_CHECK_LENGTH):
        rest, digit = divmod(rest, 62)
        digits = _BASE62[digit] + digits
    return digits
