"""``tokens.create``: a short-lived token that lets one user into a room."""

import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
from typing import Any, Literal, TypeAlias

from ._errors import AetherError
from ._secret import Token

if sys.version_info >= (3, 12):
    from typing import TypedDict
else:  # pydantic, and with it FastAPI, takes only this one there
    from typing_extensions import TypedDict

Role: TypeAlias = Literal["student", "tutor", "admin"]
"""What somebody may do in a room. ``tutor`` is who the wire format calls a teacher."""


class SignInToken(TypedDict):
    """What ``getToken`` of the app's client takes: return it from your endpoint as it is."""

    token: str
    expiresInSeconds: int


_PATH = "/v1/token"


class Tokens:
    """See :meth:`create`."""

    def __init__(self, post: Callable[[str, Mapping[str, object]], dict[str, Any]]) -> None:
        self._post = post

    def create(
        self,
        *,
        participant_id: str,
        role: Role,
        rooms: Sequence[str],
        name: str | None = None,
        ttl: timedelta | None = None,
    ) -> SignInToken:
        """Get a token that lets one user into these rooms.

        Check first that this user may be there: Aether does not know your classes.

        It raises an :class:`AetherError`. Then answer your app with an error, not with an empty
        token or ``null``, which means "signed out": on an error, the app goes on trying by itself.

        :param participant_id: your own id of the user, always the same one for the same person.
        :param role: ``student``, ``tutor`` or ``admin``.
        :param rooms: the ids of the rooms it opens, up to 50. An admin can have ``["*"]``, all.
        :param name: what others in the room see.
        :param ttl: how long it lasts: 10 seconds or more, up to what your secret allows. A quarter
            of an hour if you leave it out, or less if your secret allows less. Aether ends each
            token up to a tenth early, at random.
        """
        return _token(self._post(_PATH, _request(participant_id, name, role, rooms, ttl)))


class AsyncTokens:
    """See :meth:`create`."""

    def __init__(
        self, post: Callable[[str, Mapping[str, object]], Awaitable[dict[str, Any]]]
    ) -> None:
        self._post = post

    async def create(
        self,
        *,
        participant_id: str,
        role: Role,
        rooms: Sequence[str],
        name: str | None = None,
        ttl: timedelta | None = None,
    ) -> SignInToken:
        """Get a token that lets one user into these rooms. The same as :meth:`Tokens.create`."""
        return _token(await self._post(_PATH, _request(participant_id, name, role, rooms, ttl)))


def _request(
    participant_id: str,
    name: str | None,
    role: str,
    rooms: Sequence[str],
    ttl: timedelta | None,
) -> dict[str, object]:
    if isinstance(rooms, str) or not isinstance(rooms, Sequence):  # a str is a sequence of str, too
        raise AetherError("INVALID_REQUEST", 'rooms must be a list, such as ["maths-7b"]')
    request: dict[str, object] = {
        "participantId": participant_id,
        "role": role,
        "rooms": list(rooms),
    }
    if name is not None:
        request["name"] = name
    if ttl is not None:
        request["ttlSeconds"] = _seconds(ttl)
    return request


def _seconds(ttl: timedelta) -> int:
    if not isinstance(ttl, timedelta) or ttl % timedelta(seconds=1):
        raise AetherError("INVALID_REQUEST", "ttl must be a timedelta of whole seconds")
    return ttl // timedelta(seconds=1)


def _token(answer: dict[str, Any]) -> SignInToken:
    token, seconds = answer.get("token"), answer.get("expiresInSeconds")
    if not isinstance(token, str) or not token or type(seconds) is not int:
        message = "the answer has no token in it: check that url is Aether's address for backends"
        raise AetherError("UNEXPECTED_ANSWER", message)
    return {"token": token, "expiresInSeconds": seconds}


def service_token(answer: dict[str, Any]) -> tuple[Token, int]:
    """Return the backend's own token, and how many seconds it lasts."""
    return Token(_token(answer)["token"]), _token(answer)["expiresInSeconds"]
