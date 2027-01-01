"""``aether.room(…)``: act in a room without joining it. Each call is one request."""

import asyncio
import base64
import uuid
from collections.abc import Awaitable, Callable, Mapping
from threading import Lock
from time import monotonic
from typing import Any, Protocol

from ._errors import AetherError
from ._secret import Token
from ._tokens import service_token

# A new token is fetched this long before the old one ends, in seconds, while there is time to go on
# with the old one if that fails. With less left than LEAST it could end on the way.
AHEAD = 60.0
LEAST = 5.0
# With asyncio, hundreds of calls can start at the same moment, as in muting a whole school. More at
# once do not get done sooner: httpx needs its time for each, and they would only run out of theirs.
# So this many go out, and the rest wait for their turn: up to TURN seconds, because nothing waits
# for ever.
AT_ONCE = 20
TURN = 10.0
# What an event may have, in bytes. Aether hangs up on a request that is far bigger, and that would
# look as if it were down.
MAX_VALUE = 64 * 1024

Event = dict[str, object]


class Post(Protocol):
    """What :class:`Aether` sends a request with."""

    def __call__(
        self, path: str, body: Mapping[str, object], token: Token | None = None, /
    ) -> dict[str, Any]: ...


class AsyncPost(Protocol):
    """What :class:`AsyncAether` sends a request with."""

    def __call__(
        self, path: str, body: Mapping[str, object], token: Token | None = None, /
    ) -> Awaitable[dict[str, Any]]: ...


class _OwnToken:
    """The backend's own token, which all calls share. The secret is sent only to get one."""

    def __init__(self) -> None:
        self._token: Token | None = None
        self._ends = 0.0
        self._ahead = 0.0
        self._failed: tuple[float, AetherError] | None = None

    def failed(self, err: AetherError) -> None:
        """Nobody gets a new one just now: whoever waited for this try need not make their own."""
        self._failed = monotonic(), _copy(err)  # not itself: it holds on to where it was raised

    def failed_since(self, began: float) -> AetherError | None:
        """Return why the last try failed, if it did after this moment."""
        if not self._failed or self._failed[0] < began:
            return None
        return _copy(self._failed[1])

    def usable(self) -> Token | None:
        """Return the token, if it lasts long enough for a call."""
        return self._token if self._left() > min(LEAST, self._ahead) else None

    def fresh(self) -> Token | None:
        """Return the token, if it is not yet time for the next one."""
        return self._token if self._left() > self._ahead else None

    def _left(self) -> float:
        return self._ends - monotonic()

    def take(self, answer: dict[str, Any], asked: float) -> Token:
        token, lasts = service_token(answer)
        # Its time runs from before the answer, never from after it.
        self._token, self._ends, self._ahead = token, asked + lasts, min(AHEAD, lasts / 5)
        return token

    def refused(self, token: Token) -> None:
        """Aether did not take it. Another call may have got a new one since."""
        if token is self._token:
            self._ends = 0.0


def _copy(err: AetherError) -> AetherError:
    return AetherError(err.code, str(err), retryable=err.retryable)


_SERVICE_TOKEN = "/v1/service-token"
_COMMIT = "/v1/commit"


class Calls:
    """The calls into all rooms of one :class:`Aether`."""

    def __init__(self, post: Post) -> None:
        self._post = post
        self._own = _OwnToken()
        self._asking = Lock()

    def commit(self, room_id: str, event: Event, key: str | None) -> None:
        call = _call(room_id, event, key)
        for last in (False, True):
            token = self._token()
            try:
                return _written(self._post(_COMMIT, call, token))
            except AetherError as err:
                _unless_refused(err, last=last)
            self._own.refused(token)
        raise AssertionError  # the second try returned or raised

    def _token(self) -> Token:
        if token := self._own.fresh():
            return token
        # One asks. The others go on with the old one while they can, or else wait for it.
        usable, began = self._own.usable(), monotonic()
        if not self._asking.acquire(blocking=usable is None):
            assert usable
            return usable
        try:
            if token := self._own.fresh():
                return token
            if err := self._own.failed_since(began):
                raise err
            asked = monotonic()
            try:
                return self._own.take(self._post(_SERVICE_TOKEN, {}), asked)
            except AetherError as err:
                self._own.failed(err)
                if token := self._own.usable():
                    return token
                raise
        finally:
            self._asking.release()


class AsyncCalls:
    """The calls into all rooms of one :class:`AsyncAether`."""

    def __init__(self, post: AsyncPost) -> None:
        self._post = post
        self._own = _OwnToken()
        self._asking = asyncio.Lock()
        self._turns = asyncio.Semaphore(AT_ONCE)

    async def commit(self, room_id: str, event: Event, key: str | None) -> None:
        call, began = _call(room_id, event, key), monotonic()
        try:
            async with asyncio.timeout(TURN):
                await self._turns.acquire()
        except TimeoutError:
            message = f"waited {TURN:.0f} seconds behind other calls that Aether did not answer"
            raise AetherError("UNAVAILABLE", message, retryable=True) from None
        try:
            await self._commit(call, began)
        finally:
            self._turns.release()

    async def _commit(self, call: dict[str, object], began: float) -> None:
        for last in (False, True):
            token = await self._token(began)
            try:
                return _written(await self._post(_COMMIT, call, token))
            except AetherError as err:
                _unless_refused(err, last=last)
            self._own.refused(token)
        raise AssertionError  # the second try returned or raised

    async def _token(self, began: float) -> Token:
        if token := self._own.fresh():
            return token
        # One asks. The others go on with the old one while they can, or else wait for it.
        if self._asking.locked() and (token := self._own.usable()):
            return token
        async with self._asking:
            if token := self._own.fresh():
                return token
            if err := self._own.failed_since(began):
                raise err
            asked = monotonic()
            try:
                return self._own.take(await self._post(_SERVICE_TOKEN, {}), asked)
            except AetherError as err:
                self._own.failed(err)
                if token := self._own.usable():
                    return token
                raise


def _call(room_id: str, event: Event, key: str | None) -> dict[str, object]:
    if key is not None and (not isinstance(key, str) or not key):
        raise _invalid("idempotency_key must be a text, or left out")
    return {"roomId": room_id, "event": event, "idempotencyKey": key or str(uuid.uuid4())}


def _written(answer: dict[str, Any]) -> None:
    if not isinstance(answer.get("repeated"), bool):
        message = "the answer is not one of Aether's: check url"
        raise AetherError("UNEXPECTED_ANSWER", message)


def _unless_refused(err: AetherError, *, last: bool) -> None:
    """Raise the error, unless a new token helps.

    It does when the key that signed the old one is gone, or when that ended sooner than this clock
    says.
    """
    if err.code != "TOKEN_REFUSED":
        raise err
    if last:  # for a minute, while only some servers know of a change of keys
        message = "Aether refused a token that it had just made"
        raise AetherError("UNAVAILABLE", message, retryable=True) from None


class Room:
    """A room, for a backend that is not in it.

    Each call is one request, and is done once the room has it for good: everybody in the room sees
    it, and whoever joins later too. They all raise an :class:`AetherError`.

    ``idempotency_key`` makes a repeat count once: calls of your backend with the same key, for the
    same room, are one call, also from two copies of your backend, or after one was started again.
    Name what it is for, such as ``f"start-{lesson_id}"``. It goes by the key alone: with another
    slide, the same key still does nothing. Without one, every call counts. What the package itself
    tries again counts once in any case.
    """

    def __init__(self, room_id: str, commit: Callable[[str, Event, str | None], None]) -> None:
        self._room_id = room_id
        self._commit = commit

    def set_slide(
        self, *, deck_id: str, slide_index: int, idempotency_key: str | None = None
    ) -> None:
        """Turn the room to a slide. ``slide_index`` counts from 0."""
        self._commit(self._room_id, _slide(deck_id, slide_index), idempotency_key)

    def set_muted(
        self, participant_id: str, muted: bool, *, idempotency_key: str | None = None
    ) -> None:
        """Mute somebody, or let them speak again."""
        self._commit(self._room_id, _muted(participant_id, muted), idempotency_key)

    def set_hand(
        self, participant_id: str, raised: bool, *, idempotency_key: str | None = None
    ) -> None:
        """Raise somebody's hand, or lower it."""
        self._commit(self._room_id, _hand(participant_id, raised), idempotency_key)

    def remove_participant(
        self, participant_id: str, *, idempotency_key: str | None = None
    ) -> None:
        """Take somebody out of the room.

        Their connections are closed, and the room refuses them from then on, whatever token they
        have. Their app gets a ``RemovedError``. Stop making tokens for them as well, or they can
        still enter other rooms.
        """
        self._commit(self._room_id, _removal(participant_id, True), idempotency_key)

    def readmit_participant(
        self, participant_id: str, *, idempotency_key: str | None = None
    ) -> None:
        """Let somebody back in who was removed. Their app has to open the room again."""
        self._commit(self._room_id, _removal(participant_id, False), idempotency_key)

    def set_value(
        self, key: str, value: str | bytes, *, idempotency_key: str | None = None
    ) -> None:
        """Set a value of your own, which all in the room can read. A text is stored as UTF-8."""
        self._commit(self._room_id, _value(key, value), idempotency_key)


class AsyncRoom:
    """A room, for a backend that is not in it. The same as :class:`Room`, for asyncio.

    Calls that are under way at the same time may arrive in either order: ``await`` the first if it
    matters.
    """

    def __init__(
        self, room_id: str, commit: Callable[[str, Event, str | None], Awaitable[None]]
    ) -> None:
        self._room_id = room_id
        self._commit = commit

    async def set_slide(
        self, *, deck_id: str, slide_index: int, idempotency_key: str | None = None
    ) -> None:
        """Turn the room to a slide. ``slide_index`` counts from 0."""
        await self._commit(self._room_id, _slide(deck_id, slide_index), idempotency_key)

    async def set_muted(
        self, participant_id: str, muted: bool, *, idempotency_key: str | None = None
    ) -> None:
        """Mute somebody, or let them speak again."""
        await self._commit(self._room_id, _muted(participant_id, muted), idempotency_key)

    async def set_hand(
        self, participant_id: str, raised: bool, *, idempotency_key: str | None = None
    ) -> None:
        """Raise somebody's hand, or lower it."""
        await self._commit(self._room_id, _hand(participant_id, raised), idempotency_key)

    async def remove_participant(
        self, participant_id: str, *, idempotency_key: str | None = None
    ) -> None:
        """Take somebody out of the room. See :meth:`Room.remove_participant`."""
        await self._commit(self._room_id, _removal(participant_id, True), idempotency_key)

    async def readmit_participant(
        self, participant_id: str, *, idempotency_key: str | None = None
    ) -> None:
        """Let somebody back in who was removed. Their app has to open the room again."""
        await self._commit(self._room_id, _removal(participant_id, False), idempotency_key)

    async def set_value(
        self, key: str, value: str | bytes, *, idempotency_key: str | None = None
    ) -> None:
        """Set a value of your own, which all in the room can read. A text is stored as UTF-8."""
        await self._commit(self._room_id, _value(key, value), idempotency_key)


# Aether takes a field that is not there for its zero value: the wrong slide, and no error. So what
# goes in is looked at here.


def _slide(deck_id: str, slide_index: int) -> Event:
    if not isinstance(deck_id, str):
        raise _invalid("deck_id must be a text")
    if type(slide_index) is not int or not 0 <= slide_index < 2**32:
        raise _invalid("slide_index must be a whole number from 0 up")
    return {"slideSet": {"deckId": deck_id, "slideIndex": slide_index}}


def _muted(participant_id: str, muted: bool) -> Event:
    return {"muteSet": {"participantId": _person(participant_id), "muted": _flag(muted)}}


def _hand(participant_id: str, raised: bool) -> Event:
    return {"handRaise": {"participantId": _person(participant_id), "raised": _flag(raised)}}


def _removal(participant_id: str, removed: bool) -> Event:
    return {"removalSet": {"participantId": _person(participant_id), "removed": removed}}


def _value(key: str, value: str | bytes) -> Event:
    if not isinstance(key, str) or not key:
        raise _invalid("key must be a text")
    try:
        data = value.encode() if isinstance(value, str) else memoryview(value).tobytes()
    except (TypeError, UnicodeEncodeError):
        raise _invalid("value must be a text or bytes") from None
    if len(data) > MAX_VALUE:
        raise _invalid(f"value has {len(data)} bytes, and {MAX_VALUE} is the limit")
    return {"kvSet": {"key": key, "value": base64.b64encode(data).decode()}}


def _person(participant_id: str) -> str:
    if not isinstance(participant_id, str) or not participant_id:
        raise _invalid("participant_id is missing")
    return participant_id


def _flag(value: bool) -> bool:
    if not isinstance(value, bool):
        raise _invalid("it takes True or False")
    return value


def _invalid(message: str) -> AetherError:
    return AetherError("INVALID_REQUEST", message)
