"""The two clients. They do the same; one is for asyncio, the other for plain code."""

import asyncio
import sys
import time
from collections.abc import Callable, Mapping
from queue import Empty, SimpleQueue
from threading import Thread
from types import TracebackType
from typing import TYPE_CHECKING, Self
from urllib.parse import urlsplit

import httpx

from ._errors import AetherError
from ._http import TRY, Answer, _Calls, async_http, http
from ._live import LiveRoom, LiveRooms, join
from ._rooms import AsyncCalls, AsyncRoom, Calls, Room
from ._secret import Secret, Token
from ._tokens import AsyncTokens, Tokens

if TYPE_CHECKING:
    from ._socket import Asyncio


class AsyncAether(_Calls):
    """Aether, for a backend on asyncio. Make one when the server starts, for every request.

    >>> aether = AsyncAether(os.environ["AETHER_URL"], secret=os.environ["AETHER_SECRET"])

    :param url: where Aether answers backends, such as ``https://aether.internal.example.com``.
        It is not the address that apps connect to.
    :param secret: the secret of this backend, ``aether_sk_…``. Keep it in your server's settings.

    Close it with :meth:`aclose`, or use ``async with``. It belongs to the event loop that it is
    first used in. Where each request has a loop of its own, as under WSGI, take :class:`Aether`.
    """

    def __init__(self, url: str | None, *, secret: str | None) -> None:
        options = _options(url, secret)
        del url, secret  # a crash report may collect what is still here
        if isinstance(options, AetherError):
            raise options
        super().__init__(*options)
        self._http = async_http()
        self.tokens = AsyncTokens(self._post)
        self._rooms = AsyncCalls(self._post)
        self._live: tuple[LiveRooms, Asyncio] | None = None  # once somebody joins
        self._closed = False

    def room(self, room_id: str) -> AsyncRoom:
        """Return a room to act in, without joining it or after you ``join()``.

        This asks nobody yet. Your secret must allow the role ``admin``.

        >>> await aether.room("maths-7b").set_slide(deck_id="algebra-1", slide_index=0)
        """
        return AsyncRoom(room_id, self._rooms.commit, self._join)

    async def _join(self, room_id: str, signals: bool) -> LiveRoom:
        if self._closed:
            raise RuntimeError("the client has been closed")
        if not self._live:
            from ._socket import Asyncio  # with the WebSocket library, which not everybody needs

            world = Asyncio(f"ws{self._url.removeprefix('http')}/v1/ws", self._rooms.new_token)
            self._live = LiveRooms(world), world
        return await join(self._live[0], room_id, signals=signals)

    async def _post(
        self, path: str, body: Mapping[str, object], token: Token | None = None, /
    ) -> Answer:
        second = False
        while True:
            try:
                return await self._once(path, body, token)
            except AetherError as err:
                pause = self._pause(err, second=second)
            second = True
            await asyncio.sleep(pause)

    async def _once(self, path: str, body: Mapping[str, object], token: Token | None) -> Answer:
        request = self._request(path, body, token)
        try:
            async with asyncio.timeout(TRY):
                response = await self._http.post(**request)
        except (httpx.RequestError, TimeoutError) as err:
            failed = self._unreachable(err)
        except asyncio.CancelledError as err:
            # The steps it was in have the header among their variables.
            raise err.with_traceback(None)  # noqa: B904
        else:
            return self._read(response)
        raise failed  # out here, so that it does not lead to what httpx raised

    async def aclose(self) -> None:
        """Leave all rooms, and close its connections."""
        self._closed = True
        if self._live:
            rooms, world = self._live
            rooms.leave_all()
            await world.finished()
        await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        err: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        await self.aclose()


class Aether(_Calls):
    """Aether, for a backend without asyncio. The same as :class:`AsyncAether`, but it waits.

    One may be used by many threads. Close it with :meth:`close`, or use ``with``.
    """

    def __init__(self, url: str | None, *, secret: str | None) -> None:
        options = _options(url, secret)
        del url, secret  # a crash report may collect what is still here
        if isinstance(options, AetherError):
            raise options
        super().__init__(*options)
        self._http = http()
        self.tokens = Tokens(self._post)
        self._rooms = Calls(self._post)

    def room(self, room_id: str) -> Room:
        """Return a room to act in without joining it. This asks nobody yet.

        Your secret must allow the role ``admin``.

        >>> aether.room("maths-7b").set_slide(deck_id="algebra-1", slide_index=0)
        """
        return Room(room_id, self._rooms.commit)

    def _post(self, path: str, body: Mapping[str, object], token: Token | None = None, /) -> Answer:
        second = False
        while True:
            try:
                return self._once(path, body, token)
            except AetherError as err:
                pause = self._pause(err, second=second)
            second = True
            time.sleep(pause)

    def _once(self, path: str, body: Mapping[str, object], token: Token | None) -> Answer:
        request = self._request(path, body, token)
        try:
            response = _within(TRY, lambda: self._http.post(**request))
        except (httpx.RequestError, TimeoutError) as err:
            failed = self._unreachable(err)
        else:
            return self._read(response)
        raise failed  # out here, so that it does not lead to what httpx raised

    def close(self) -> None:
        """Close its connections."""
        self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        err: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.close()


def _within(seconds: float, call: Callable[[], httpx.Response]) -> httpx.Response:
    """Make the call in a thread of its own, and wait for it only this long.

    Nothing else ends a slow name lookup, or an answer that comes a byte at a time. A call that is
    given up goes on until httpx ends it, and does not keep the program from ending.
    """
    done: SimpleQueue[httpx.Response | BaseException] = SimpleQueue()

    def work() -> None:
        try:
            done.put(call())
        except BaseException as err:
            done.put(err)

    Thread(target=work, name="aether-rt", daemon=True).start()
    try:
        result = done.get(timeout=seconds)
    except Empty:
        raise TimeoutError from None
    if isinstance(result, BaseException):
        raise result
    return result


def _options(url: str | None, secret: str | None) -> tuple[str, Secret] | AetherError:
    """Return what is wrong instead of raising it: here the settings are still variables."""
    try:
        return _address(url), Secret(secret)
    except AetherError as err:
        return err.with_traceback(None)


def _address(url: str | None) -> str:
    if sys.platform == "emscripten":  # Pyodide
        message = (
            "aether-rt only runs on a server: in a browser, everybody could read the secret. "
            "Use @aether-rt/client there, and get its token from your backend."
        )
        raise AetherError("INVALID_OPTIONS", message)
    try:
        parts = urlsplit(url or "")
        httpx.URL(url or "")  # it looks at more, such as the port
    except (ValueError, httpx.InvalidURL):
        parts = urlsplit("")
    if parts.scheme not in ("http", "https") or not parts.hostname:
        # Without repeating it: somebody may have mixed up the two settings.
        raise AetherError(
            "INVALID_OPTIONS", "url must be the http(s) address where Aether answers backends"
        )
    if "@" in parts.netloc or parts.query or parts.fragment:
        raise AetherError("INVALID_OPTIONS", "url must be an address alone: no user, ? or #")
    return f"{parts.scheme}://{parts.netloc}{parts.path}".rstrip("/")
