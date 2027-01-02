"""The program around the live rooms: asyncio's clock and tasks, and a WebSocket.

It is imported when the first room is joined, so a backend that only signs people in does not load a
WebSocket library.
"""

import asyncio
import logging
import random
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

import httpx
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from ._errors import AetherError
from ._secret import Token, without_tokens
from ._session import Link, NewToken, Timer

# How long we wait for the other side to say goodbye too.
GOODBYE = 1.0


def _silent() -> logging.Logger:
    """Return a logger of nobody's. The library's own writes our token to its debug log."""
    logger = logging.Logger("aether-rt")
    logger.disabled = True
    return logger


class _Connect(connect):
    def process_redirect(self, exc: Exception) -> Exception | str:
        """Follow none: it would send the token to wherever it points."""
        return exc


def _connect(url: str, token: Token) -> _Connect:
    tls: dict[str, Any] = {}
    if url.startswith("wss:"):  # the same certificates as for the calls
        tls["ssl"] = httpx.create_ssl_context()
    return _Connect(
        url,
        additional_headers={"Authorization": f"Bearer {token.reveal()}"},
        compression=None,  # all of it is small, and in the same building
        logger=_silent(),
        proxy=None,  # one from the environment would get the token
        open_timeout=None,  # the link does all of these itself
        ping_interval=None,
        close_timeout=GOODBYE,
        max_size=None,  # a room's state can be big
        **tls,
    )


class _Socket:
    """One WebSocket, from the dial to the end."""

    def __init__(self, world: "Asyncio", token: Token, link: Link) -> None:
        self._out: asyncio.Queue[bytes] = asyncio.Queue()
        self._over = False
        self._connection: ClientConnection | None = None
        self._world = world
        self._task = world.start(self._run(world.url, token, link))

    def send(self, data: bytes) -> None:
        self._out.put_nowait(data)

    def close(self) -> None:
        self._over = True
        if self._connection:
            self._world.start(self._connection.close())
        else:
            self._task.cancel()

    async def _run(self, url: str, token: Token, link: Link) -> None:
        try:
            connection = await _connect(url, token)
        except Exception as err:  # whatever it is, there is no connection
            why = without_tokens(f"{type(err).__name__}: {err}".removesuffix(": "))
            if not self._over:
                link.closed(1006, f"could not open a WebSocket to Aether: {why}")
            return
        self._connection = connection
        link.opened()
        writing = asyncio.create_task(self._write(connection))
        try:
            async for data in connection:
                if self._over:
                    break
                if isinstance(data, bytes):
                    link.received(data)
        except ConnectionClosed:
            pass
        finally:
            writing.cancel()
        if not self._over:
            link.closed(connection.close_code or 1006)

    async def _write(self, connection: ClientConnection) -> None:
        try:
            while True:
                await connection.send(await self._out.get())
        except ConnectionClosed:
            pass  # the one who reads says so


class Asyncio:
    """What :class:`aether_rt._session.World` asks for, with asyncio."""

    def __init__(self, url: str, new_token: Callable[[], Awaitable[NewToken]]) -> None:
        self.url = url
        self._new_token = new_token
        self._loop = asyncio.get_running_loop()
        self._tasks: set[asyncio.Task[Any]] = set()  # asyncio itself forgets them

    def start(self, work: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = self._loop.create_task(work, name="aether-rt")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def now(self) -> float:
        return self._loop.time()

    def later(self, seconds: float, then: Callable[[], None]) -> Timer:
        return self._loop.call_later(seconds, then)

    def chance(self) -> float:
        return random.random()

    def nonce(self) -> str:
        return str(uuid.uuid4())

    def dial(self, token: Token, link: Link) -> _Socket:
        return _Socket(self, token, link)

    def ask(self, then: Callable[[NewToken | AetherError], None]) -> None:
        async def get() -> None:
            try:
                new = await self._new_token()
            except AetherError as err:
                then(AetherError(err.code, str(err), retryable=err.retryable))
            else:
                then(new)

        self.start(get())

    async def finished(self) -> None:
        """Wait until every connection that was closed is."""
        while self._tasks:
            await asyncio.wait(self._tasks, timeout=2 * GOODBYE)
            for task in self._tasks:
                task.cancel()
