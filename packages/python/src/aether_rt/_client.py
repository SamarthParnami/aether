"""The two clients. They do the same; one is for asyncio, the other for plain code."""

import asyncio
import sys
import time
from collections.abc import Mapping
from types import TracebackType
from typing import Self
from urllib.parse import urlsplit

import httpx

from ._errors import AetherError
from ._http import _LIMITS, _TIMEOUT, Answer, _Calls
from ._secret import Secret
from ._tokens import AsyncTokens, Tokens


class AsyncAether(_Calls):
    """Aether, for a backend on asyncio. Make one when the server starts, for every request.

    >>> aether = AsyncAether(os.environ["AETHER_URL"], secret=os.environ["AETHER_SECRET"])

    :param url: where Aether answers backends, such as ``https://aether.internal.example.com``.
        It is not the address that apps connect to.
    :param secret: the secret of this backend, ``aether_sk_…``. Keep it in your server's settings.

    Close it with :meth:`aclose`, or use ``async with``.
    """

    def __init__(self, url: str | None, *, secret: str | None) -> None:
        super().__init__(_address(url), Secret(secret))
        self._http = httpx.AsyncClient(timeout=_TIMEOUT, limits=_LIMITS)
        self.tokens = AsyncTokens(self._post)

    async def _post(self, path: str, body: Mapping[str, object]) -> Answer:
        second = False
        while True:
            try:
                return await self._once(path, body)
            except AetherError as err:
                pause = self._pause(err, second=second)
            second = True
            await asyncio.sleep(pause)

    async def _once(self, path: str, body: Mapping[str, object]) -> Answer:
        request = self._request(path, body)
        try:
            response = await self._http.post(**request)
        except httpx.RequestError as err:
            failed = self._unreachable(err)
        else:
            return self._read(response)
        raise failed  # out here, so that it does not lead to what httpx raised

    async def aclose(self) -> None:
        """Close its connections."""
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
        super().__init__(_address(url), Secret(secret))
        self._http = httpx.Client(timeout=_TIMEOUT, limits=_LIMITS)
        self.tokens = Tokens(self._post)

    def _post(self, path: str, body: Mapping[str, object]) -> Answer:
        second = False
        while True:
            try:
                return self._once(path, body)
            except AetherError as err:
                pause = self._pause(err, second=second)
            second = True
            time.sleep(pause)

    def _once(self, path: str, body: Mapping[str, object]) -> Answer:
        request = self._request(path, body)
        try:
            response = self._http.post(**request)
        except httpx.RequestError as err:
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


def _address(url: str | None) -> str:
    if sys.platform == "emscripten":  # Pyodide
        message = (
            "aether-rt only runs on a server: in a browser, everybody could read the secret. "
            "Use @aether-rt/client there, and get its token from your backend."
        )
        raise AetherError("INVALID_OPTIONS", message)
    try:
        parts = urlsplit(url or "")
    except ValueError:
        parts = urlsplit("")
    if parts.scheme not in ("http", "https") or not parts.hostname:
        # Without repeating it: somebody may have mixed up the two settings.
        raise AetherError(
            "INVALID_OPTIONS", "url must be the http(s) address where Aether answers backends"
        )
    if "@" in parts.netloc or parts.query or parts.fragment:
        raise AetherError("INVALID_OPTIONS", "url must be an address alone: no user, ? or #")
    return f"{parts.scheme}://{parts.netloc}{parts.path}".rstrip("/")
