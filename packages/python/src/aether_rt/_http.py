"""Calls to Aether with this backend's secret: what both clients have in common."""

import json
import random
import re
from collections.abc import Generator, Mapping
from http import HTTPStatus
from http.cookiejar import CookieJar, DefaultCookiePolicy
from time import monotonic
from typing import Any

import httpx

from ._errors import AetherError
from ._secret import Secret, Token, without_secrets, without_tokens

# One try may take this long, in seconds. An answer takes a few milliseconds, so by then it is not
# coming. httpx counts each of its steps by itself, so the clients look at the whole.
TRY = 2.0
# The second try waits this long, at random.
_PAUSE = (0.05, 0.5)
# Time alone brings back one second try in so many seconds: at most so many more calls in an outage.
_TRY_BACK = 20.0
# As many connections as there are calls: whoever waits here is a user who waits to get in.
_LIMITS = httpx.Limits(max_connections=None, max_keepalive_connections=100)
# What Aether's own codes look like. Something in between may have a "code" too.
_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}", re.ASCII)

Answer = dict[str, Any]


class _Transport(httpx.HTTPTransport):
    """Like the default one, with two differences.

    httpx logs the words beside a status, and they may repeat our header. And since this is not its
    own transport, it does not look for a proxy in the environment, which would get the secret.
    """

    def __init__(self) -> None:
        super().__init__(limits=_LIMITS)

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        return _without_words(super().handle_request(request))


class _AsyncTransport(httpx.AsyncHTTPTransport):
    """The same for asyncio."""

    def __init__(self) -> None:
        super().__init__(limits=_LIMITS)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return _without_words(await super().handle_async_request(request))


def _without_words(response: httpx.Response) -> httpx.Response:
    response.extensions.pop("reason_phrase", None)
    return response


def http() -> httpx.Client:
    return httpx.Client(timeout=TRY, transport=_Transport(), cookies=_no_cookies())


def async_http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=TRY, transport=_AsyncTransport(), cookies=_no_cookies())


def _no_cookies() -> CookieJar:
    # That of a load balancer would tie every call to one server.
    return CookieJar(DefaultCookiePolicy(allowed_domains=[]))


class _Tries:
    """Whether a second try is worth it.

    One helps when a server just went away, as in every deploy. While all of Aether is down it would
    only double the calls, at the moment when every app asks its backend again and again: so
    failures use up the tries, and only answers bring them back, or time, for a backend that has
    little to ask.
    """

    def __init__(self) -> None:
        self._left = 10.0
        self._at = monotonic()

    def _add(self, tries: float) -> None:
        now = monotonic()
        self._left = max(0.0, min(10.0, self._left + (now - self._at) / _TRY_BACK) + tries)
        self._at = now

    def answered(self) -> None:
        self._add(0.1)

    def failed(self) -> bool:
        """Count a failure, and say if it may be tried again."""
        self._add(-1.0)
        return self._left > 5


class _Bearer(httpx.Auth):
    """Puts the secret, or the token, into the request at the last moment.

    As an ordinary header it would be a local variable of half a dozen functions, and a crash report
    that collects those would have it.
    """

    def __init__(self, secret: Secret | Token) -> None:
        self._secret = secret

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["Authorization"] = f"Bearer {self._secret.reveal()}"
        try:
            yield request
        finally:
            del request.headers["Authorization"]


class _Calls:
    """Everything about a call but the waiting."""

    def __init__(self, url: str, secret: Secret) -> None:
        self._url = url
        self._auth = _Bearer(secret)
        self._tries = _Tries()

    def _request(
        self, path: str, body: Mapping[str, object], token: Token | None
    ) -> dict[str, Any]:
        try:
            content = json.dumps(body)
        except (TypeError, ValueError) as err:
            message = f"the request has something in it that JSON has not: {err}"
            raise AetherError("INVALID_REQUEST", message) from None
        return {
            "url": self._url + path,
            "content": content,
            "headers": {"Content-Type": "application/json"},
            "auth": _Bearer(token) if token else self._auth,
            # Following a redirect would send the secret to wherever it points.
            "follow_redirects": False,
        }

    def _pause(self, err: AetherError, *, second: bool) -> float:
        """Return how long to wait before the second try, or raise the error if there is none."""
        again = err.retryable and self._tries.failed()
        if second or not again:
            raise err
        return random.uniform(*_PAUSE)

    def _unreachable(self, err: httpx.RequestError | TimeoutError) -> AetherError:
        # Only its text, and cleaned: it can quote what came back, and has the whole request.
        why = without_tokens(f"{type(err).__name__}: {err}".removesuffix(": "))
        return AetherError("UNAVAILABLE", f"could not reach Aether: {why}", retryable=True)

    def _read(self, response: httpx.Response) -> Answer:
        # Whatever answered was sent the secret or the token, so make sure that it is not in what it
        # says. Only a good answer may have a token: the one that was asked for.
        status = response.status_code
        clean = without_secrets if status == HTTPStatus.OK else without_tokens
        # JSON is UTF-8, whatever the answer says of itself.
        answer = _json_object(clean(response.content.decode("utf-8", "replace")))
        if status == HTTPStatus.OK and answer is not None:
            self._tries.answered()
            return answer
        # 502 to 504 and 429 come from something in between, mostly as a page of HTML.
        if status >= HTTPStatus.INTERNAL_SERVER_ERROR or status == HTTPStatus.TOO_MANY_REQUESTS:
            message = _message(answer, f"Aether answered {status}")
            raise AetherError("UNAVAILABLE", message, retryable=True)
        code = (answer or {}).get("code")
        if isinstance(code, str) and _CODE.fullmatch(code):
            raise AetherError(code, _message(answer, code))
        message = (
            f"got {status} from something that is not Aether's address for backends, "
            "or too old for this: check url"
        )
        raise AetherError("UNEXPECTED_ANSWER", message)


def _message(answer: Answer | None, otherwise: str) -> str:
    said = (answer or {}).get("message")
    return said[:500] if isinstance(said, str) else otherwise


def _json_object(text: str) -> Answer | None:
    try:
        value = json.loads(text)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None
