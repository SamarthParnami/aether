"""Calls to Aether with this backend's secret: what both clients have in common."""

import json
import random
import re
from collections.abc import Generator, Mapping
from http import HTTPStatus
from typing import Any

import httpx

from ._errors import AetherError
from ._secret import Secret, without_secrets

# One try may take this long. An answer takes a few milliseconds, so by then it is not coming.
_TIMEOUT = httpx.Timeout(2.0)
# The second try waits this long, at random, in seconds.
_PAUSE = (0.05, 0.5)
# As many connections as there are calls: whoever waits here is a user who waits to get in.
# What Aether's own codes look like. Something in between may have a "code" too.
_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}", re.ASCII)
_LIMITS = httpx.Limits(max_connections=None, max_keepalive_connections=100)

Answer = dict[str, Any]


class _Tries:
    """Whether a second try is worth it.

    One helps when a server just went away, as in every deploy. While all of Aether is down it would
    only double the calls, at the moment when every app asks its backend again and again: so
    failures use up the tries, and only answers bring them back.
    """

    def __init__(self) -> None:
        self._left = 10.0

    def answered(self) -> None:
        self._left = min(10.0, self._left + 0.1)

    def failed(self) -> bool:
        """Count a failure, and say if it may be tried again."""
        self._left = max(0.0, self._left - 1)
        return self._left > 5


class _Bearer(httpx.Auth):
    """Puts the secret into the request at the last moment.

    As an ordinary header it would be a local variable of half a dozen functions, and a crash report
    that collects those would have it.
    """

    def __init__(self, secret: Secret) -> None:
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

    def _request(self, path: str, body: Mapping[str, object]) -> dict[str, Any]:
        try:
            content = json.dumps(body)
        except (TypeError, ValueError) as err:
            message = f"the request has something in it that JSON has not: {err}"
            raise AetherError("INVALID_REQUEST", message) from None
        return {
            "url": self._url + path,
            "content": content,
            "headers": {"Content-Type": "application/json"},
            "auth": self._auth,
            # Following a redirect would send the secret to wherever it points.
            "follow_redirects": False,
        }

    def _pause(self, err: AetherError, *, second: bool) -> float:
        """Return how long to wait before the second try, or raise the error if there is none."""
        again = err.retryable and self._tries.failed()
        if second or not again:
            raise err
        return random.uniform(*_PAUSE)

    def _unreachable(self, err: httpx.RequestError) -> AetherError:
        # Only its text, and cleaned: it can quote what came back, and has the whole request.
        why = without_secrets(f"{type(err).__name__}: {err}".removesuffix(": "))
        return AetherError("UNAVAILABLE", f"could not reach Aether: {why}", retryable=True)

    def _read(self, response: httpx.Response) -> Answer:
        # Whatever answered was sent the secret, so make sure that it is not in what it says.
        status, answer = response.status_code, _json_object(without_secrets(response.text))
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
        message = f"got {status} from something that is not Aether's token address: check url"
        raise AetherError("UNEXPECTED_ANSWER", message)


def _message(answer: Answer | None, otherwise: str) -> str:
    said = (answer or {}).get("message")
    return said[:500] if isinstance(said, str) else otherwise


def _json_object(text: str) -> Answer | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None
