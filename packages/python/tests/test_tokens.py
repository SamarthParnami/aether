"""What both clients do around a token, against an HTTP server that stands in for Aether."""

import asyncio
import contextlib
import json
import logging
import pickle
import time
import traceback
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from aether_rt import Aether, AetherError, AsyncAether
from aether_rt._secret import checksum

from .conftest import Connect, Create, FakeAether, new_secret

ASHA: dict[str, Any] = {
    "participant_id": "user-42",
    "name": "Asha",
    "role": "student",
    "rooms": ["maths-7b"],
}
TOKEN = {"token": "a.b.c", "expiresInSeconds": 3512}


async def failure(create: Create, **ask: Any) -> AetherError:
    with pytest.raises(AetherError) as caught:
        await create(**(ask or ASHA))
    return caught.value


async def test_asks_with_the_secret_in_the_header_and_returns_what_get_token_takes(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.says(200, {**TOKEN, "somethingNew": 1})
    answer = await connect(fake.url, secret)(**ASHA, ttl=timedelta(hours=1))
    assert json.loads(json.dumps(answer)) == TOKEN
    [call] = fake.calls
    assert (call.method, call.path) == ("POST", "/v1/token")
    assert call.authorization == f"Bearer {secret}"
    assert call.body == {
        "participantId": "user-42",
        "name": "Asha",
        "role": "student",
        "rooms": ["maths-7b"],
        "ttlSeconds": 3600,
    }


async def test_sends_only_what_it_was_given(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.says(200, TOKEN)
    await connect(fake.url, secret)(participant_id="u", role="tutor", rooms=("a", "b"))
    assert fake.calls[0].body == {"participantId": "u", "role": "tutor", "rooms": ["a", "b"]}


@pytest.mark.parametrize(
    "wrong",
    [
        {"ttl": timedelta(milliseconds=1500)},
        {"ttl": 3600},
        {"ttl": "1h"},
        {"rooms": "maths-7b"},
        {"rooms": None},
    ],
    ids=str,
)
async def test_mistakes_that_need_no_server(
    fake: FakeAether, connect: Connect, secret: str, wrong: dict[str, Any]
) -> None:
    err = await failure(connect(fake.url, secret), **{**ASHA, **wrong})
    assert (err.code, err.retryable) == ("INVALID_REQUEST", False)
    assert fake.calls == []


CASES = json.loads(
    (Path(__file__).parents[3] / "testdata/signin/cases.json").read_text(encoding="utf-8")
)["cases"]


def asked(ask: dict[str, Any]) -> dict[str, Any]:
    """Turn a shared case into the arguments of ``tokens.create``."""
    names = {"participantId": "participant_id", "ttlSeconds": "ttl"}
    args = {names.get(key, key): value for key, value in ask.items()}
    if "ttl" in args:
        args["ttl"] = timedelta(seconds=args["ttl"])
    return args


@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
async def test_shared_cases(
    fake: FakeAether, connect: Connect, secret: str, case: dict[str, Any]
) -> None:
    create = connect(fake.url, secret)
    if case["code"] == "OK":
        fake.says(200, TOKEN)
        assert await create(**asked(case["ask"])) == TOKEN
    else:
        fake.says(case["status"], {"code": case["code"], "message": "because"})
        err = await failure(create, **asked(case["ask"]))
        assert (err.code, err.retryable, str(err)) == (case["code"], False, "because")
    assert [call.body for call in fake.calls] == [case["ask"]]


async def test_tries_once_more_when_a_server_went_away(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.hangs_up().says(503, "draining").says(200, TOKEN)
    create = connect(fake.url, secret)
    assert (await failure(create)).code == "UNAVAILABLE"
    assert len(fake.calls) == 2
    assert await create(**ASHA) == TOKEN


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
async def test_may_be_asked_again(
    fake: FakeAether, connect: Connect, secret: str, status: int
) -> None:
    fake.says(status, "<html>Bad Gateway</html>")
    err = await failure(connect(fake.url, secret))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert str(err) == f"Aether answered {status}"
    assert len(fake.calls) == 2


async def test_does_not_double_the_calls_while_aether_is_down(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    create = connect(fake.url, secret)

    async def calls_of_one() -> int:
        before = len(fake.calls)
        with contextlib.suppress(AetherError):
            await create(**ASHA)
        return len(fake.calls) - before

    fake.says(503, {})
    assert sum([await calls_of_one() for _ in range(20)]) <= 23
    fake.answers.clear()
    fake.says(200, TOKEN)
    assert [await calls_of_one() for _ in range(100)] == [1] * 100
    fake.answers.clear()
    fake.says(503, {})
    assert await calls_of_one() == 2


async def test_does_not_try_twice_for_long_while_every_other_call_fails(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    create = connect(fake.url, secret)
    for _ in range(60):
        fake.says(503, {}).says(200, TOKEN)
    for _ in range(60):
        with contextlib.suppress(AetherError):
            await create(**ASHA)
    assert len(fake.calls) <= 67


async def test_sends_nothing_that_it_cannot_write_down_and_does_not_blame_aether(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    err = await failure(connect(fake.url, secret), **{**ASHA, "participant_id": uuid.uuid4()})
    assert (err.code, err.retryable) == ("INVALID_REQUEST", False)
    assert "UUID" in str(err)
    assert fake.calls == []


async def test_gives_up_on_a_server_that_never_answers(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.never_answers()
    started = time.monotonic()
    err = await failure(connect(fake.url, secret))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert str(err).startswith("could not reach Aether: ")
    assert "Timeout" in str(err)
    assert time.monotonic() - started < 6  # an app gives its getToken ten seconds


async def test_gives_up_on_an_answer_that_comes_a_byte_at_a_time(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.says_slowly(8)
    started = time.monotonic()
    err = await failure(connect(fake.url, secret))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert time.monotonic() - started < 6


async def test_gives_up_on_a_slow_name_lookup(
    connect: Connect, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def lookup(*_: object, **__: object) -> None:
        time.sleep(4)
        raise OSError("no such name")

    monkeypatch.setattr("socket.getaddrinfo", lookup)
    started = time.monotonic()
    err = await failure(connect("http://aether.example.com", secret))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert time.monotonic() - started < 6


async def test_goes_past_a_proxy_and_keeps_no_cookie(
    fake: FakeAether, connect: Connect, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("HTTP_PROXY", "http_proxy", "ALL_PROXY"):
        monkeypatch.setenv(name, "http://127.0.0.1:1")
    fake.says(200, TOKEN, {"Set-Cookie": "server=3; Path=/"})
    create = connect(fake.url, secret)
    await create(**ASHA)
    await create(**ASHA)
    assert [call.cookie for call in fake.calls] == [None, None]


async def test_nobody_listens(connect: Connect, secret: str) -> None:
    err = await failure(connect("http://127.0.0.1:1", secret))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert str(err).startswith("could not reach Aether: ConnectError: ")


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (200, "<html>hello</html>"),
        (200, {"ok": True}),
        (200, [1]),
        (200, {"token": "", "expiresInSeconds": 1}),
        (200, {"token": "a.b.c"}),
        (404, "404 page not found"),
        (401, "who are you?"),
        (404, {"code": "route_not_found", "message": "no"}),
        (200, "[" * 100_000),
        (200, {"token": "a.b.c", "expiresInSeconds": True}),
    ],
    ids=[
        "a page",
        "another JSON",
        "a list",
        "an empty token",
        "no length",
        "404",
        "a login page",
        "a gateway with codes of its own",
        "deep",
        "a length that is none",
    ],
)
async def test_something_that_is_not_aether(
    fake: FakeAether, connect: Connect, secret: str, status: int, body: object
) -> None:
    fake.says(status, body)
    err = await failure(connect(fake.url, secret))
    assert (err.code, err.retryable) == ("UNEXPECTED_ANSWER", False)
    assert "url" in str(err)
    assert len(fake.calls) == 1


@pytest.mark.parametrize("status", [301, 302, 307, 308])
async def test_never_follows_a_redirect(
    fake: FakeAether, connect: Connect, secret: str, status: int
) -> None:
    fake.says(status, "", {"Location": f"{fake.url}/elsewhere"})
    assert (await failure(connect(fake.url, secret))).code == "UNEXPECTED_ANSWER"
    assert [call.path for call in fake.calls] == ["/v1/token"]


async def test_passes_on_a_code_that_it_does_not_know_yet(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.says(403, {"code": "SOMETHING_NEW", "message": "because"})
    err = await failure(connect(fake.url, secret))
    assert (err.code, err.retryable) == ("SOMETHING_NEW", False)


async def test_takes_an_address_with_a_path(
    fake: FakeAether, connect: Connect, secret: str
) -> None:
    fake.says(200, TOKEN)
    for url in (f"{fake.url}/", f"{fake.url}/aether", f"{fake.url}/aether//"):
        await connect(url, secret)(**ASHA)
    paths = ["/v1/token", "/aether/v1/token", "/aether/v1/token"]
    assert [call.path for call in fake.calls] == paths


@pytest.mark.parametrize("kind", [AsyncAether, Aether])
class TestOptions:
    @staticmethod
    def refused(kind: type[AsyncAether | Aether], url: str | None, secret: str | None) -> str:
        with pytest.raises(AetherError) as caught:
            kind(url, secret=secret)
        assert (caught.value.code, caught.value.retryable) == ("INVALID_OPTIONS", False)
        return str(caught.value)

    def test_a_secret_that_is_missing_or_mistyped(
        self, kind: type[AsyncAether | Aether], secret: str
    ) -> None:
        typo = secret[:20] + ("y" if secret[20] == "x" else "x") + secret[21:]
        other = secret.replace("aether_sk_", "aether_pk_")
        for bad in (None, "", "hello", secret[:-1], f" {secret}", f"{secret}\n", other, typo):
            message = self.refused(kind, "https://rt.example.com", bad)
            assert not bad or bad.strip() not in message

    def test_an_address_that_is_none(self, kind: type[AsyncAether | Aether], secret: str) -> None:
        plain = "url must be the http(s) address where Aether answers backends"
        typo = "http://rt.example.com:443x"
        for bad in (None, "", "rt.example.com", "wss://rt.example.com", "http://[", typo, secret):
            assert self.refused(kind, bad, secret) == plain
        for bad in ("https://me@rt.example.com", "https://rt.example.com/?a=1", "http://a/#x"):
            self.refused(kind, bad, secret)

    def test_not_in_a_browser(
        self, kind: type[AsyncAether | Aether], secret: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("sys.platform", "emscripten")
        assert "only runs on a server" in self.refused(kind, "https://rt.example.com", secret)


async def test_the_secret_is_in_nothing_that_can_be_printed(
    fake: FakeAether, connect: Connect, secret: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    create = connect(fake.url, secret)
    # Something in between that sends back what it got, as some proxies do on an error.
    fake.says(400, {"code": "INVALID_REQUEST", "message": f"bad header: Bearer {secret}"})
    echoed = await failure(create)
    assert str(echoed) == "bad header: Bearer aether_sk_…"
    fake.answers.clear()
    fake.says(502, f"<pre>Authorization: Bearer {secret}</pre>")
    proxied = await failure(create)
    fake.answers.clear()
    fake.says(400, {"code": f"NO_{secret}", "message": f"cut short: {secret[:40]}"})
    in_the_code = await failure(create)
    # Not HTTP at all. httpx then quotes what it got.
    fake.answers.clear()
    fake.says_raw(f"HTTP/1.1 200 OK\r\nYou sent: Bearer {secret}\r\n\r\n".encode())
    with caplog.at_level(logging.INFO):  # at DEBUG, httpcore logs such an answer as it came
        not_http = await failure(create)
    assert (not_http.code, not_http.retryable) == ("UNAVAILABLE", True)
    # The words beside the status, which httpx logs.
    fake.answers.clear()
    fake.says_raw(f"HTTP/1.1 400 Bearer {secret}\r\nContent-Length: 0\r\n\r\n".encode())
    with caplog.at_level(logging.INFO):
        in_the_status = await failure(create)
    fake.answers.clear()
    fake.says(400, f"Bearer {secret}", {"Content-Type": "text/plain; charset=utf-16"})
    strange = await failure(create)
    # An answer that says it is packed, and is not.
    fake.answers.clear()
    fake.says(200, f"Bearer {secret}", {"Content-Encoding": "gzip"})
    not_packed = await failure(create)
    assert (not_packed.code, not_packed.retryable) == ("UNAVAILABLE", True)
    gone = await failure(connect("http://127.0.0.1:1", secret))
    fake.answers.clear()
    fake.never_answers()
    silent = await failure(create)

    printed = [caplog.text]
    no_port = "http://rt.example.com:x"
    wrong = [
        (no_port, secret),
        ("http://a/?b", secret),
        ("http://a", f"{secret}\n"),
        (secret, "http://a"),
    ]
    options = []
    for kind in (AsyncAether, Aether):
        for url, value in wrong:
            with pytest.raises(AetherError) as caught:
                kind(url, secret=value)
            # Without the first frame, which is this one.
            options.append(caught.value.with_traceback(caught.tb.tb_next))
    answers = (echoed, proxied, in_the_code, not_http, in_the_status, strange, not_packed)
    for err in (*answers, gone, silent, *options):
        printed += [
            repr(err),
            *traceback.TracebackException.from_exception(err, capture_locals=True).format(),
        ]
        # What httpx raised has the request and all that came back, so nothing may lead there.
        assert err.__cause__ is None
        assert err.__context__ is None
    with Aether(fake.url, secret=secret) as aether:
        printed += [repr(aether), repr(vars(aether)), repr(vars(aether.tokens))]
    text = "\n".join(printed)
    assert "_post" in text  # the locals are in there
    assert secret[10:30] not in text


async def test_a_call_that_is_cancelled_does_not_carry_the_secret(
    fake: FakeAether, secret: str
) -> None:
    fake.says(200, TOKEN)
    async with AsyncAether(fake.url, secret=secret) as aether:
        for turns in range(60):
            call = asyncio.ensure_future(aether.tokens.create(**ASHA))
            for _ in range(turns):
                await asyncio.sleep(0)
            call.cancel()
            cancelled = None
            try:
                await call
            except asyncio.CancelledError as err:
                cancelled = err
            if cancelled and cancelled.__traceback__:
                # Without the first frame, which is this test with the secret in it.
                frames = cancelled.with_traceback(cancelled.__traceback__.tb_next)
                found = traceback.TracebackException.from_exception(frames, capture_locals=True)
                assert secret[10:30] not in "\n".join(found.format()), turns


def test_an_error_survives_a_process_pool() -> None:
    err = pickle.loads(pickle.dumps(AetherError("UNAVAILABLE", "not now", retryable=True)))
    assert (err.code, str(err), err.retryable) == ("UNAVAILABLE", "not now", True)


def test_checksum_comes_out_as_on_the_server() -> None:
    # The same two values as in go/internal/signin/secret_test.go.
    assert checksum("123456789") == "3jZRME"
    assert checksum("") == "000000"
    assert new_secret() != new_secret()
