"""``aether.room(…)`` of both clients, against an HTTP server that stands in for Aether."""

import asyncio
import base64
import contextlib
import json
import time
import traceback
from threading import Event, Lock
from typing import Any

import pytest

from aether_rt import AetherError, AsyncAether, _rooms

from .conftest import Enter, FakeAether

SLIDE: dict[str, Any] = {"deck_id": "algebra-1", "slide_index": 3}
EVENT = {"slideSet": {"deckId": "algebra-1", "slideIndex": 3}}
WRITTEN = {"repeated": False, "roomSeq": 7}
TOKEN_PATH, COMMIT_PATH = "/v1/service-token", "/v1/commit"


def own(n: int, lasts: int = 300) -> dict[str, object]:
    return {"token": f"eyJhbGci.eyJ{n}.sig{n}", "expiresInSeconds": lasts}


def sent(fake: FakeAether) -> list[str]:
    """What was asked, in short: the token's number, or the path of a request with the secret."""
    return [
        (call.authorization or "")[-4:] if call.path == COMMIT_PATH else call.path
        for call in fake.calls
    ]


def says(handler: Any, answer: dict[str, object]) -> None:
    data = json.dumps(answer).encode()
    handler.send_response(200)
    handler.send_header("Content-Length", str(len(data)))
    handler.end_headers()
    handler.wfile.write(data)


async def failure(call: Any) -> AetherError:
    with pytest.raises(AetherError) as caught:
        await call
    return caught.value


class Clock:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 1000.0
        monkeypatch.setattr(_rooms, "monotonic", lambda: self.now)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    return Clock(monkeypatch)


async def test_gets_a_token_for_the_backend_itself_and_uses_it_for_every_call(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(200, own(1)).says(200, WRITTEN)
    room = enter(fake.url, secret)
    await room("maths-7b").set_slide(**SLIDE, idempotency_key="start-812")
    await room("physics").set_slide(**SLIDE, idempotency_key="start-813")
    first, *calls = [(call.path, call.authorization, call.body) for call in fake.calls]
    assert first == (TOKEN_PATH, f"Bearer {secret}", {})
    assert calls == [
        (
            COMMIT_PATH,
            "Bearer eyJhbGci.eyJ1.sig1",
            {"roomId": room_id, "event": EVENT, "idempotencyKey": key},
        )
        for room_id, key in [("maths-7b", "start-812"), ("physics", "start-813")]
    ]


async def test_asks_for_one_token_when_many_calls_start_at_once(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.by_path = {TOKEN_PATH: own(1), COMMIT_PATH: WRITTEN}
    room = enter(fake.url, secret)("maths-7b")
    await asyncio.gather(*(room.set_slide(**SLIDE) for _ in range(20)))
    assert sorted(sent(fake)) == [TOKEN_PATH, *["sig1"] * 20]


async def test_writes_each_kind_of_event_as_aether_reads_it(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(200, own(1)).says(200, WRITTEN)
    room = enter(fake.url, secret)("maths-7b")
    await room.set_muted("user-42", True)
    await room.set_hand("user-42", False)
    await room.remove_participant("user-42")
    await room.readmit_participant("user-42")
    await room.set_value("title", "Brüche")
    await room.set_value("bytes", memoryview(b"\x00-\xff-")[::2])
    assert [call.body["event"] for call in fake.calls[1:]] == [
        {"muteSet": {"participantId": "user-42", "muted": True}},
        {"handRaise": {"participantId": "user-42", "raised": False}},
        {"removalSet": {"participantId": "user-42", "removed": True}},
        {"removalSet": {"participantId": "user-42", "removed": False}},
        {"kvSet": {"key": "title", "value": base64.b64encode("Brüche".encode()).decode()}},
        {"kvSet": {"key": "bytes", "value": "AP8="}},
    ]


async def test_tries_again_under_the_same_key_and_makes_a_key_for_every_call(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(200, own(1)).hangs_up().says(200, {"repeated": True}).says(200, WRITTEN)
    room = enter(fake.url, secret)("maths-7b")
    assert await room.set_slide(**SLIDE) is None  # it got in, whichever try it was
    await room.set_slide(**SLIDE)
    first, second, third = [call.body["idempotencyKey"] for call in fake.calls[1:]]
    assert len(first) > 20
    assert first == second != third


async def test_gets_the_next_token_before_the_old_one_ends(
    fake: FakeAether, enter: Enter, secret: str, clock: Clock
) -> None:
    fake.by_path = {TOKEN_PATH: own(1), COMMIT_PATH: WRITTEN}
    room = enter(fake.url, secret)("maths-7b")
    await room.set_slide(**SLIDE)
    clock.now += 239  # 61 s are left
    await room.set_slide(**SLIDE)
    clock.now += 2
    fake.by_path[TOKEN_PATH] = own(2)
    await room.set_slide(**SLIDE)
    await room.set_slide(**SLIDE)
    assert sent(fake) == [TOKEN_PATH, "sig1", "sig1", TOKEN_PATH, "sig2", "sig2"]


async def test_others_go_on_with_the_old_token_while_one_asks_for_the_next(
    fake: FakeAether, enter: Enter, secret: str, clock: Clock
) -> None:
    fake.by_path = {TOKEN_PATH: own(1), COMMIT_PATH: WRITTEN}
    room = enter(fake.url, secret)("maths-7b")
    await room.set_slide(**SLIDE)
    clock.now += 250
    fake.by_path[TOKEN_PATH] = own(2)
    await asyncio.gather(*(room.set_slide(**SLIDE) for _ in range(20)))
    assert sent(fake).count(TOKEN_PATH) == 2
    assert sent(fake).count("sig1") > 1
    assert sent(fake).count("sig2") >= 1


async def test_goes_on_with_the_old_token_while_there_is_no_new_one(
    fake: FakeAether, enter: Enter, secret: str, clock: Clock
) -> None:
    fake.by_path = {TOKEN_PATH: own(1), COMMIT_PATH: WRITTEN}
    room = enter(fake.url, secret)("maths-7b")
    await room.set_slide(**SLIDE)
    del fake.by_path[TOKEN_PATH]  # 503 from now on
    clock.now += 290
    await room.set_slide(**SLIDE)
    assert sent(fake)[-1] == "sig1"
    clock.now += 6  # 4 s are left: too few to send it
    assert (await failure(room.set_slide(**SLIDE))).code == "UNAVAILABLE"
    assert sent(fake)[-1] == TOKEN_PATH


async def test_gets_a_new_token_when_aether_refuses_the_one_it_has_once(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    refused = {"code": "TOKEN_REFUSED", "message": "no"}
    fake.says(200, own(1)).says(401, refused).says(200, own(2)).says(200, WRITTEN)
    room = enter(fake.url, secret)("maths-7b")
    await room.set_slide(**SLIDE)
    assert sent(fake) == [TOKEN_PATH, "sig1", TOKEN_PATH, "sig2"]
    assert fake.calls[1].body == fake.calls[3].body

    fake.answers.clear()
    fake.says(401, refused).says(200, own(3)).says(401, refused)
    err = await failure(room.set_slide(**SLIDE))
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert sent(fake)[4:] == ["sig2", TOKEN_PATH, "sig3"]


def test_a_late_refusal_of_the_old_token_leaves_the_new_one_alone() -> None:
    token = _rooms._OwnToken()
    old = token.take(own(1), time.monotonic())
    new = token.take(own(2), time.monotonic())
    token.refused(old)
    assert token.fresh() is new
    token.refused(new)
    assert token.fresh() is None


async def test_live_rooms_get_a_new_token_each_time_and_the_calls_use_it_too(
    fake: FakeAether, secret: str
) -> None:
    fake.by_path = {TOKEN_PATH: own(1), COMMIT_PATH: WRITTEN}
    async with AsyncAether(fake.url, secret=secret) as aether:
        await aether.room("maths-7b").set_slide(**SLIDE)
        fake.by_path[TOKEN_PATH] = own(2, lasts=200)
        token, lasts = await aether._rooms.new_token()
        assert (token.reveal(), lasts) == (own(2)["token"], 200)
        await aether.room("maths-7b").set_slide(**SLIDE)
    assert sent(fake) == [TOKEN_PATH, "sig1", TOKEN_PATH, "sig2"]


async def test_calls_that_wait_for_a_token_together_fail_together(
    fake: FakeAether, enter: Enter, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("aether_rt._client.TRY", 0.3)
    fake.never_answers()
    room = enter(fake.url, secret)("maths-7b")
    # Not more: each call into Aether needs a thread, and a small machine has no more than five at
    # once.
    errors = await asyncio.gather(*(failure(room.set_slide(**SLIDE)) for _ in range(4)))
    assert {(err.code, err.retryable) for err in errors} == {("UNAVAILABLE", True)}
    assert sent(fake) == [TOKEN_PATH] * 2  # one try and a second one, for all of them
    await failure(room.set_slide(**SLIDE))
    assert len(fake.calls) > 2  # whoever comes later tries for themselves


async def test_sends_hundreds_of_calls_a_few_at_a_time(
    fake: FakeAether, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_rooms, "AT_ONCE", 5)
    at_once, most, lock = 0, 0, Lock()

    def answer(handler: Any) -> None:
        nonlocal at_once, most
        with lock:
            at_once += 1
            most = max(most, at_once)
        time.sleep(0.02)
        with lock:
            at_once -= 1
        says(handler, own(1) | WRITTEN)

    fake.answers.append(answer)
    async with AsyncAether(fake.url, secret=secret) as aether:
        room = aether.room("maths-7b")
        await asyncio.gather(*(room.set_muted(f"user-{n}", True) for n in range(60)))
    assert len(fake.calls) == 61
    assert 1 < most <= 5


async def test_a_room_that_does_not_answer_holds_up_no_other(
    fake: FakeAether, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_rooms, "AT_ONCE_IN_A_ROOM", 2)
    stuck = Event()

    def answer(handler: Any) -> None:
        if handler.call.body.get("roomId") == "stuck":
            stuck.wait(10)
        says(handler, own(1) | WRITTEN)

    fake.answers.append(answer)
    async with AsyncAether(fake.url, secret=secret) as aether:
        calls = [
            asyncio.create_task(aether.room("stuck").set_muted(f"user-{n}", True))
            for n in range(60)
        ]
        await asyncio.sleep(0.1)
        async with asyncio.timeout(1):
            await aether.room("maths-7b").set_slide(**SLIDE)
        assert len(fake.calls) == 1 + 2 + 1
        stuck.set()
        await asyncio.gather(*calls)
        assert len(aether._rooms._turns_in) == 0  # nothing is kept for a room


async def test_a_call_does_not_wait_for_ever_for_its_turn(
    fake: FakeAether, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_rooms, "AT_ONCE", 1)
    monkeypatch.setattr(_rooms, "TURN", 0.3)
    fake.says(200, own(1)).says(200, WRITTEN).never_answers()
    async with AsyncAether(fake.url, secret=secret) as aether:
        room = aether.room("maths-7b")
        await room.set_slide(**SLIDE)
        first = asyncio.create_task(room.set_slide(**SLIDE))
        await asyncio.sleep(0)
        err = await failure(room.set_slide(**SLIDE))
        assert (err.code, err.retryable) == ("UNAVAILABLE", True)
        assert "behind other calls" in str(err)
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        fake.answers.clear()
        fake.says(200, WRITTEN)
        await room.set_slide(**SLIDE)  # the turn of the one that was cancelled is free again


async def test_says_why_a_secret_cannot_act_in_a_room(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(403, {"code": "NOT_ALLOWED", "message": "a backend acts in a room as an admin"})
    err = await failure(enter(fake.url, secret)("maths-7b").set_slide(**SLIDE))
    assert (err.code, err.retryable) == ("NOT_ALLOWED", False)
    assert str(err) == "a backend acts in a room as an admin"
    assert len(fake.calls) == 1


async def test_knows_an_answer_that_is_not_aethers_or_from_a_server_that_is_too_old(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(200, own(1)).says(200, {"ok": True})
    err = await failure(enter(fake.url, secret)("maths-7b").set_slide(**SLIDE))
    assert err.code == "UNEXPECTED_ANSWER"
    fake.answers.clear()
    fake.says(404, "404 page not found")
    err = await failure(enter(fake.url, secret)("maths-7b").set_slide(**SLIDE))
    assert err.code == "UNEXPECTED_ANSWER"
    assert "too old" in str(err)


# Each of these would do something else than what was asked, and Aether could not tell.
@pytest.mark.parametrize(
    ("method", "args", "options"),
    [
        ("set_slide", [], {"deck_id": "a", "slide_index": None}),
        ("set_slide", [], {"deck_id": "a", "slide_index": 1.5}),
        ("set_slide", [], {"deck_id": "a", "slide_index": True}),
        ("set_slide", [], {"deck_id": "a", "slide_index": -1}),
        ("set_slide", [], {"deck_id": "a", "slide_index": 2**32}),
        ("set_slide", [], {"deck_id": None, "slide_index": 1}),
        ("set_muted", ["", True], {}),
        ("set_muted", ["u", None], {}),
        ("set_hand", [None, True], {}),
        ("remove_participant", [""], {}),
        ("readmit_participant", [None], {}),
        ("set_value", ["", "x"], {}),
        ("set_value", ["k", 7], {}),
        ("set_value", ["k", "\ud800"], {}),
        ("set_value", ["k", "é" * (32 * 1024 + 1)], {}),
        ("set_slide", [], {**SLIDE, "idempotency_key": ""}),
        ("set_slide", [], {**SLIDE, "idempotency_key": 7}),
    ],
    ids=str,
)
async def test_mistakes_that_need_no_server(
    fake: FakeAether,
    enter: Enter,
    secret: str,
    method: str,
    args: list[Any],
    options: dict[str, Any],
) -> None:
    err = await failure(getattr(enter(fake.url, secret)("maths-7b"), method)(*args, **options))
    assert (err.code, err.retryable) == ("INVALID_REQUEST", False)
    assert fake.calls == []


async def test_the_token_is_in_nothing_that_can_be_printed(
    fake: FakeAether, enter: Enter, secret: str
) -> None:
    fake.says(200, own(1))
    token = str(own(1)["token"])
    fake.says(403, {"code": "NOT_ALLOWED", "message": f"you sent Bearer {token}"})
    room = enter(fake.url, secret)("maths-7b")
    echoed = await failure(room.set_slide(**SLIDE))
    assert str(echoed) == "you sent Bearer eyJ…"
    fake.answers.clear()
    fake.says_raw(f"You sent: Bearer {token}\r\n\r\n".encode())
    not_http = await failure(room.set_slide(**SLIDE))
    assert (not_http.code, not_http.retryable) == ("UNAVAILABLE", True)
    assert "eyJ…" in str(not_http)  # it quotes what came back
    for err in (echoed, not_http):
        assert err.__traceback__
        err.__traceback__ = err.__traceback__.tb_next  # the first frame is this test
        found = traceback.TracebackException.from_exception(err, capture_locals=True)
        printed = "\n".join(found.format())
        assert "sig1" not in printed
        assert secret[10:30] not in printed


async def test_tries_twice_again_some_time_after_an_outage(
    fake: FakeAether, enter: Enter, secret: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 1000.0
    monkeypatch.setattr("aether_rt._http.monotonic", lambda: now)
    room = enter(fake.url, secret)("maths-7b")

    async def calls() -> int:
        before = len(fake.calls)
        with contextlib.suppress(AetherError):
            await room.set_slide(**SLIDE)
        return len(fake.calls) - before

    for _ in range(15):
        await calls()
    now += 60
    assert await calls() == 1
    now += 90
    assert await calls() == 2
