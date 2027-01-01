"""The recorded sessions of ``testdata/sessions``, which the TypeScript package plays too.

What a server and a backend do is written there, and when; and what the TypeScript package sends and
tells then. This one has to do the same. ``packages/server/src/sessions.test.ts`` records them.
"""

import base64
import heapq
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, is_dataclass
from itertools import count
from pathlib import Path
from typing import Any

import pytest

from aether_rt import AetherError, HandChanged, LiveRoom, _wire
from aether_rt._live import Inside, LiveRooms
from aether_rt._secret import Token
from aether_rt._session import Link, NewToken, Timer

from .protoc import ROOT, to_bytes, to_json

SESSIONS = sorted((ROOT / "testdata" / "sessions").glob("*.json"))
CLOSE_ENOUGH = 2  # ms


class Later:
    def __init__(self, then: Callable[[], None]) -> None:
        self.then: Callable[[], None] | None = then

    def cancel(self) -> None:
        self.then = None


class FakeSocket:
    def __init__(self, world: "FakeWorld", link: Link) -> None:
        self.world, self.link = world, link
        self.up = self.over = False

    def open(self) -> None:
        if self.over or self.world.server == "hangs":
            return
        if self.world.server == "down":
            self.over = True
            self.link.closed(1006)
            return
        self.up, self.world.socket = True, self
        self.link.opened()

    def send(self, data: bytes) -> None:
        message = to_json("ClientMessage", data)
        self.world.sees({"sends": message})
        if "ping" in message and self.world.server == "up":
            self.world.says({"pong": {"id": message["ping"]["id"]}})

    def close(self) -> None:
        self.over = True
        if self.up:
            self.world.sees("hangs up")
            self.world.socket = None


class FakeWorld:
    """Its clock only moves when it is told to, and its server does only what the session says."""

    def __init__(self) -> None:
        self.ms = 0.0
        self.wire: list[list[Any]] = []
        self.server = "up"
        self.tokens: int | str = 300
        self.socket: FakeSocket | None = None
        self._asked = 0
        self._held: list[Callable[[NewToken | AetherError], None]] = []
        self._timers: list[tuple[float, int, Later]] = []
        self._order = count()
        self._in_timer = 0
        self._soon: list[Callable[[], None]] = []

    def sees(self, what: object) -> None:
        self.wire.append([self.ms, what])

    def soon(self, then: Callable[[], None]) -> None:
        """Do it once what is being done now is over, as a promise or a future would."""
        self._soon.append(then)

    def settle(self) -> None:
        while self._soon:
            self._soon.pop(0)()

    def says(self, message: dict[str, Any]) -> None:
        data, socket = to_bytes("ServerMessage", message), self.socket

        def come() -> None:
            if socket and socket is self.socket:
                socket.link.received(data)

        self.soon(come)

    def drop(self, code: int) -> None:
        socket, self.socket = self.socket, None
        if socket:
            socket.up = False
            socket.link.closed(code)

    def wait(self, ms: float) -> None:
        until = self.ms + ms
        while self._timers and self._timers[0][0] <= until:
            self.ms, _, timer = heapq.heappop(self._timers)
            if timer.then:
                self._in_timer = 1
                timer.then()
                self.settle()
                self._in_timer = 0
        self.ms = until

    # ===== what the package asks for =====

    def now(self) -> float:
        return self.ms / 1000

    def later(self, seconds: float, then: Callable[[], None]) -> Timer:
        timer = Later(then)
        # TypeScript's stand-in for the clock takes a millisecond for no time at all, in a timer.
        ms = seconds * 1000 or self._in_timer
        heapq.heappush(self._timers, (self.ms + ms, next(self._order), timer))
        return timer

    def chance(self) -> float:
        return 0.5

    def nonce(self) -> str:
        return "nonce"

    def dial(self, token: Token, link: Link) -> FakeSocket:
        self.sees({"dials": token.reveal()})
        socket = FakeSocket(self, link)
        self.soon(socket.open)
        return socket

    def ask(self, then: Callable[[NewToken | AetherError], None]) -> None:
        self.sees("asks for a token")
        if self.tokens == "later":
            self._held.append(then)
        else:
            self._answer(then)

    def set_tokens(self, tokens: int | str) -> None:
        self.tokens = tokens
        held, self._held = self._held, []
        for then in held:
            self._answer(then)

    def _answer(self, then: Callable[[NewToken | AetherError], None]) -> None:
        if isinstance(self.tokens, str):
            err = AetherError(self.tokens, "no token", retryable=self.tokens == "UNAVAILABLE")
            self.soon(lambda: then(err))
        else:
            self._asked += 1
            new = NewToken(Token(f"t{self._asked}"), self.tokens)
            self.soon(lambda: then(new))


def told(what: object) -> object:
    """Return an event or a signal as TypeScript has it."""
    if not is_dataclass(what) or isinstance(what, type):
        return {what[0]: what[1]} if isinstance(what, tuple) else what
    name = type(what).__name__
    fields = {camel(key): value for key, value in plain(asdict(what)).items()}
    if name == "Reset":
        return "reset"
    if name.endswith("Signal"):
        return {"signal": name.removesuffix("Signal").lower(), **fields}
    kind = name.removesuffix("Changed")
    return {kind[0].lower() + kind[1:]: fields}


def plain(value: Any) -> Any:
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, dict):
        return {key: plain(v) for key, v in value.items()}
    return [plain(v) for v in value] if isinstance(value, tuple) else value


def camel(name: str) -> str:
    first, *rest = name.split("_")
    return first + "".join(word.capitalize() for word in rest)


def play(steps: list[dict[str, Any]]) -> tuple[list[Any], dict[str, list[Any]], dict[str, Any]]:
    world = FakeWorld()
    live = LiveRooms(world)
    rooms: dict[str, list[Any]] = {}
    inside: dict[str, Inside] = {}
    writes = count(1)

    def join(room_id: str, *, signals: bool) -> None:
        def hears(what: object) -> None:
            rooms.setdefault(room_id, []).append([world.ms, told(what)])

        def done(result: Inside | AetherError) -> None:
            if isinstance(result, AetherError):
                code = result.code
                world.soon(lambda: hears(("not in", code)))
                return
            inside[room_id] = result
            result.tell = hears
            world.soon(lambda: hears("in"))

        live.join(room_id, signals=signals, done=done)

    def write(room_id: str, event: dict[str, Any]) -> None:
        name = f"w{next(writes)}"

        def done(err: AetherError | None) -> None:
            what = (f"{name} is not in", err.code) if err else f"{name} is in"
            world.soon(lambda: rooms.setdefault(room_id, []).append([world.ms, told(what)]))

        body = _wire.decode(_wire.EventBody, to_bytes("EventBody", event))
        inside[room_id].room.write(body, done)

    for step in steps:
        match step:
            case {"server": str(server)}:
                world.server = server
            case {"tokens": tokens}:
                world.set_tokens(tokens)
            case {"join": room_id, **more}:
                join(room_id, signals=bool(more.get("signals")))
            case {"leave": room_id}:
                inside[room_id].room.leave()
            case {"write": room_id, "event": event}:
                write(room_id, event)
            case {"says": message}:
                world.says(message)
            case {"drops": code}:
                world.drop(code)
            case {"wait": _}:
                pass
            case _:
                raise AssertionError(step)
        world.settle()
        world.wait(step.get("wait", 0))
    end = {}
    for room_id, it in inside.items():
        room = LiveRoom(it)
        state = {camel(key): value for key, value in plain(asdict(room.state())).items()}
        if state["slide"]:
            state["slide"] = {camel(key): value for key, value in state["slide"].items()}
        end[room_id] = {"status": room.status, **state}
    return world.wire, rooms, end


def assert_same(now: list[Any], recorded: list[Any]) -> None:
    assert [what for _, what in now] == [what for _, what in recorded]
    for (at, what), (then, _) in zip(now, recorded, strict=True):
        assert abs(at - then) <= CLOSE_ENOUGH, what


@pytest.mark.parametrize("path", SESSIONS, ids=lambda p: p.stem)
def test_does_what_typescript_did(path: Path) -> None:
    session = json.loads(path.read_text())
    wire, rooms, end = play(session["do"])
    assert_same(wire, session["wire"])
    assert rooms.keys() == session["rooms"].keys()
    for room_id, heard in rooms.items():
        assert_same(heard, session["rooms"][room_id])
    assert end == session["end"]


async def test_a_loop_ends_with_the_reason_if_we_may_not_stay() -> None:
    world, inside = FakeWorld(), list[Any]()
    LiveRooms(world).join("a", signals=True, done=inside.append)
    world.wait(0)
    world.settle()
    joined = {"roomId": "a", "clientId": "me", "currentSeq": "0", "snapshot": {"roomSeq": "0"}}
    world.says({"joined": joined})
    world.settle()
    live = LiveRoom(inside[0])
    events, signals = live.events(), live.signals()
    hand = {"handRaise": {"participantId": "sam", "raised": True}}
    world.says({"event": {"roomId": "a", "roomSeq": "1", "originClientId": "ola", "body": hand}})
    gone = {"code": "PERMISSION_DENIED", "reason": "ERROR_REASON_REMOVED", "roomId": "a"}
    world.says({"error": gone})
    world.settle()
    assert await anext(events) == HandChanged(seq=1, own=False, participant_id="sam", raised=True)
    for ends in (events, signals, live.events()):
        with pytest.raises(AetherError) as caught:
            await anext(ends)
        assert (caught.value.code, caught.value.retryable) == ("NOT_ALLOWED", False)
        assert [event async for event in ends] == []  # told once


def test_there_are_some() -> None:
    assert len(SESSIONS) > 10


def test_who_joins_no_room_loads_no_websocket_library() -> None:
    code = "import sys, aether_rt; print([m for m in sys.modules if m.startswith('websockets')])"
    out = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
    assert out.stdout.strip() == "[]"
