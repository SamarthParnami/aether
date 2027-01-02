"""``room.join()`` with asyncio, against the real aether-node and a network that fails."""

import asyncio
import contextlib
import gc
import logging
import random
import time
import tracemalloc
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from functools import partial
from typing import Any

import pytest

from aether_rt import (
    AetherError,
    AsyncAether,
    CursorSignal,
    HandChanged,
    LiveRoom,
    MutedChanged,
    PresenceSignal,
    RemovedChanged,
    Reset,
    RoomEvent,
    RoomState,
    Slide,
    SlideChanged,
    ValueChanged,
    _live,
)

from .conftest import new_secret
from .protoc import to_bytes
from .real import Node, free_port, needs_the_node

LIMITS = {"roles": ["student", "admin"], "rooms": ["*"]}
SECRETS: dict[str, dict[str, Any]] = {
    "bot": {**LIMITS, "backend": "bot", "maxTtlSeconds": 3600},
    "hasty bot": {**LIMITS, "backend": "bot", "maxTtlSeconds": 10},
    "office": {**LIMITS, "backend": "office", "maxTtlSeconds": 3600},
    "sign-up": {**LIMITS, "backend": "sign-up", "roles": ["student"], "maxTtlSeconds": 3600},
    "maths": {**LIMITS, "backend": "maths", "rooms": ["maths-7b"], "maxTtlSeconds": 3600},
}


class Network:
    """What is between the backend and Aether, and can be cut."""

    def __init__(self, url: str) -> None:
        self._target = int(url.rpartition(":")[2])
        self._writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.sockets = 0  # WebSockets that were opened
        self.open_sockets = 0  # and those that are open now
        self.deaf = False  # Aether hears us, and its answers are lost
        self.url = ""

    async def __aenter__(self) -> "Network":
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self._server.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *_: object) -> None:
        self._server.close()
        self.cut()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def cut(self) -> None:
        for writer in self._writers:
            writer.transport.abort()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        try:
            there, out = await asyncio.open_connection("127.0.0.1", self._target)
        except OSError:
            writer.transport.abort()
            return
        self._writers |= {writer, out}

        ours = 0

        async def pump(a: asyncio.StreamReader, b: asyncio.StreamWriter, *, back: bool) -> None:
            nonlocal ours
            with contextlib.suppress(OSError):
                while data := await a.read(65536):
                    if not back and b"GET /v1/ws" in data:
                        ours = 1
                        self.sockets += 1
                        self.open_sockets += 1
                    if not (back and self.deaf):
                        b.write(data)
                        await b.drain()
            b.close()

        await asyncio.gather(pump(reader, out, back=False), pump(there, writer, back=True))
        self.open_sockets -= ours
        self._writers -= {writer, out}


@pytest.fixture(scope="module")
def node(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Node]:
    node = Node(tmp_path_factory.mktemp("live"), SECRETS)
    yield node
    node.kill()


@pytest.fixture
async def net(node: Node) -> AsyncIterator[Network]:
    async with Network(node.url) as net:
        yield net


@pytest.fixture
async def bot(node: Node, net: Network) -> AsyncIterator[AsyncAether]:
    async with AsyncAether(net.url, secret=node.secrets["bot"]) as aether:
        yield aether


@pytest.fixture
async def office(node: Node) -> AsyncIterator[AsyncAether]:
    """Another backend, which makes calls, and always gets through."""
    async with AsyncAether(node.url, secret=node.secrets["office"]) as aether:
        yield aether


def name() -> str:
    return f"room-{random.randrange(10**12)}"


def listen(room: LiveRoom) -> list[RoomEvent]:
    """Keep everything that happens from now on."""
    heard: list[RoomEvent] = []
    events = room.events()

    async def keep() -> None:
        with contextlib.suppress(AetherError):
            async for event in events:
                heard.append(event)

    task = asyncio.create_task(keep())
    room.__dict__["_kept"] = task
    return heard


async def until(true: Callable[[], bool], seconds: float = 15.0) -> None:
    async with asyncio.timeout(seconds):
        while not true():  # noqa: ASYNC110
            await asyncio.sleep(0.01)


async def sure(call: Callable[[], Awaitable[None]]) -> None:
    """Make a call until it is done, as a job queue does. It has to have a key."""
    while True:
        try:
            return await call()
        except AetherError as err:
            if not err.retryable:
                raise


async def failure(call: Any) -> AetherError:
    with pytest.raises(AetherError) as caught:
        await call
    return caught.value


pytestmark = needs_the_node


async def test_knows_what_happens_in_a_room_and_writes_into_it(
    bot: AsyncAether, office: AsyncAether
) -> None:
    room_id = name()
    await office.room(room_id).set_slide(deck_id="algebra-1", slide_index=1)
    async with bot.room(room_id).join() as live:
        assert (live.id, live.status) == (room_id, "live")
        assert live.state() == RoomState(Slide("algebra-1", 1), (), (), ())
        heard = listen(live)
        await live.set_hand("sam", True)
        await live.set_muted("sam", True)
        await live.set_value("title", "Brüche")
        await office.room(room_id).set_slide(deck_id="algebra-1", slide_index=2)
        await live.remove_participant("kim")
        await live.readmit_participant("kim")
        await live.remove_participant("lee")
        await until(lambda: len(heard) == 7)
        assert heard == [
            HandChanged(seq=2, own=True, participant_id="sam", raised=True),
            MutedChanged(seq=3, own=True, participant_id="sam", muted=True),
            ValueChanged(seq=4, own=True, key="title", value="Brüche".encode()),
            SlideChanged(seq=5, own=False, deck_id="algebra-1", slide_index=2),
            RemovedChanged(seq=6, own=True, participant_id="kim", removed=True),
            RemovedChanged(seq=7, own=True, participant_id="kim", removed=False),
            RemovedChanged(seq=8, own=True, participant_id="lee", removed=True),
        ]
        assert live.state() == RoomState(Slide("algebra-1", 2), ("sam",), ("sam",), ("lee",))
        assert live.value("title") == "Brüche".encode()
        assert live.value("nothing") is None
    assert live.status == "closed"


async def test_all_rooms_share_a_connection_which_ends_with_the_last(
    bot: AsyncAether, net: Network
) -> None:
    rooms = [await bot.room(name()).join() for _ in range(3)]
    assert net.sockets == 1
    err = await failure(bot.room(rooms[0].id).join())
    assert (err.code, err.retryable) == ("INVALID_REQUEST", False)
    for room in rooms:
        await room.leave()
    for call in (rooms[0].set_hand("sam", True), bot.room("").join()):
        assert (await failure(call)).code == "INVALID_REQUEST"
    assert [event async for event in rooms[0].events()] == []
    again = await bot.room(rooms[0].id).join()
    assert again.status == "live"
    assert net.sockets == 2


@pytest.mark.parametrize(
    ("secret", "room_id", "code"),
    [
        ("sign-up", "maths-7b", "NOT_ALLOWED"),
        ("maths", "physics", "NOT_ALLOWED"),
        ("unknown", "maths-7b", "SECRET_REFUSED"),
    ],
)
async def test_says_at_once_why_it_may_not_join(
    node: Node, secret: str, room_id: str, code: str
) -> None:
    async with AsyncAether(node.url, secret=node.secrets[secret]) as aether:
        err = await failure(aether.room(room_id).join())
        assert (err.code, err.retryable) == (code, False)


async def test_200_rooms_on_one_connection_that_outlives_its_tokens(
    node: Node, net: Network, office: AsyncAether
) -> None:
    async with AsyncAether(net.url, secret=node.secrets["hasty bot"]) as bot:
        ids = [name() for _ in range(200)]
        rooms = await asyncio.gather(*(bot.room(room_id).join() for room_id in ids))
        since = time.monotonic()
        heard = [listen(room) for room in rooms]

        async def call(room_id: str) -> None:
            await office.room(room_id).set_value("for", room_id, idempotency_key="for")

        await asyncio.gather(*(sure(partial(call, room_id)) for room_id in ids))
        await asyncio.gather(*(room.set_hand(room.id, True) for room in rooms))
        await until(lambda: all(len(its) == 2 for its in heard))
        for room_id, its in zip(ids, heard, strict=True):
            assert its == [
                ValueChanged(seq=1, own=False, key="for", value=room_id.encode()),
                HandChanged(seq=2, own=True, participant_id=room_id, raised=True),
            ]
        await asyncio.sleep(since + 21 - time.monotonic())  # two lives of a token
        await asyncio.gather(*(room.set_hand(room.id, False) for room in rooms))
        assert net.sockets == 1


async def test_a_network_that_keeps_failing_loses_and_doubles_nothing(
    bot: AsyncAether, office: AsyncAether, net: Network
) -> None:
    ids, writes = [name() for _ in range(40)], 15
    # With nothing in a room yet, coming back is the same as coming in: a Reset, and no events.
    await asyncio.gather(*(office.room(i).set_value("first", "") for i in ids))
    rooms = await asyncio.gather(*(bot.room(i).join() for i in ids))
    heard = [listen(room) for room in rooms]

    async def cut_it() -> None:
        while True:
            net.deaf = True  # first the answers are lost, so nobody can tell what got through
            await asyncio.sleep(random.random() * 0.05)
            net.cut()
            net.deaf = False
            await asyncio.sleep(0.3 + random.random() * 0.7)

    async def inside(room: LiveRoom, n: int) -> None:
        await asyncio.sleep(random.random() * 4)
        await room.set_value(f"in/{n}", "")

    async def outside(room_id: str, n: int) -> None:
        await asyncio.sleep(random.random() * 4)
        room = office.room(room_id)
        await sure(partial(room.set_value, f"out/{n}", "", idempotency_key=f"{n}"))

    cutting = asyncio.create_task(cut_it())
    await asyncio.gather(
        *(inside(room, n) for room in rooms for n in range(writes)),
        *(outside(i, n) for i in ids for n in range(writes)),
    )
    cutting.cancel()
    if net.deaf:
        net.cut()  # TCP never goes on after it has lost something
    net.deaf = False
    await until(lambda: all(len(its) >= 2 * writes for its in heard))
    for its in heard:
        values = [event for event in its if isinstance(event, ValueChanged)]
        assert [event.seq for event in values] == list(range(2, 2 * writes + 2))
        assert len({event.key for event in values}) == len(its) == 2 * writes
        assert sum(event.own for event in values) == writes
    assert 2 < net.sockets < 30


async def test_a_server_that_was_killed(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    node = Node(tmp_path_factory.mktemp("killed"), {"bot": SECRETS["bot"]})
    try:
        async with AsyncAether(node.url, secret=node.secrets["bot"]) as bot:
            rooms = [await bot.room(f"room-{n}").join() for n in range(5)]
            for room in rooms:
                await room.set_slide(deck_id="old", slide_index=1)
            heard = [listen(room) for room in rooms]
            node.kill()
            await until(lambda: all(room.status == "waiting" for room in rooms))
            writing = [asyncio.create_task(room.set_hand("sam", True)) for room in rooms]
            node.start()  # with nothing in its rooms
            await asyncio.gather(*writing)
            for room, its in zip(rooms, heard, strict=True):
                assert room.state() == RoomState(None, (), ("sam",), ())
                await until(lambda its=its: len(its) == 2)  # type: ignore[misc]
                assert its == [
                    Reset(),
                    HandChanged(seq=1, own=True, participant_id="sam", raised=True),
                ]
    finally:
        node.kill()


async def test_200_rooms_for_a_long_time_keep_the_memory_flat(
    bot: AsyncAether, net: Network
) -> None:
    rooms = await asyncio.gather(*(bot.room(name()).join() for _ in range(200)))
    events = [room.events() for room in rooms]

    async def round_() -> int:
        for n in range(10):
            await asyncio.gather(*(r.set_slide(deck_id="d", slide_index=n) for r in rooms))
            for its in events:
                await anext(its)
        net.cut()
        await until(lambda: all(room.status == "waiting" for room in rooms))
        await until(lambda: all(room.status == "live" for room in rooms))
        gc.collect()
        return tracemalloc.get_traced_memory()[0]

    tracemalloc.start()
    try:
        await round_()
        warm = await round_()
        later = [await round_() for _ in range(5)]
    finally:
        tracemalloc.stop()
    # 10,000 more events and 1,000 more joins. 100 bytes of each kept would be a megabyte.
    assert min(later[-2:]) - warm < 300_000, (warm, later)


async def test_a_listener_that_is_too_slow_is_told_so(
    bot: AsyncAether, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_live, "MAX_EVENTS", 5)
    live = await bot.room(name()).join()
    slow, quick = live.events(), listen(live)
    for n in range(8):
        await live.set_slide(deck_id="d", slide_index=n)
    await live.leave()
    assert [getattr(event, "slide_index", event) async for event in slow] == [Reset(), 6, 7]
    assert len(quick) == 8


async def test_values_that_are_too_big_for_a_slow_listener(
    bot: AsyncAether, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_live, "MAX_EVENT_BYTES", 100)
    live = await bot.room(name()).join()
    slow = live.events()
    for size in (60, 30, 60, 30):
        await live.set_value("key", "x" * size)
    await live.leave()
    left = [len(e.value) if isinstance(e, ValueChanged) else e async for e in slow]
    assert left == [Reset(), 30]


async def test_the_connection_is_closed_with_the_last_room(bot: AsyncAether, net: Network) -> None:
    rooms = [await bot.room(name()).join() for _ in range(2)]
    await rooms[0].leave()
    await asyncio.sleep(0.2)
    assert net.open_sockets == 1
    await rooms[1].leave()
    await until(lambda: net.open_sockets == 0, 3)


async def test_keeps_nothing_for_a_listener_that_is_gone(bot: AsyncAether) -> None:
    live = await bot.room(name()).join()
    for _ in range(3):
        events = live.events()
        await live.set_hand("sam", True)
        async for _event in events:
            break
        del events, _event
    gc.collect()
    assert len(live._inside.event_streams) == 0


async def test_signals_for_who_asks_for_them(bot: AsyncAether, node: Node) -> None:
    from websockets.asyncio.client import connect

    room_id = name()
    async with (
        bot.room(room_id).join(signals=True) as live,
        AsyncAether(node.url, secret=node.secrets["office"]) as office,
    ):
        signals = live.signals()
        answer = await office.tokens.create(participant_id="sam", role="student", rooms=[room_id])
        header = {"Authorization": f"Bearer {answer['token']}"}
        async with connect(node.apps, additional_headers=header) as sam:
            join = {"join": {"roomId": room_id, "sessionNonce": "n"}}
            await sam.send(to_bytes("ClientMessage", join))
            await sam.recv()
            for body in (
                {"cursor": {"participantId": "sam", "x": 0.5, "y": 0.25, "slideIndex": 3}},
                {"presence": {"participantId": "sam", "displayName": "Sam", "role": 1}},
            ):
                broadcast = {"broadcast": {"roomId": room_id, "body": body}}
                await sam.send(to_bytes("ClientMessage", broadcast))
            async with asyncio.timeout(5):
                first, second = await anext(signals), await anext(signals)
        assert first == CursorSignal(
            client_id=first.client_id,
            participant_id="sam",
            x=0.5,
            y=0.25,
            slide_index=3,
            hidden=False,
        )
        assert second == PresenceSignal(
            client_id=first.client_id,
            participant_id="sam",
            name="Sam",
            role="student",
            leaving=False,
        )


async def test_what_is_cancelled_leaves_nothing_behind(bot: AsyncAether, net: Network) -> None:
    net.deaf = True
    room_id = name()
    joining = asyncio.create_task(bot.room(room_id).join())
    await asyncio.sleep(0.2)
    joining.cancel()
    with pytest.raises(asyncio.CancelledError):
        await joining
    net.cut()
    net.deaf = False
    live = await bot.room(room_id).join()
    writing = asyncio.create_task(live.set_hand("sam", True))
    await asyncio.sleep(0)
    writing.cancel()
    async with asyncio.timeout(4):  # and the connection is still the same
        await live.set_hand("ola", True)  # the one before got in all the same, or not
    assert "ola" in live.state().raised_hands


async def test_a_dial_that_nobody_waits_for_any_more_is_given_up(
    bot: AsyncAether, net: Network
) -> None:
    live = await bot.room(name()).join()  # so that there is a token
    net.deaf = True
    net.cut()
    await until(lambda: net.sockets == 2)  # asked for, and not answered
    await live.leave()
    assert not [task for task in asyncio.all_tasks() if task.get_name() == "aether-rt"]


async def test_a_join_gives_up_after_a_while_and_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_live, "JOIN", 0.5)
    async with AsyncAether(f"http://127.0.0.1:{free_port()}", secret=new_secret()) as aether:
        err = await failure(aether.room("maths-7b").join())
    assert (err.code, err.retryable) == ("UNAVAILABLE", True)
    assert "could not reach Aether" in str(err)


async def test_closing_the_client_leaves_every_room(node: Node, net: Network) -> None:
    aether = AsyncAether(net.url, secret=node.secrets["bot"])
    rooms = [await aether.room(name()).join() for _ in range(3)]
    endings = [asyncio.create_task(anext(room.events(), None)) for room in rooms]
    await asyncio.sleep(0)
    await aether.aclose()
    assert await asyncio.gather(*endings) == [None] * 3
    assert all(room.status == "closed" for room in rooms)
    assert not [task for task in asyncio.all_tasks() if task.get_name() == "aether-rt"]
    with pytest.raises(RuntimeError):
        await aether.room("maths-7b").join()


@pytest.mark.parametrize("token", [False, True], ids=["before the token", "after it"])
async def test_closing_the_client_ends_a_join_that_is_on_its_way(
    node: Node, net: Network, token: bool
) -> None:
    aether = AsyncAether(net.url, secret=node.secrets["bot"])
    if token:
        await (await aether.room(name()).join()).leave()
    net.deaf = True
    joining = asyncio.create_task(aether.room(name()).join())
    await asyncio.sleep(0.2)
    await aether.aclose()
    async with asyncio.timeout(1):
        err = await failure(joining)
    assert (err.code, str(err)) == ("INVALID_REQUEST", "you have left this room")


@pytest.mark.parametrize("room_id", ["", "\ud83d", "x" * 200_000, 7])
async def test_a_room_id_that_cannot_be_one_disturbs_no_other_room(
    bot: AsyncAether, net: Network, room_id: Any
) -> None:
    async with asyncio.timeout(5):
        one, err, other = await asyncio.gather(
            bot.room(name()).join(), failure(bot.room(room_id).join()), bot.room(name()).join()
        )
        await one.set_hand("sam", True)
        await other.set_hand("sam", True)
    assert err.code == "INVALID_REQUEST"
    assert net.sockets == 1


async def test_a_write_that_is_too_big_does_not_go_out(bot: AsyncAether, net: Network) -> None:
    live = await bot.room(name()).join()
    big = "x" * 3_000_000
    for write in (
        live.set_slide(deck_id=big, slide_index=0),
        live.set_muted(big, True),
        live.set_hand(big, True),
        live.remove_participant(big),
        live.readmit_participant(big),
        live.set_value(big, b""),
        live.set_value("key", big),
    ):
        err = await failure(write)
        assert err.code == "INVALID_REQUEST"
        assert "65536 is the limit" in str(err)
    await live.set_value("key", "x" * 65_000)
    assert net.sockets == 1


async def test_the_token_is_in_no_log(
    bot: AsyncAether, net: Network, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    live = await bot.room(name()).join()
    net.cut()
    await until(lambda: net.sockets == 2 and live.status == "live")
    assert caplog.records  # others do log
    for record in caplog.records:
        assert "eyJ" not in record.getMessage()


async def test_follows_no_redirect_and_uses_no_proxy(
    monkeypatch: pytest.MonkeyPatch, node: Node
) -> None:
    monkeypatch.setattr(_live, "JOIN", 1.0)
    monkeypatch.setenv("HTTP_PROXY", f"http://127.0.0.1:{free_port()}")
    monkeypatch.setenv("http_proxy", f"http://127.0.0.1:{free_port()}")
    seen: list[bytes] = []

    async def elsewhere(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        seen.append(await reader.read(10_000))
        writer.close()

    async def redirects(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        request = await reader.read(10_000)
        if request.startswith(b"POST"):
            body = b'{"token":"eyJ.a.b","expiresInSeconds":300}'
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
        else:
            away = f"Location: http://127.0.0.1:{port}/\r\nContent-Length: 0\r\n\r\n"
            writer.write(b"HTTP/1.1 307 Temporary Redirect\r\n" + away.encode())
        await writer.drain()
        writer.close()

    async with (
        await asyncio.start_server(elsewhere, "127.0.0.1", 0) as other,
        await asyncio.start_server(redirects, "127.0.0.1", 0) as server,
    ):
        port = other.sockets[0].getsockname()[1]
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        async with AsyncAether(url, secret=node.secrets["bot"]) as aether:
            err = await failure(aether.room("maths-7b").join())
    assert err.code == "UNAVAILABLE"
    assert "307" in str(err)
    assert "eyJ.a" not in str(err)
    assert seen == []
