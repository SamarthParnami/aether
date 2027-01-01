"""``aether.room(…).join()``: stay in rooms, in as many as you like, on one connection."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable, Coroutine, Generator
from types import TracebackType
from typing import Any, Generic, Literal, TypeAlias, TypeVar
from weakref import WeakSet

from . import _wire, _writes
from ._errors import AetherError
from ._events import (
    Reset,
    RoomEvent,
    RoomSignal,
    RoomState,
    ValueChanged,
    room_event,
    room_signal,
    room_state,
)
from ._session import Link, LinkedRoom, Timer, World

LiveStatus: TypeAlias = Literal["live", "waiting", "closed"]
"""How a live room is.

- ``live``: what you have is what the room has.
- ``waiting``: the connection, or the server behind it, is being replaced. It comes back by itself.
  The state may be behind, and what you write waits.
- ``closed``: for good. You have left, or Aether will not let you in any more.
"""

T = TypeVar("T")

# A join that is not through after so many seconds fails.
JOIN = 30.0
# So much may wait for a loop that is slower than the room: after that, a Reset takes its place.
MAX_EVENTS = 1_000
MAX_EVENT_BYTES = 8 * 1024 * 1024
MAX_SIGNALS = 1_000


class _Stream(AsyncIterator[T], Generic[T]):
    """What an ``async for`` goes over. It ends with the room."""

    def __init__(self) -> None:
        self._items: deque[T] = deque()
        self._more = asyncio.Event()
        self._ended = False
        self._error: AetherError | None = None

    async def __anext__(self) -> T:
        while not self._items:
            if self._ended:
                error, self._error = self._error, None
                raise error or StopAsyncIteration
            self._more.clear()
            await self._more.wait()
        return self._items.popleft()

    def put(self, item: T) -> None:
        self._items.append(item)
        self._more.set()

    def end(self, error: AetherError | None) -> None:
        self._ended, self._error = True, error
        self._more.set()


class _Events(_Stream[RoomEvent]):
    def __init__(self) -> None:
        super().__init__()
        self._bytes = 0

    async def __anext__(self) -> RoomEvent:
        event = await super().__anext__()
        self._bytes -= _size(event)
        return event

    def put(self, item: RoomEvent) -> None:
        self._bytes += _size(item)
        if len(self._items) >= MAX_EVENTS or self._bytes > MAX_EVENT_BYTES:
            self._items.clear()
            self._bytes = 0
            item = Reset()
        super().put(item)


def _size(event: RoomEvent) -> int:
    return len(event.value) if isinstance(event, ValueChanged) else 0


class _Signals(_Stream[RoomSignal]):
    def put(self, item: RoomSignal) -> None:
        if len(self._items) >= MAX_SIGNALS:
            self._items.popleft()  # the newest is worth the most
        super().put(item)


class Inside:
    """A room that we are in, or are trying to get into. Who listens hears it from here."""

    def __init__(
        self,
        link: Link,
        room_id: str,
        *,
        signals: bool,
        done: "Callable[[Inside | AetherError], None]",
        closed: Callable[[], None],
    ) -> None:
        # As long as nobody holds on to one of them any more, nothing is kept for it.
        self.event_streams: WeakSet[_Events] = WeakSet()
        self.signal_streams: WeakSet[_Signals] = WeakSet()
        self.tell: Callable[[object], None] = lambda _: None  # for the recorded sessions
        self._link = link
        self._done: Callable[[Inside | AetherError], None] | None = done
        self._closed = closed
        self.room = LinkedRoom(link, room_id, signals=signals, listener=self)
        self._timer: Timer | None = link.world.later(JOIN, self._too_late)
        self.room.connect()

    def _too_late(self) -> None:
        self._timer = None
        why = self._link.trouble or self.room.trouble or "nobody answers. Check that url is right"
        message = f"could not join in {JOIN:.0f} seconds: {why}"
        done, self._done = self._done, None
        self.room.leave()
        if done:
            done(AetherError("UNAVAILABLE", message, retryable=True))

    def on_status(self) -> None:
        status = self.room.status()
        if status == "closed":
            self._closed()
            streams: list[_Stream[Any]] = [*self.event_streams, *self.signal_streams]
            for stream in streams:
                stream.end(self.room.error)
        if status in ("live", "closed") and (done := self._done):
            self._done = None
            if self._timer:
                self._timer.cancel()
            self._timer = None
            if status == "live":
                done(self)
            elif self.room.error:
                done(self.room.error)
        else:
            self.tell((status, self.room.error.code) if self.room.error else status)

    def on_event(self, event: _wire.Event, *, own: bool) -> None:
        if known := room_event(event, own=own):
            self._tell_events(known)

    def on_reset(self) -> None:
        self._tell_events(Reset())

    def _tell_events(self, event: RoomEvent) -> None:
        self.tell(event)
        for stream in self.event_streams:
            stream.put(event)

    def on_signal(self, signal: _wire.Ephemeral) -> None:
        if known := room_signal(signal):
            self.tell(known)
            for stream in self.signal_streams:
                stream.put(known)


class LiveRooms:
    """The rooms that one client is in, and the connection that they share."""

    def __init__(self, world: World) -> None:
        self._link = Link(world)
        self._rooms: dict[str, Inside] = {}

    def join(
        self, room_id: str, *, signals: bool, done: Callable[[Inside | AetherError], None]
    ) -> Inside:
        """Go into a room. ``done`` hears when we are in, or why not."""
        if not isinstance(room_id, str) or not room_id:
            raise AetherError("INVALID_REQUEST", "the id of the room is missing")
        if room_id in self._rooms:
            raise AetherError("INVALID_REQUEST", "this client is in that room already")

        def closed() -> None:
            self._rooms.pop(room_id, None)

        inside = Inside(self._link, room_id, signals=signals, done=done, closed=closed)
        self._rooms[room_id] = inside
        return inside

    def leave_all(self) -> None:
        for inside in list(self._rooms.values()):
            inside.room.leave()


class LiveRoom:
    """A room that your backend is in. Nobody in the room sees you among the people.

    It reconnects by itself, and misses nothing. A write is done once the room has it for good, and
    it counts once however often it had to be sent. Writes go out in the order of your calls. While
    the room is ``waiting`` they wait too, and of several for the same thing, such as the slide,
    only the last one is sent. They raise an :class:`AetherError`.

    It belongs to the event loop that you joined in.
    """

    def __init__(self, inside: Inside) -> None:
        self._inside = inside
        self._room = inside.room

    @property
    def id(self) -> str:
        """The id of the room."""
        return self._room.id

    @property
    def status(self) -> LiveStatus:
        """Whether the room is ``live``, ``waiting`` or ``closed``."""
        status = self._room.status()
        return status if status in ("live", "closed") else "waiting"  # type: ignore[return-value]

    def state(self) -> RoomState:
        """Return how the room is now."""
        return room_state(self._room.state)

    def value(self, key: str) -> bytes | None:
        """Return a value that somebody has set with ``set_value``."""
        return self._room.state.entries.get(key)

    def events(self) -> AsyncIterator[RoomEvent]:
        """Return what happens from now on, for an ``async for``.

        Each event comes once and in order, also those that you missed while the connection was
        gone. What happened before is in :meth:`state`. It ends when you leave, and raises an
        :class:`AetherError` if Aether will not let you in any more.
        """
        stream = _Events()
        self._listen(stream, self._inside.event_streams)
        return stream

    def signals(self) -> AsyncIterator[RoomSignal]:
        """Return the signals from now on, if you joined with ``signals=True``."""
        stream = _Signals()
        self._listen(stream, self._inside.signal_streams)
        return stream

    def _listen(self, stream: _Stream[Any], streams: WeakSet[Any]) -> None:
        if self._room.status() == "closed":
            stream.end(self._room.error)
        else:
            streams.add(stream)

    async def set_slide(self, *, deck_id: str, slide_index: int) -> None:
        """Turn the room to a slide. ``slide_index`` counts from 0."""
        await self._write(_writes.slide(deck_id, slide_index))

    async def set_muted(self, participant_id: str, muted: bool) -> None:
        """Mute somebody, or let them speak again."""
        await self._write(_writes.muted(participant_id, muted))

    async def set_hand(self, participant_id: str, raised: bool) -> None:
        """Raise somebody's hand, or lower it."""
        await self._write(_writes.hand(participant_id, raised))

    async def set_value(self, key: str, value: str | bytes) -> None:
        """Set a value of your own, which all in the room can read. A text is stored as UTF-8."""
        await self._write(_writes.value(key, value))

    async def remove_participant(self, participant_id: str) -> None:
        """Take somebody out of the room. See :meth:`AsyncRoom.remove_participant`."""
        await self._write(_writes.removal(participant_id, removed=True))

    async def readmit_participant(self, participant_id: str) -> None:
        """Let somebody back in who was removed."""
        await self._write(_writes.removal(participant_id, removed=False))

    async def _write(self, body: _wire.EventBody) -> None:
        written: asyncio.Future[None] = asyncio.get_running_loop().create_future()

        def done(err: AetherError | None) -> None:
            if written.done():  # nobody waits for it any more
                return
            if err:
                written.set_exception(err)
            else:
                written.set_result(None)

        self._room.write(body, done)
        await written

    async def leave(self) -> None:
        """Leave the room for good. Writes that are not done yet fail, and may still get in."""
        self._room.leave()
        await asyncio.sleep(0)  # so that the goodbye goes out


async def join(rooms: LiveRooms, room_id: str, *, signals: bool) -> LiveRoom:
    """Go into a room, and wait until we are in."""
    there: asyncio.Future[Inside] = asyncio.get_running_loop().create_future()

    def done(result: Inside | AetherError) -> None:
        if there.done():
            return
        if isinstance(result, AetherError):
            there.set_exception(result)
        else:
            there.set_result(result)

    inside = rooms.join(room_id, signals=signals, done=done)
    try:
        return LiveRoom(await there)
    except asyncio.CancelledError:
        inside.room.leave()
        raise


class Joining(Coroutine[Any, Any, LiveRoom]):
    """What ``join`` returns: ``await`` it, or go in with ``async with`` and leave with its end.

    It is a coroutine, so that ``asyncio.create_task`` takes it too. Nothing happens before.
    """

    def __init__(self, join: Callable[[], Coroutine[Any, Any, LiveRoom]]) -> None:
        self._join = join
        self._joining: Coroutine[Any, Any, LiveRoom] | None = None
        self._room: LiveRoom | None = None

    def send(self, value: Any, /) -> Any:
        """Go on, as any coroutine does."""
        if not self._joining:
            self._joining = self._join()
        return self._joining.send(value)

    def throw(self, *args: Any) -> Any:
        """Go on with an error, as any coroutine does."""
        if not self._joining:
            self._joining = self._join()
        return self._joining.throw(*args)

    def close(self) -> None:
        """End it, as any coroutine does."""
        if self._joining:
            self._joining.close()

    def __await__(self) -> Generator[Any, None, LiveRoom]:
        """Go in."""
        return self._join().__await__()

    async def __aenter__(self) -> LiveRoom:
        self._room = await self
        return self._room

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        err: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        if self._room:
            await self._room.leave()
