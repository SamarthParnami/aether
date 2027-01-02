"""Live rooms, without the world around them: many on one connection, and what each has to do.

This is the same as ``shared.ts`` and ``room.ts`` of ``@aether-rt/client``, and it has to stay so:
given the same messages at the same time, both send the same. ``testdata/sessions`` has recorded
sessions that both play back.

Nothing here waits, reads a clock or opens a socket. Whoever uses it is the :class:`World`, and
calls in from one thread.

Three rules carry all of it:

- **One write on the wire at a time, in each room.** The server remembers only the highest number
  that it had from us in a room. If a write overtook the one before it, that one would be taken for
  a repeat and be lost.
- **The count of our writes and the random id belong to the connection,** and live and die together.
- **An event that comes back is the answer to its write.** Whatever gets lost is sent again until
  then.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, NamedTuple, Protocol

from . import _wire
from ._errors import AetherError
from ._state import State

if TYPE_CHECKING:
    from ._secret import Token

# All in seconds.
# A dial or an answer that takes longer is not coming. Each in a row that does gets twice the time.
ANSWER = 10.0
MAX_ANSWER = 60.0
# A connection that has been silent this long is asked whether it is still there.
QUIET = 30.0
# A write that is not answered is looked after this often, and given up after so many tries that the
# server has seen and not answered.
RETRY = 5.0
MAX_TRIES = 10
# The most writes that may wait in a room that is not live.
MAX_WAITING = 500
# Somewhere between these two parts of its life, the next token is asked for.
REFRESH_FROM = 0.7
REFRESH_TO = 0.85

CLOSE_TOKEN_ENDED = 4401
CLOSE_REMOVED = 4403
CLOSE_JOIN_AGAIN = 1012

Done = Callable[[AetherError | None], None]


class NewToken(NamedTuple):
    """A token, and how many seconds it lasts from when it was asked for."""

    token: Token
    lasts: float


class Timer(Protocol):
    """Something that will happen, unless it is cancelled."""

    def cancel(self) -> None: ...


class Socket(Protocol):
    """A WebSocket that is being opened, or is open. After ``close`` nothing more is heard of it."""

    def send(self, data: bytes) -> None: ...
    def close(self) -> None: ...


class World(Protocol):
    """What the connection needs of the program that it runs in."""

    def now(self) -> float: ...
    def later(self, seconds: float, then: Callable[[], None]) -> Timer: ...
    def chance(self) -> float:
        """Return something between 0 and 1, at random."""

    def nonce(self) -> str:
        """Return an id that nobody else has."""

    def dial(self, token: Token, link: Link) -> Socket:
        """Open a WebSocket, and call ``opened`` or ``closed`` of the link, and ``received``."""

    def ask(self, then: Callable[[NewToken | AetherError], None]) -> None:
        """Get a new token. An error that is not ``retryable`` ends every room."""


class Listener(Protocol):
    """Who hears what happens in a room."""

    def on_event(self, event: _wire.Event, *, own: bool) -> None: ...
    def on_signal(self, signal: _wire.Ephemeral) -> None: ...
    def on_reset(self) -> None: ...
    def on_status(self) -> None: ...


def _backoff(world: World, attempt: int) -> float:
    """100 ms, doubled each time up to 5 s, and between half of that and all of it at random."""
    return min(5.0, 0.1 * 2.0**attempt) * (0.5 + world.chance() / 2)


class _Offer:
    """A token that the server was shown, or will be."""

    def __init__(self, new: NewToken, asked: float) -> None:
        self.token, self.lasts = new
        self.asked = asked


class _Line:
    """One room's place on the connection. A room that comes back has a new one."""

    def __init__(self, room: LinkedRoom) -> None:
        self.room = room
        self.open = False
        # Its Join is on its way, and not answered yet.
        self.asking = False
        # The server has let the room in. What comes before that is for an earlier line.
        self.joined = False


class Link:
    """The connection, and who is on it. It is there while at least one room is."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.nonce = world.nonce()
        self.trouble: str | None = None  # why there is no connection, if anybody knows
        self._seq = 0
        self._lines: dict[str, _Line] = {}
        self._waiting: list[_Line] = []  # for the connection to be there
        self._socket: Socket | None = None
        self._dial = 0  # counts them, so that what is left of an old one is not heard
        self._busy = False  # dialling, or up
        self._up = False
        self._failures = 0  # dials in a row that brought nobody in
        self._slow = 0  # of those, the ones that ran out of time
        self._not_before = 0.0
        self._heard = False
        self._pings = 0
        # Answers to come to Joins of lines that are gone, by room.
        self._late: dict[str, int] = {}
        self._asked: dict[str, _Line] = {}  # whose Ping it was, by its id
        self._redial: Timer | None = None
        self._answer: Timer | None = None  # for the dial, or for any sign of life
        self._quiet: Timer | None = None
        self._offer: _Offer | None = None  # for the next dial, while it is any good
        self._shown: _Offer | None = None  # the last one that the server was shown
        self._refresh = _Refresh(self)
        self._refreshing = False

    def next_seq(self) -> int:
        """Return the number of the next write, in whatever room."""
        self._seq += 1
        return self._seq

    # ===== who is on it =====

    def add(self, line: _Line) -> None:
        self._lines[line.room.id] = line
        if self._up:
            line.room.on_line()
            return
        self._waiting.append(line)
        if self._busy or self._redial:
            return
        wait = max(0.0, self._not_before - self.world.now())
        self._redial = self.world.later(wait, self._connect)

    def remove(self, line: _Line) -> None:
        if self._lines.get(line.room.id) is not line:
            return
        del self._lines[line.room.id]
        if line in self._waiting:
            self._waiting.remove(line)
        if not self._lines:
            self._hang_up()
            return
        if not line.open or not self._up:
            return
        if line.asking:
            self._late[line.room.id] = self._late.get(line.room.id, 0) + 1
        self.send(_wire.ClientMessage(leave=_wire.Leave(line.room.id)))

    def send(self, message: _wire.ClientMessage) -> None:
        if self._socket and self._up:
            self._socket.send(_wire.encode(message))

    def ping(self, line: _Line | None = None) -> str:
        """Ask for a sign of life, and for a word to this line once the server has read so far."""
        self._pings += 1
        ping = str(self._pings)
        if line:
            self._asked[ping] = line
        self._expect_answer()
        self.send(_wire.ClientMessage(ping=_wire.Ping(ping)))
        return ping

    # ===== the connection =====

    def _connect(self) -> None:
        self._redial = None
        if not self._lines:
            return
        self._busy = True
        self._dial += 1
        dial = self._dial
        patience = min(MAX_ANSWER, ANSWER * 2.0**self._slow)
        self._answer = self.world.later(patience, self._dial_took_too_long)
        offer = self._offer
        if offer and self.world.now() - offer.asked < offer.lasts / 2:
            self._shown = offer
            self._socket = self.world.dial(offer.token, self)
            return

        def then(new: NewToken | AetherError) -> None:
            if not isinstance(new, AetherError):
                self._offer = offer = _Offer(new, asked)  # also for the next dial, if this is over
                self.trouble = None
                if dial == self._dial and self._busy:
                    self._shown = offer
                    self._socket = self.world.dial(offer.token, self)
            elif dial == self._dial and self._busy:
                self.trouble = str(new)
                self._dial_failed(None if new.retryable else new)

        asked = self.world.now()
        self.world.ask(then)

    def _dial_took_too_long(self) -> None:
        self._answer = None
        self._slow += 1
        self._dial_failed(None)

    def _dial_failed(self, refused: AetherError | None) -> None:
        """Every room hears of it, and comes back after a pause of its own."""
        self._hang_up()
        if not refused:
            self._pause()
        waiting, self._waiting = self._waiting, []
        for line in waiting:
            del self._lines[line.room.id]
        for line in waiting:
            if refused:
                line.room.refuse(refused)
            else:
                line.room.on_no_line()

    def opened(self) -> None:
        """The WebSocket is open."""
        self._clear_answer()
        self.trouble = None
        self._up = True
        self._watch()
        waiting, self._waiting = self._waiting, []
        for line in waiting:
            line.room.on_line()

    def closed(self, code: int, why: str | None = None) -> None:
        """The WebSocket was closed, or could not be opened."""
        if not self._up:
            self.trouble = why
            self._dial_failed(None)
            return
        if code == CLOSE_TOKEN_ENDED:
            self.drop_shown()
        self.drop()

    def drop(self) -> None:
        """The connection that was up is gone, or given up."""
        self._hang_up()
        self._pause()
        waiting = {line.room.id for line in self._waiting}
        lines = [line for name, line in self._lines.items() if name not in waiting]
        for line in lines:
            del self._lines[line.room.id]
        for line in lines:
            line.room.on_no_line()

    def _pause(self) -> None:
        self._not_before = self.world.now() + _backoff(self.world, self._failures)
        self._failures += 1

    def _hang_up(self) -> None:
        socket, self._socket = self._socket, None
        if socket and not self._up:
            self.drop_shown()  # it got nobody in, and a refused token looks like no network
        self._busy = self._up = self._refreshing = False
        self._dial += 1
        self._refresh.stop()
        self._clear_answer()
        for timer in (self._redial, self._quiet):
            if timer:
                timer.cancel()
        self._redial = self._quiet = None
        self._asked.clear()
        self._late.clear()
        if socket:
            socket.close()

    # ===== is it still there? =====

    def _watch(self) -> None:
        self._heard = False

        def look() -> None:
            if not self._heard:
                self.ping()
            self._watch()

        self._quiet = self.world.later(QUIET, look)

    def _expect_answer(self) -> None:
        """Anything that comes will do."""

        def nothing_came() -> None:
            self._answer = None
            self.drop()

        if not self._answer:
            self._answer = self.world.later(ANSWER, nothing_came)

    def _clear_answer(self) -> None:
        if self._answer:
            self._answer.cancel()
        self._answer = None

    # ===== what comes in =====

    def received(self, data: bytes) -> None:
        """A message came. One that makes no sense ends the connection."""
        self._heard = True
        self._clear_answer()
        try:
            message = _wire.decode(_wire.ServerMessage, data)
        except _wire.WireError:
            self.drop()
            return
        if joined := message.joined:
            self._on_joined(joined)
        elif event := message.event:
            if line := self._joined_line(event.room_id):
                line.room.on_event(event)
        elif signal := message.ephemeral:
            if line := self._joined_line(signal.room_id):
                line.room.listener.on_signal(signal)
        elif nack := message.nack:
            if line := self._joined_line(nack.room_id):
                line.room.on_nack(nack)
        elif status := message.room_status:
            if line := self._joined_line(status.room_id):
                line.room.on_room_status(live=status.status == _wire.Status.LIVE)
        elif error := message.error:
            self._on_error(error)
        elif pong := message.pong:
            line = self._asked.pop(pong.id, None)
            if line and self._lines.get(line.room.id) is line:
                line.room.on_pong(pong.id)
        elif refreshed := message.refreshed:
            self._refresh.answered(refreshed)

    def _joined_line(self, room_id: str) -> _Line | None:
        line = self._lines.get(room_id)
        return line if line and line.joined else None

    def _on_joined(self, joined: _wire.Joined) -> None:
        self._failures = self._slow = 0
        if not self._refreshing:
            self._refreshing = True
            self._refresh.plan(joined.token_expires_in_seconds)
        if line := self._answered(joined.room_id):
            line.joined = True
            line.room.on_joined(joined)

    def _answered(self, room_id: str) -> _Line | None:
        """Return whose this answer is, if they are still here. Each Join gets one, in order."""
        if late := self._late.get(room_id):
            if late == 1:
                del self._late[room_id]
            else:
                self._late[room_id] = late - 1
            return None
        line = self._lines.get(room_id)
        if line:
            line.asking = False
        return line

    def _on_error(self, error: _wire.Error) -> None:
        if not error.room_id:
            return
        line = self._lines.get(error.room_id)
        if not line or not line.joined:  # the answer to a Join
            if line := self._answered(error.room_id):
                line.room.on_join_refused(error)
            return
        if error.reason not in (_wire.ErrorReason.REMOVED, _wire.ErrorReason.JOIN_AGAIN):
            return
        # The server has ended this room alone.
        del self._lines[error.room_id]
        if error.reason == _wire.ErrorReason.REMOVED:
            line.room.refuse(_removed())
        else:
            line.room.on_no_line()
        if not self._lines:
            self._hang_up()

    # ===== the next token, on the open connection =====

    def token_age(self) -> float:
        """Return how long ago the token was asked for that the server was shown last."""
        return self.world.now() - self._shown.asked if self._shown else 0.0

    def ask_for_next(self, then: Callable[[AetherError | None], None]) -> None:
        """Get the next token, and hand it over if ``then`` is not told otherwise."""
        asked = self.world.now()

        def got(new: NewToken | AetherError) -> None:
            if isinstance(new, AetherError):
                then(new)
                return
            self._offer = self._shown = _Offer(new, asked)
            then(None)

        self.world.ask(got)

    def hand_over(self) -> None:
        if self._shown:
            token = self._shown.token.reveal()
            self.send(_wire.ClientMessage(refresh=_wire.Refresh(token)))

    def drop_shown(self) -> None:
        """The server did not take the last one, or it ended. There may be a newer one already."""
        if self._offer is self._shown:
            self._offer = None


class _Refresh:
    """Asks for the next token in time, at a random point, and hands it over.

    The server says how long the one that counts still does. It says 0 if there is nothing to
    refresh, or if it is too old to take a new one.
    """

    def __init__(self, link: Link) -> None:
        self._link = link
        self._timer: Timer | None = None
        self._on = False
        self._life = 0.0  # what the token that counts now lasts in all
        self._plans = 0  # counts the tokens that came into force, and the connections that ended

    def plan(self, seconds_left: int) -> None:
        """The token that was offered last counts for so long from now on."""
        self.stop()
        if not seconds_left:
            return
        self._on = True
        spent = self._link.token_age()
        self._life = spent + seconds_left
        # A token that is used again after a reconnect may be past that point: then soon, but
        # spread.
        first = max(0.0, self._life * REFRESH_FROM - spent)
        last = max(seconds_left / 2, self._life * REFRESH_TO - spent)
        self._arm(first + self._link.world.chance() * (last - first))

    def stop(self) -> None:
        """The connection is gone."""
        if self._timer:
            self._timer.cancel()
        self._timer = None
        self._on = False
        self._plans += 1

    def answered(self, refreshed: _wire.Refreshed) -> None:
        if not self._on:
            return
        if not refreshed.refusal:
            self.plan(refreshed.token_expires_in_seconds)
        else:
            self._link.drop_shown()

    def _arm(self, seconds: float) -> None:
        if self._timer:
            self._timer.cancel()
        self._timer = self._link.world.later(seconds, self._ask)

    def _ask(self) -> None:
        self._timer = None
        # The next try is planned before this one, and only a yes of the server calls it off. So it
        # does not matter how this one goes wrong. The old token stays good, and there is time for
        # two or three.
        pause = self._life * (0.05 + self._link.world.chance() * 0.05)
        self._arm(max(pause, ANSWER))
        plans = self._plans

        def then(err: AetherError | None) -> None:
            if plans != self._plans:
                return
            if not err:
                self._link.hand_over()
            elif not err.retryable:
                self._link.drop()  # every room comes back, asks for a token, and hears it there

        self._link.ask_for_next(then)


class _Write:
    """A write that the room does not have yet, as far as we know."""

    def __init__(self, body: _wire.EventBody, done: Done) -> None:
        self.body = body
        self.done = [done]  # also of the writes that it has replaced: they end together
        self.tries = 0  # that the server has read and not answered
        self.sent = False  # at least once


def _target(body: _wire.EventBody) -> tuple[str, str] | None:
    """Return what a write sets, if a newer one for the same makes it pointless."""
    if body.slide_set:
        return "slide", ""
    if body.mute_set:
        return "mute", body.mute_set.participant_id
    if body.hand_raise:
        return "hand", body.hand_raise.participant_id
    if body.removal_set:
        return "removal", body.removal_set.participant_id
    if body.kv_set:
        return "value", body.kv_set.key
    return None


class LinkedRoom:
    """One room: it joins, comes back, sends again what was not answered, and keeps its state."""

    def __init__(self, link: Link, room_id: str, *, signals: bool, listener: Listener) -> None:
        self.id = room_id
        self.listener = listener
        self.state = State()
        self.error: AetherError | None = None  # why it ended for good, if it was not us who left
        self.trouble: str | None = None  # what the server said last to a Join
        self._link = link
        self._world = link.world
        self._signals = signals
        self._line: _Line | None = None
        self._cursor = 0  # the last event that is in the state
        self._client_id: str | None = None
        self._closed = False
        self._live = False
        self._join_pending = False
        self._joined = False  # on the connection that there is now
        self._attempt = 0
        self._slow = 0
        self._gaps = 0  # in a row, with nothing new in between
        self._writes: dict[int, _Write] = {}  # by number, so in order
        self._in_flight: int | None = None  # the one write that is on the wire
        self._cursor_then = 0  # when it was sent
        self._ping: str | None = None  # the Ping sent after it
        self._read = False  # its Pong came back, so the server has read the write
        self._told = "connecting"
        self._reconnect: Timer | None = None
        self._retry: Timer | None = None
        self._handshake: Timer | None = None

    def status(self) -> str:
        """Return ``live``, ``waiting`` or ``closed``, or ``connecting`` before the first time."""
        if self._closed:
            return "closed"
        if self._joined and self._live:
            return "live"
        return "connecting" if self._client_id is None else "waiting"

    # ===== getting in =====

    def connect(self) -> None:
        """Go in, and stay."""
        self._reconnect = None
        if self._closed:
            return
        self._line = _Line(self)
        self._link.add(self._line)

    def on_line(self) -> None:
        """The connection is there."""
        assert self._line
        self._line.open = self._line.asking = True
        patience = min(MAX_ANSWER, ANSWER * 2.0**self._slow)
        self._handshake = self._world.later(patience, self._join_took_too_long)
        self._join_pending = True
        join = _wire.Join(
            self.id, self._cursor, self._link.nonce, shared=True, without_signals=not self._signals
        )
        self._link.send(_wire.ClientMessage(join=join))

    def _join_took_too_long(self) -> None:
        self._handshake = None
        self._slow += 1
        self._start_over()

    def _start_over(self) -> None:
        """Give up this place on the connection, and take another one after a pause."""
        line = self._line
        self.on_no_line()
        if line:
            self._link.remove(line)

    def on_no_line(self) -> None:
        """There is no connection, or none for this room any more."""
        self._forget_line()
        if not self._closed and not self._reconnect:
            pause = _backoff(self._world, self._attempt)
            self._attempt += 1
            self._reconnect = self._world.later(pause, self.connect)
        self._set_live(live=False)

    def _forget_line(self) -> None:
        self._line = None
        self._in_flight = None
        self._joined = self._join_pending = False
        if self._handshake:
            self._handshake.cancel()
        self._handshake = None

    def on_join_refused(self, error: _wire.Error) -> None:
        """The answer to our Join is no: for good, or for now."""
        if not self._join_pending or self._closed:
            return
        self._join_pending = False
        self.trouble = error.message
        line = self._line
        if error.code == "INVALID":
            err = AetherError("INVALID_REQUEST", f"Aether refuses the join: {error.message}")
        elif error.code != "PERMISSION_DENIED":
            self._start_over()
            return
        elif error.reason == _wire.ErrorReason.REMOVED:
            err = _removed()
        else:
            err = AetherError("NOT_ALLOWED", f"Aether refuses the join: {error.message}")
        self.refuse(err)
        if line:
            self._link.remove(line)

    def on_joined(self, joined: _wire.Joined) -> None:
        """We are in."""
        if not self._join_pending:
            return
        back = self._client_id is not None
        self._client_id = joined.client_id
        self._join_pending = False
        self._joined = True
        if self._handshake:
            self._handshake.cancel()
        self._handshake = None
        self._attempt = self._gaps  # so that a room that only runs from gap to gap slows down
        self._slow = 0
        if joined.snapshot:
            # We are new, or were away for too long, or the room has started over.
            self.state = State(joined.snapshot.state)
            self._cursor = joined.snapshot.room_seq
        self._set_live(live=True)
        if joined.snapshot and back:
            self.listener.on_reset()
        if joined.snapshot:
            self._settle(joined.last_client_seq)
        self._send_again()

    # ===== what happens in it =====

    def on_event(self, event: _wire.Event) -> None:
        own = event.origin_client_id == self._client_id
        if own:
            self._answered(event.origin_client_seq)
        if event.room_seq <= self._cursor:
            return  # we have it
        if event.room_seq > self._cursor + 1:
            self._gaps += 1
            self._start_over()
            return
        if event.body:
            self.state.fold(event.body)
        self._cursor = event.room_seq
        self._gaps = 0
        self.listener.on_event(event, own=own)

    def on_room_status(self, *, live: bool) -> None:
        """The room has lost its server, or has one again."""
        self._set_live(live=live)
        if live:
            self._send_again()

    def _set_live(self, *, live: bool) -> None:
        if self._live != live:
            self._live = live
            if not live:
                self._drop_replaced()
        self._tell_status()

    def _tell_status(self) -> None:
        now = self.status()
        if now != self._told:
            self._told = now
            self.listener.on_status()

    # ===== writing =====

    def write(self, body: _wire.EventBody, done: Done) -> None:
        """Write, and say when the room has it for good, or why it will not."""
        if self._closed:
            done(self.error or left())
            return
        full = len(self._writes) >= MAX_WAITING
        if self.status() != "live" and full and not self._replaces(body):
            message = f"{MAX_WAITING} writes are waiting already, and the room is not live"
            done(AetherError("UNAVAILABLE", message, retryable=True))
            return
        self._writes[self._link.next_seq()] = _Write(body, done)
        if self.status() != "live":
            self._drop_replaced()
        self._send_first()
        self._arm_retry()

    def _replaces(self, body: _wire.EventBody) -> bool:
        what = _target(body)
        return what is not None and any(
            not w.sent and _target(w.body) == what for w in self._writes.values()
        )

    def _drop_replaced(self) -> None:
        """Of the writes that were never sent, keep only the newest for the same thing.

        It keeps its place, so the order between different things holds.
        """
        latest: dict[tuple[str, str], int] = {}
        for seq, write in list(self._writes.items()):
            what = None if write.sent else _target(write.body)
            if what is None:
                continue
            if what in latest:
                write.done = self._writes.pop(latest[what]).done + write.done
            latest[what] = seq

    def _send_first(self) -> None:
        """Send the oldest write, and only that one: see the top of this file."""
        if not self._joined or self._in_flight is not None:
            return
        while self._writes:
            seq, write = next(iter(self._writes.items()))
            if write.tries < MAX_TRIES:
                break
            del self._writes[seq]
            message = "the room did not confirm this write: it may have it, or not"
            _end(write, AetherError("UNAVAILABLE", message, retryable=True))
        else:
            self._stop_retry()
            return
        write.sent = True
        self._cursor_then = self._cursor
        self._in_flight = seq
        self._ping = None
        self._read = False
        commit = _wire.Commit(self.id, seq, write.body)
        self._link.send(_wire.ClientMessage(commit=commit))

    def _send_again(self) -> None:
        self._in_flight = None
        self._send_first()

    def _answered(self, seq: int) -> None:
        write = self._writes.pop(seq, None)
        if not write:
            return
        if self._in_flight == seq:
            self._in_flight = None
        if not self._writes:
            self._stop_retry()
        _end(write, None)
        self._send_first()

    def _settle(self, mark: int) -> None:
        """A snapshot has our writes up to this one: their events will not come.

        Only those that were sent: what never went out cannot be in there.
        """
        for seq, write in list(self._writes.items()):
            if seq > mark or not write.sent:
                break
            del self._writes[seq]
            _end(write, None)
        if not self._writes:
            self._stop_retry()

    def on_nack(self, nack: _wire.Nack) -> None:
        """The server did not take a write: not now, or never."""
        write = self._writes.get(nack.client_seq)
        if not write:
            return
        if self._in_flight == nack.client_seq:
            self._in_flight = None
        if nack.reason == _wire.NackReason.UNAVAILABLE:
            write.tries = 0  # an answer, and it explains the silence before it
            self._arm_retry()
            return
        if nack.reason == _wire.NackReason.NOT_JOINED:
            write.tries += 1
            self._arm_retry()
            return
        del self._writes[nack.client_seq]
        if not self._writes:
            self._stop_retry()
        _end(write, _refusal(nack.reason))
        self._send_first()

    def _arm_retry(self) -> None:
        if self._closed or self._retry:
            return

        def look() -> None:
            self._retry = None
            if self._writes:
                self._look_after_first()
                self._arm_retry()

        self._retry = self._world.later(RETRY, look)

    def _look_after_first(self) -> None:
        """A write has gone unanswered for a while.

        First ask with a Ping. What we send arrives in order, so its Pong says that the server has
        read the write, and only then another copy makes sense. A connection that is dead shows by
        that too.
        """
        if self._in_flight is not None:
            if self._ping is None:
                self._ping = self._link.ping(self._line)
                return
            if not self._read:
                return
            # Not while events arrive: they come in order, and the answer may be behind them.
            if (write := self._writes.get(self._in_flight)) and self._cursor == self._cursor_then:
                write.tries += 1
        self._send_again()
        if self._in_flight is not None:
            self._ping = self._link.ping(self._line)

    def on_pong(self, ping: str) -> None:
        if ping == self._ping:
            self._read = True

    def _stop_retry(self) -> None:
        if self._retry:
            self._retry.cancel()
        self._retry = None

    # ===== the end =====

    def leave(self) -> None:
        """Go for good."""
        line = self._line
        self._shut_down(left())
        if line:
            self._link.remove(line)

    def refuse(self, err: AetherError) -> None:
        """We may not be here any more, or not at all."""
        if not self._closed:
            self.error = err
            self._shut_down(err)

    def _shut_down(self, err: AetherError) -> None:
        if self._closed:
            return
        self._closed = True
        self._forget_line()
        self._stop_retry()
        if self._reconnect:
            self._reconnect.cancel()
        self._reconnect = None
        writes, self._writes = self._writes, {}
        for write in writes.values():
            _end(write, err)
        self._tell_status()


def _end(write: _Write, err: AetherError | None) -> None:
    for done in write.done:
        done(err)


def left() -> AetherError:
    return AetherError("INVALID_REQUEST", "you have left this room")


def _removed() -> AetherError:
    return AetherError("NOT_ALLOWED", "removed from the room")


def _refusal(reason: int) -> AetherError:
    if reason == _wire.NackReason.INVALID:
        return AetherError("INVALID_REQUEST", "Aether refuses this write: it can never work")
    if reason in (_wire.NackReason.PERMISSION_DENIED, _wire.NackReason.OVERRIDDEN):
        return AetherError("NOT_ALLOWED", "Aether refuses this write: this backend may not do it")
    return AetherError("UNAVAILABLE", "Aether did not take this write", retryable=True)
