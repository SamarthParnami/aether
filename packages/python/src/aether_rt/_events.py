"""What a live room tells you: its events, its signals, and how it is now."""

from dataclasses import dataclass
from typing import Literal, TypeAlias

from . import _wire
from ._state import State


@dataclass(frozen=True, slots=True)
class Slide:
    """A slide of a deck. ``slide_index`` counts from 0."""

    deck_id: str
    slide_index: int


@dataclass(frozen=True, slots=True)
class RoomState:
    """How a room is now, with what an admin has pinned counted in."""

    slide: Slide | None
    """The slide that everybody sees."""
    muted: tuple[str, ...]
    """Who is muted, in the order of their ids."""
    raised_hands: tuple[str, ...]
    """Whose hand is up, the first one first."""
    removed: tuple[str, ...]
    """Who was taken out of the room."""


@dataclass(frozen=True, slots=True, kw_only=True)
class _Event:
    seq: int
    """Counts the events of this room, from 1."""
    own: bool
    """You wrote it yourself, through this client."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SlideChanged(_Event):
    """Somebody turned to a slide."""

    deck_id: str
    slide_index: int


@dataclass(frozen=True, slots=True, kw_only=True)
class MutedChanged(_Event):
    """Somebody was muted, or may speak again."""

    participant_id: str
    muted: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class HandChanged(_Event):
    """A hand went up or down."""

    participant_id: str
    raised: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class ValueChanged(_Event):
    """Somebody set a value."""

    key: str
    value: bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class RemovedChanged(_Event):
    """Somebody was taken out of the room, or may come in again."""

    participant_id: str
    removed: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class SlidePinned(_Event):
    """An admin holds the room on this slide, whatever the tutor turns to."""

    deck_id: str
    slide_index: int
    reason: str


@dataclass(frozen=True, slots=True, kw_only=True)
class SlideUnpinned(_Event):
    """The room follows the tutor again."""

    reason: str


@dataclass(frozen=True, slots=True, kw_only=True)
class MutePinned(_Event):
    """An admin has muted somebody, or lets them speak, whatever the tutor says."""

    participant_id: str
    muted: bool
    reason: str


@dataclass(frozen=True, slots=True, kw_only=True)
class MuteUnpinned(_Event):
    """What the tutor says counts again."""

    participant_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class Reset:
    """Some events will not come. ``state()`` is right: read it again.

    You were away for very long, or nothing at all had happened in the room before you lost the
    connection, or your loop is so slow that too many events waited for it.
    """


RoomEvent: TypeAlias = (
    SlideChanged
    | MutedChanged
    | HandChanged
    | ValueChanged
    | RemovedChanged
    | SlidePinned
    | SlideUnpinned
    | MutePinned
    | MuteUnpinned
    | Reset
)
"""Something that happened in the room, and is part of it for good.

There may be new ones one day: leave alone what you do not know.
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class _Signal:
    client_id: str
    """The connection that it comes from. Somebody with two tabs has two."""


@dataclass(frozen=True, slots=True, kw_only=True)
class CursorSignal(_Signal):
    """Where somebody points, from 0 (left, top) to 1 (right, bottom)."""

    participant_id: str
    x: float
    y: float
    slide_index: int
    hidden: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class PresenceSignal(_Signal):
    """Somebody is there, or is leaving."""

    participant_id: str
    name: str
    role: Literal["student", "tutor", "admin"] | None
    leaving: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class ValueSignal(_Signal):
    """Something of your own."""

    key: str
    value: bytes


RoomSignal: TypeAlias = CursorSignal | PresenceSignal | ValueSignal
"""Something quick that may also get lost, and that the room does not keep."""


def room_state(state: State) -> RoomState:
    slide = state.effective_slide()
    return RoomState(
        slide=Slide(slide.deck_id, slide.slide_index) if slide else None,
        muted=tuple(state.muted()),
        raised_hands=tuple(state.raised_hands),
        removed=tuple(state.removed),
    )


def room_event(event: _wire.Event, *, own: bool) -> RoomEvent | None:
    """Return None for a kind that only a newer version knows."""
    body, seq = event.body or _wire.EventBody(), event.room_seq
    if slide := body.slide_set:
        return SlideChanged(seq=seq, own=own, deck_id=slide.deck_id, slide_index=slide.slide_index)
    if mute := body.mute_set:
        return MutedChanged(seq=seq, own=own, participant_id=mute.participant_id, muted=mute.muted)
    if hand := body.hand_raise:
        return HandChanged(seq=seq, own=own, participant_id=hand.participant_id, raised=hand.raised)
    if kv := body.kv_set:
        return ValueChanged(seq=seq, own=own, key=kv.key, value=kv.value)
    if removal := body.removal_set:
        who, removed = removal.participant_id, removal.removed
        return RemovedChanged(seq=seq, own=own, participant_id=who, removed=removed)
    return _pin(body.admin_override, seq, own=own) if body.admin_override else None


def _pin(override: _wire.AdminOverride, seq: int, *, own: bool) -> RoomEvent | None:
    reason = override.reason
    if slide := override.slide:
        deck, index = slide.deck_id, slide.slide_index
        return SlidePinned(seq=seq, own=own, deck_id=deck, slide_index=index, reason=reason)
    if mute := override.mute:
        who, muted = mute.participant_id, mute.muted
        return MutePinned(seq=seq, own=own, participant_id=who, muted=muted, reason=reason)
    if not (release := override.release):
        return None
    if release.slide is not None:
        return SlideUnpinned(seq=seq, own=own, reason=reason)
    if release.mute_participant_id is not None:
        who = release.mute_participant_id
        return MuteUnpinned(seq=seq, own=own, participant_id=who, reason=reason)
    return None


_ROLES: dict[int, Literal["student", "tutor", "admin"]] = {
    _wire.Role.STUDENT: "student",
    _wire.Role.TEACHER: "tutor",
    _wire.Role.ADMIN: "admin",
}


def room_signal(signal: _wire.Ephemeral) -> RoomSignal | None:
    """Return None for a kind that only a newer version knows."""
    body, client_id = signal.body or _wire.EphemeralBody(), signal.origin_client_id
    if cursor := body.cursor:
        return CursorSignal(
            client_id=client_id,
            participant_id=cursor.participant_id,
            x=cursor.x,
            y=cursor.y,
            slide_index=cursor.slide_index,
            hidden=cursor.hidden,
        )
    if presence := body.presence:
        return PresenceSignal(
            client_id=client_id,
            participant_id=presence.participant_id,
            name=presence.display_name,
            role=_ROLES.get(presence.role),
            leaving=presence.leaving,
        )
    if kv := body.kv_set:
        return ValueSignal(client_id=client_id, key=kv.key, value=kv.value)
    return None
