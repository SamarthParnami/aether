"""The messages of the WebSocket, and how they are written in bytes.

They are those of ``proto/aether/v1``, in Protobuf's format. There are few of them and they only
ever grow, so this package has its own small reader and writer instead of a dependency on one that
may not fit in with yours. The tests hold both against ``protoc``'s own, field by field.
"""

import struct
from collections.abc import Callable
from dataclasses import dataclass, field, fields
from enum import IntEnum
from functools import cache
from typing import Any, NamedTuple, TypeVar, cast

M = TypeVar("M")

_VARINT, _FIXED64, _BYTES, _FIXED32 = 0, 1, 2, 5


class WireError(ValueError):
    """These bytes are not one of our messages."""


class _Field(NamedTuple):
    """How one field is written. ``read`` and ``write`` are for a single value of it."""

    number: int
    wire_type: int
    read: Callable[[Any], Any]
    write: Callable[[Any], bytes]
    many: bool = False
    table: bool = False
    one_of: bool = False  # at most one of these is set in a message: the last one counts


def _varint(n: int) -> bytes:
    out = bytearray()
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _sized(data: bytes) -> bytes:
    return _varint(len(data)) + data


def _text(data: bytes) -> str:
    try:
        return data.decode()
    except UnicodeDecodeError:
        raise WireError("a text that is not UTF-8") from None


def _int(number: int, *, one_of: bool = False) -> Any:
    wire = _Field(number, _VARINT, lambda n: n, _varint, one_of=one_of)
    return field(default=None if one_of else 0, metadata={"wire": wire})


def _bool(number: int, *, one_of: bool = False) -> Any:
    wire = _Field(number, _VARINT, bool, lambda b: _varint(int(b)), one_of=one_of)
    return field(default=None if one_of else False, metadata={"wire": wire})


def _str(number: int, *, one_of: bool = False, many: bool = False) -> Any:
    wire = _Field(number, _BYTES, _text, lambda s: _sized(s.encode()), many, one_of=one_of)
    if many:
        return field(default_factory=list, metadata={"wire": wire})
    return field(default=None if one_of else "", metadata={"wire": wire})


def _data(number: int) -> Any:
    return field(default=b"", metadata={"wire": _Field(number, _BYTES, bytes, _sized)})


def _float(number: int) -> Any:
    wire = _Field(
        number, _FIXED32, lambda b: struct.unpack("<f", b)[0], lambda x: struct.pack("<f", x)
    )
    return field(default=0.0, metadata={"wire": wire})


def _message(number: int, kind: type, *, one_of: bool = False) -> Any:
    wire = _Field(
        number, _BYTES, lambda b: decode(kind, b), lambda m: _sized(encode(m)), one_of=one_of
    )
    return field(default=None, metadata={"wire": wire})


def _table(number: int, entry: type) -> Any:
    """Return a map by text. ``entry`` has its key in field 1 and its value in field 2."""
    wire = _Field(
        number,
        _BYTES,
        lambda b: decode(entry, b),
        lambda item: _sized(encode(entry(*item), all_fields=True)),
        table=True,
    )
    return field(default_factory=dict, metadata={"wire": wire})


@cache
def _layout(kind: Any) -> dict[int, tuple[str, _Field]]:
    return {f.metadata["wire"].number: (f.name, f.metadata["wire"]) for f in fields(kind)}


def encode(message: Any, *, all_fields: bool = False) -> bytes:
    """Write a message. Like ``protoc``'s, it leaves out what has its zero value."""
    out = bytearray()
    for number, (name, wire) in _layout(cast(Any, type(message))).items():
        value = getattr(message, name)
        tag = _varint(number << 3 | wire.wire_type)
        if wire.many or wire.table:
            for one in value.items() if wire.table else value:
                out += tag + wire.write(one)
        elif value if not (wire.one_of or all_fields) else value is not None:
            out += tag + wire.write(value)
    return bytes(out)


def decode(kind: type[M], data: bytes) -> M:
    """Read a message. Fields that this version does not know are passed over."""
    message, layout, at = kind(), _layout(cast(Any, kind)), 0
    while at < len(data):
        tag, at = _read_varint(data, at)
        value, at = _read_value(data, at, tag & 7)
        name, wire = layout.get(tag >> 3, ("", None))
        if wire is None:
            continue
        if wire.wire_type != tag & 7:
            raise WireError("a field of another type than it should have")
        value = wire.read(value)
        if wire.many:
            getattr(message, name).append(value)
        elif wire.table:
            getattr(message, name)[value.key] = value.value
        else:
            if wire.one_of:
                for other, its in layout.values():
                    if its.one_of:
                        setattr(message, other, None)
            setattr(message, name, value)
    return message


def _read_varint(data: bytes, at: int) -> tuple[int, int]:
    n = 0
    for shift in range(0, 70, 7):
        if at >= len(data):
            raise WireError("cut short")
        byte = data[at]
        at += 1
        n |= (byte & 0x7F) << shift
        if byte < 0x80:
            return n & 0xFFFF_FFFF_FFFF_FFFF, at
    raise WireError("a number that does not end")


def _read_value(data: bytes, at: int, wire_type: int) -> tuple[Any, int]:
    if wire_type == _VARINT:
        return _read_varint(data, at)
    if wire_type == _BYTES:
        size, at = _read_varint(data, at)
    elif wire_type == _FIXED32:
        size = 4
    elif wire_type == _FIXED64:
        size = 8
    else:
        raise WireError("a kind of field that we never send")
    if at + size > len(data):
        raise WireError("cut short")
    return data[at : at + size], at + size


# ===== events.proto =====


@dataclass(slots=True)
class KeyValueSet:
    key: str = _str(1)
    value: bytes = _data(2)


@dataclass(slots=True)
class SlideSet:
    deck_id: str = _str(1)
    slide_index: int = _int(2)


@dataclass(slots=True)
class MuteSet:
    participant_id: str = _str(1)
    muted: bool = _bool(2)


@dataclass(slots=True)
class HandRaise:
    participant_id: str = _str(1)
    raised: bool = _bool(2)


@dataclass(slots=True)
class RemovalSet:
    participant_id: str = _str(1)
    removed: bool = _bool(2)


@dataclass(slots=True)
class OverrideRelease:
    slide: bool | None = _bool(1, one_of=True)
    mute_participant_id: str | None = _str(2, one_of=True)


@dataclass(slots=True)
class AdminOverride:
    reason: str = _str(1)
    slide: SlideSet | None = _message(2, SlideSet, one_of=True)
    mute: MuteSet | None = _message(3, MuteSet, one_of=True)
    release: OverrideRelease | None = _message(4, OverrideRelease, one_of=True)


@dataclass(slots=True)
class EventBody:
    """One of these, or none of them: then it is a kind that only a newer version knows."""

    kv_set: KeyValueSet | None = _message(1, KeyValueSet, one_of=True)
    slide_set: SlideSet | None = _message(2, SlideSet, one_of=True)
    mute_set: MuteSet | None = _message(3, MuteSet, one_of=True)
    hand_raise: HandRaise | None = _message(4, HandRaise, one_of=True)
    admin_override: AdminOverride | None = _message(5, AdminOverride, one_of=True)
    removal_set: RemovalSet | None = _message(6, RemovalSet, one_of=True)


@dataclass(slots=True)
class Cursor:
    participant_id: str = _str(1)
    x: float = _float(2)
    y: float = _float(3)
    slide_index: int = _int(4)
    hidden: bool = _bool(5)


class Role(IntEnum):
    STUDENT = 1
    TEACHER = 2
    ADMIN = 3


@dataclass(slots=True)
class Presence:
    participant_id: str = _str(1)
    display_name: str = _str(2)
    role: int = _int(3)
    leaving: bool = _bool(4)
    interval_seconds: int = _int(5)


@dataclass(slots=True)
class EphemeralBody:
    kv_set: KeyValueSet | None = _message(1, KeyValueSet, one_of=True)
    cursor: Cursor | None = _message(2, Cursor, one_of=True)
    presence: Presence | None = _message(3, Presence, one_of=True)


@dataclass(slots=True)
class SlideOverride:
    slide: SlideSet | None = _message(1, SlideSet)
    reason: str = _str(2)


@dataclass(slots=True)
class MuteOverride:
    muted: bool = _bool(1)
    reason: str = _str(2)


@dataclass(slots=True)
class _PinnedMute:
    key: str = _str(1)
    value: MuteOverride = field(
        default_factory=MuteOverride, metadata=_message(2, MuteOverride).metadata
    )


@dataclass(slots=True)
class Overrides:
    slide: SlideOverride | None = _message(1, SlideOverride)
    mutes: dict[str, MuteOverride] = _table(2, _PinnedMute)


@dataclass(slots=True)
class _Mute:
    key: str = _str(1)
    value: bool = _bool(2)


@dataclass(slots=True)
class RoomState:
    entries: dict[str, bytes] = _table(1, KeyValueSet)
    slide: SlideSet | None = _message(2, SlideSet)
    mutes: dict[str, bool] = _table(3, _Mute)
    raised_hands: list[str] = _str(4, many=True)
    overrides: Overrides | None = _message(5, Overrides)
    removed: list[str] = _str(6, many=True)


# ===== aether.proto: what we send =====


@dataclass(slots=True)
class Join:
    room_id: str = _str(1)
    from_seq: int = _int(2)
    session_nonce: str = _str(3)
    shared: bool = _bool(4)
    without_signals: bool = _bool(5)


@dataclass(slots=True)
class Commit:
    room_id: str = _str(1)
    client_seq: int = _int(2)
    body: EventBody | None = _message(3, EventBody)


@dataclass(slots=True)
class Leave:
    room_id: str = _str(1)


@dataclass(slots=True)
class Ping:
    id: str = _str(1)


@dataclass(slots=True)
class Refresh:
    token: str = field(default="", repr=False, metadata=_str(1).metadata)


@dataclass(slots=True)
class ClientMessage:
    """Without ``broadcast`` (3): a backend sends no signals."""

    join: Join | None = _message(1, Join, one_of=True)
    commit: Commit | None = _message(2, Commit, one_of=True)
    leave: Leave | None = _message(4, Leave, one_of=True)
    ping: Ping | None = _message(5, Ping, one_of=True)
    refresh: Refresh | None = _message(6, Refresh, one_of=True)


# ===== aether.proto: what comes =====


@dataclass(slots=True)
class Snapshot:
    room_seq: int = _int(1)
    state: RoomState | None = _message(2, RoomState)


@dataclass(slots=True)
class Joined:
    """Without ``presence_interval_seconds`` (6): nobody sees a backend among the people."""

    room_id: str = _str(1)
    client_id: str = _str(2)
    current_seq: int = _int(3)
    snapshot: Snapshot | None = _message(4, Snapshot)
    last_client_seq: int = _int(5)
    token_expires_in_seconds: int = _int(7)


@dataclass(slots=True)
class Event:
    """Without ``server_time`` (6), which no server sets."""

    room_id: str = _str(1)
    room_seq: int = _int(2)
    origin_client_id: str = _str(3)
    origin_client_seq: int = _int(4)
    body: EventBody | None = _message(5, EventBody)


@dataclass(slots=True)
class Ephemeral:
    room_id: str = _str(1)
    origin_client_id: str = _str(2)
    body: EphemeralBody | None = _message(3, EphemeralBody)


class NackReason(IntEnum):
    PERMISSION_DENIED = 1
    OVERRIDDEN = 2
    INVALID = 3
    RATE_LIMITED = 4
    NOT_JOINED = 5
    UNAVAILABLE = 6


@dataclass(slots=True)
class Nack:
    room_id: str = _str(1)
    client_seq: int = _int(2)
    reason: int = _int(3)


class Status(IntEnum):
    LIVE = 1
    FROZEN = 2


@dataclass(slots=True)
class RoomStatus:
    room_id: str = _str(1)
    status: int = _int(2)


class ErrorReason(IntEnum):
    REMOVED = 1
    JOIN_AGAIN = 2


@dataclass(slots=True)
class Error:
    code: str = _str(1)
    message: str = _str(2)
    reason: int = _int(3)
    room_id: str = _str(4)


@dataclass(slots=True)
class Pong:
    id: str = _str(1)


class RefreshRefusal(IntEnum):
    INVALID_TOKEN = 1
    OTHER_PERSON = 2
    NO_ACCESS = 3
    UNAVAILABLE = 4


@dataclass(slots=True)
class Refreshed:
    token_expires_in_seconds: int = _int(1)
    refusal: int = _int(2)


@dataclass(slots=True)
class ServerMessage:
    joined: Joined | None = _message(1, Joined, one_of=True)
    event: Event | None = _message(2, Event, one_of=True)
    ephemeral: Ephemeral | None = _message(3, Ephemeral, one_of=True)
    nack: Nack | None = _message(4, Nack, one_of=True)
    room_status: RoomStatus | None = _message(5, RoomStatus, one_of=True)
    error: Error | None = _message(6, Error, one_of=True)
    pong: Pong | None = _message(7, Pong, one_of=True)
    refreshed: Refreshed | None = _message(8, Refreshed, one_of=True)
