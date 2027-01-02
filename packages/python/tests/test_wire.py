"""Our own reader and writer against Google's, and the rules for what events add up to."""

import json
import random
from dataclasses import fields, is_dataclass
from typing import Any

import pytest

from aether_rt import _wire
from aether_rt._state import State

from .protoc import ROOT, theirs, to_bytes

# What ours leaves out on purpose, by message.
LEFT_OUT = {
    "ClientMessage": {"broadcast"},
    "Joined": {"presence_interval_seconds"},
    "Event": {"server_time"},
}


def messages() -> dict[str, type]:
    """Return every message of ours. In ``proto/``, a map's entries have no name of their own."""
    return {
        name: kind
        for name, kind in vars(_wire).items()
        if isinstance(kind, type) and is_dataclass(kind) and not name.startswith("_")
    }


@pytest.mark.parametrize("name", sorted(messages()))
def test_has_the_fields_of_the_proto_file(name: str) -> None:
    ours = {f.metadata["wire"].number: f for f in fields(messages()[name])}
    known = {f.name: f for f in theirs(name).DESCRIPTOR.fields}
    assert {f.name for f in ours.values()} == set(known) - LEFT_OUT.get(name, set())
    for number, field in ours.items():
        their = known[field.name]
        wire = field.metadata["wire"]
        assert their.number == number
        # A oneof of theirs is one of ours, and nothing else is.
        assert wire.one_of == (their.containing_oneof is not None)
        assert wire.many == (their.is_repeated and not wire.table)


def some(descriptor: Any, rng: random.Random, depth: int = 0) -> Any:
    """Make up a message of theirs, with any fields set or not, and any values."""
    message = theirs(descriptor.name)()
    left_out = LEFT_OUT.get(descriptor.name, set())
    for field in descriptor.fields:
        if field.name in left_out or rng.random() < 0.3:
            continue
        entry = field.message_type
        if entry and entry.GetOptions().map_entry:
            table = getattr(message, field.name)
            value = entry.fields_by_name["value"]
            for _ in range(rng.randrange(3)):
                key = text(rng)
                if value.message_type:
                    table[key].CopyFrom(some(value.message_type, rng, depth + 1))
                else:
                    table[key] = scalar(value, rng)
        elif entry:
            getattr(message, field.name).CopyFrom(some(entry, rng, depth + 1))
        elif field.is_repeated:
            getattr(message, field.name).extend(scalar(field, rng) for _ in range(rng.randrange(4)))
        else:
            setattr(message, field.name, scalar(field, rng))
    return message


def text(rng: random.Random) -> str:
    return "".join(rng.choices("ab ü€😀\0", k=rng.choice([0, 1, 5, 200])))


def scalar(field: Any, rng: random.Random) -> Any:
    match field.type:
        case field.TYPE_STRING:
            return text(rng)
        case field.TYPE_BYTES:
            return rng.randbytes(rng.choice([0, 3, 300]))
        case field.TYPE_BOOL:
            return rng.random() < 0.5
        case field.TYPE_FLOAT:
            return rng.choice([0.0, 0.5, -1.25])
        case field.TYPE_ENUM:
            return rng.choice([v.number for v in field.enum_type.values])
        case field.TYPE_UINT32:
            return rng.choice([0, 1, 127, 128, 2**32 - 1])
        case field.TYPE_UINT64:
            return rng.choice([0, 1, 2**32, 2**64 - 1])
    raise AssertionError(field.type)


@pytest.mark.parametrize("name", ["ClientMessage", "ServerMessage"])
def test_reads_and_writes_what_protobuf_does(name: str) -> None:
    rng = random.Random(7)
    kind, other = messages()[name], theirs(name)
    for _ in range(1_000):
        message = some(other.DESCRIPTOR, rng)
        ours: Any = _wire.decode(kind, message.SerializeToString())
        assert other.FromString(_wire.encode(ours)) == message
        assert _wire.decode(kind, _wire.encode(ours)) == ours


def test_passes_over_what_it_does_not_know() -> None:
    newer = b"\x98\x06\x07" + b"\xa1\x06" + bytes(8) + b"\xa5\x06" + bytes(4) + b"\xaa\x06\x02hi"
    pong = to_bytes("ServerMessage", {"pong": {"id": "1"}})
    assert _wire.decode(_wire.ServerMessage, newer + pong + newer).pong == _wire.Pong("1")
    assert _wire.decode(_wire.ServerMessage, newer) == _wire.ServerMessage()


def test_of_several_that_exclude_each_other_the_last_counts() -> None:
    one = to_bytes("ServerMessage", {"pong": {"id": "1"}})
    two = to_bytes("ServerMessage", {"nack": {"roomId": "r"}})
    both = _wire.decode(_wire.ServerMessage, one + two)
    assert both == _wire.ServerMessage(nack=_wire.Nack("r"))


def test_says_when_bytes_make_no_sense() -> None:
    whole = to_bytes("ServerMessage", {"event": {"roomId": "r", "roomSeq": "300"}})
    for cut in range(1, len(whole)):
        with pytest.raises(_wire.WireError):
            _wire.decode(_wire.ServerMessage, whole[:cut])
    for nonsense in (b"\x0b", b"\x08\x01", b"\xff" * 20, b"\x3a\x03\x0a\x01\xff"):
        with pytest.raises(_wire.WireError):
            _wire.decode(_wire.ServerMessage, nonsense)


def test_never_shows_the_token_when_it_is_printed() -> None:
    message = _wire.ClientMessage(refresh=_wire.Refresh("eyJ.secret"))
    assert "secret" not in repr(message)


GOLDEN = ROOT / "testdata" / "golden"


def cases(name: str) -> list[dict[str, Any]]:
    return list(json.loads((GOLDEN / name).read_text())["cases"])


@pytest.mark.parametrize("case", cases("classroom.json"), ids=lambda c: c["name"])
def test_events_add_up_to_the_same_as_in_go_and_typescript(case: dict[str, Any]) -> None:
    def room(data: dict[str, Any]) -> _wire.RoomState:
        return _wire.decode(_wire.RoomState, to_bytes("RoomState", data))

    state = State(room(case["snapshot"]) if "snapshot" in case else None)
    for event in case["events"]:
        state.fold(_wire.decode(_wire.EventBody, to_bytes("EventBody", event)))
    pins = _wire.Overrides(state.pinned_slide, state.pinned_mutes)
    now = _wire.RoomState(
        state.entries,
        state.slide,
        state.mutes,
        state.raised_hands,
        pins if pins != _wire.Overrides() else None,
        state.removed,
    )
    assert now == room(case["expected"])


@pytest.mark.parametrize("case", cases("roomcore.json"), ids=lambda c: c["name"])
def test_values_are_those_set_last(case: dict[str, Any]) -> None:
    state = State()
    for event in case["events"]:
        kv = _wire.KeyValueSet(event["key"], event["value"].encode())
        state.fold(_wire.EventBody(kv_set=kv))
    assert {k: v.decode() for k, v in state.entries.items()} == case["expected"]
