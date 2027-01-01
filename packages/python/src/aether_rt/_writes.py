"""What a backend can write into a room, and whether it can be right.

Aether takes a field that is not there for its zero value: the wrong slide, and no error. So what
goes in is looked at here.
"""

import base64
from typing import Any

from . import _wire
from ._errors import AetherError

# What an event may have, in bytes, the same as the server's limit. It hangs up on a request that is
# far bigger, and that would look as if it were down. In a live room it would hang up on all rooms.
MAX_BYTES = 64 * 1024


def check_room(room_id: str) -> None:
    """Raise if this cannot be the id of a room. All rooms that we are in would suffer from it."""
    _text(room_id, "the id of the room must be a text")
    if not room_id:
        raise invalid("the id of the room is missing")
    if (size := len(room_id.encode())) > MAX_BYTES:
        raise invalid(f"the id of the room has {size} bytes, and {MAX_BYTES} is the limit")


def slide(deck_id: str, slide_index: int) -> _wire.EventBody:
    _text(deck_id, "deck_id must be a text")
    if type(slide_index) is not int or not 0 <= slide_index < 2**32:
        raise invalid("slide_index must be a whole number from 0 up")
    return _within("deck_id has", _wire.EventBody(slide_set=_wire.SlideSet(deck_id, slide_index)))


def muted(participant_id: str, muted: bool) -> _wire.EventBody:
    _about(participant_id, muted)
    return _within(_ID, _wire.EventBody(mute_set=_wire.MuteSet(participant_id, muted)))


def hand(participant_id: str, raised: bool) -> _wire.EventBody:
    _about(participant_id, raised)
    return _within(_ID, _wire.EventBody(hand_raise=_wire.HandRaise(participant_id, raised)))


def removal(participant_id: str, *, removed: bool) -> _wire.EventBody:
    _about(participant_id, removed)
    return _within(_ID, _wire.EventBody(removal_set=_wire.RemovalSet(participant_id, removed)))


def value(key: str, value: str | bytes) -> _wire.EventBody:
    _text(key, "key must be a text")
    if not key:
        raise invalid("key must be a text")
    try:
        data = value.encode() if isinstance(value, str) else memoryview(value).tobytes()
    except (TypeError, UnicodeEncodeError):
        raise invalid("value must be a text or bytes") from None
    return _within("key and value have", _wire.EventBody(kv_set=_wire.KeyValueSet(key, data)))


def as_json(body: _wire.EventBody) -> dict[str, Any]:
    """Return it as Protobuf writes it in JSON, for ``/v1/commit``."""
    if it := body.slide_set:
        return {"slideSet": {"deckId": it.deck_id, "slideIndex": it.slide_index}}
    if mute := body.mute_set:
        return {"muteSet": {"participantId": mute.participant_id, "muted": mute.muted}}
    if hand := body.hand_raise:
        return {"handRaise": {"participantId": hand.participant_id, "raised": hand.raised}}
    if removal := body.removal_set:
        who, removed = removal.participant_id, removal.removed
        return {"removalSet": {"participantId": who, "removed": removed}}
    assert body.kv_set
    data = base64.b64encode(body.kv_set.value).decode()
    return {"kvSet": {"key": body.kv_set.key, "value": data}}


def _about(participant_id: str, flag: bool) -> None:
    _text(participant_id, "participant_id is missing")
    if not participant_id:
        raise invalid("participant_id is missing")
    if not isinstance(flag, bool):
        raise invalid("it takes True or False")


_ID = "participant_id has"


def _within(what: str, body: _wire.EventBody) -> _wire.EventBody:
    if (size := len(_wire.encode(body))) > MAX_BYTES:
        raise invalid(f"{what} {size} bytes, and {MAX_BYTES} is the limit")
    return body


def _text(text: str, otherwise: str) -> None:
    try:
        str.encode(text)
    except (TypeError, UnicodeEncodeError):  # not a text, or half a character
        raise invalid(otherwise) from None


def invalid(message: str) -> AetherError:
    return AetherError("INVALID_REQUEST", message)
