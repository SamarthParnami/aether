"""What a room's events add up to.

The same rules as in Go and TypeScript: ``testdata/golden`` holds all three to them. Nobody's
permission is looked at here, because whatever is in the log counts.
"""

from . import _wire


class State:
    """How a room is. It starts empty, or as a snapshot says."""

    def __init__(self, snapshot: _wire.RoomState | None = None) -> None:
        state = snapshot or _wire.RoomState()
        overrides = state.overrides or _wire.Overrides()
        self.entries = state.entries
        self.slide = state.slide  # as set last; see effective_slide
        self.mutes = state.mutes  # as set last; see muted
        self.raised_hands = state.raised_hands
        self.removed = state.removed
        self.pinned_slide = overrides.slide if overrides.slide and overrides.slide.slide else None
        self.pinned_mutes = overrides.mutes

    def effective_slide(self) -> _wire.SlideSet | None:
        """Return the slide to show: the pinned one if there is a pin."""
        return self.pinned_slide.slide if self.pinned_slide else self.slide

    def muted(self) -> list[str]:
        """Return who is muted now, by id: a pin counts more than what was set."""
        pinned = {who: pin.muted for who, pin in self.pinned_mutes.items()}
        return sorted(who for who, muted in (self.mutes | pinned).items() if muted)

    def fold(self, body: _wire.EventBody) -> None:
        """Add an event. One of a kind that this version does not know changes nothing."""
        if kv := body.kv_set:
            self.entries[kv.key] = kv.value
        elif body.slide_set:
            self.slide = body.slide_set
        elif (mute := body.mute_set) and mute.participant_id:
            self.mutes[mute.participant_id] = mute.muted
        elif hand := body.hand_raise:
            _keep(self.raised_hands, hand.participant_id, there=hand.raised)
        elif removal := body.removal_set:
            if removal.removed:  # their hand goes down with them
                _keep(self.raised_hands, removal.participant_id, there=False)
            _keep(self.removed, removal.participant_id, there=removal.removed)
        elif override := body.admin_override:
            self._pin(override)

    def _pin(self, override: _wire.AdminOverride) -> None:
        """Pin or release. What is set goes on underneath, so a release brings back the latest."""
        if override.slide:
            self.pinned_slide = _wire.SlideOverride(override.slide, override.reason)
        elif (mute := override.mute) and mute.participant_id:
            pin = _wire.MuteOverride(mute.muted, override.reason)
            self.pinned_mutes[mute.participant_id] = pin
        elif release := override.release:
            if release.slide:
                self.pinned_slide = None
            elif release.mute_participant_id is not None:
                self.pinned_mutes.pop(release.mute_participant_id, None)


def _keep(people: list[str], who: str, *, there: bool) -> None:
    """Put somebody at the end of the list, or take them out. Who is in it already stays put."""
    if who and (who in people) != there:
        people.append(who) if there else people.remove(who)
