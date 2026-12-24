import {
  MEDIA_SOURCES,
  type MediaEvent,
  type MediaSnapshot,
  type RemoteParticipant,
} from './types.js';

export const EMPTY_SNAPSHOT: MediaSnapshot = {
  state: 'disconnected',
  endReason: undefined,
  local: { microphone: false, camera: false },
  remoteParticipants: [],
};

const sameParticipant = (a: RemoteParticipant, b: RemoteParticipant): boolean =>
  a.id === b.id &&
  a.identity === b.identity &&
  a.name === b.name &&
  a.tracks.length === b.tracks.length &&
  a.tracks.every((t, i) => t.source === b.tracks[i]?.source && t.track === b.tracks[i]?.track);

/**
 * `next`, reusing every part of `prev` that did not change, and `prev` itself if nothing did.
 * Adapters rebuild their view from the vendor on each event, so stable references start here.
 */
export function shareSnapshot(prev: MediaSnapshot, next: MediaSnapshot): MediaSnapshot {
  const known = new Map(prev.remoteParticipants.map((p) => [p.id, p]));
  const participants = next.remoteParticipants.map((p) => {
    const old = known.get(p.id);
    return old && sameParticipant(old, p) ? old : p;
  });
  const sameList =
    participants.length === prev.remoteParticipants.length &&
    participants.every((p, i) => p === prev.remoteParticipants[i]);
  const sameLocal = MEDIA_SOURCES.every((s) => prev.local[s] === next.local[s]);
  if (sameList && sameLocal && prev.state === next.state && prev.endReason === next.endReason) {
    return prev;
  }
  return {
    ...next,
    local: sameLocal ? prev.local : next.local,
    remoteParticipants: sameList ? prev.remoteParticipants : participants,
  };
}

export function diffSnapshots(prev: MediaSnapshot, next: MediaSnapshot): MediaEvent[] {
  const events: MediaEvent[] = [];
  if (prev.state !== next.state || prev.endReason !== next.endReason) {
    events.push({ type: 'state', state: next.state, endReason: next.endReason });
  }
  for (const source of MEDIA_SOURCES) {
    const enabled = next.local[source];
    if (prev.local[source] !== enabled) events.push({ type: 'localMedia', source, enabled });
  }
  const before = new Map(prev.remoteParticipants.map((p) => [p.id, p]));
  const after = new Map(next.remoteParticipants.map((p) => [p.id, p]));
  for (const p of before.values()) {
    const now = after.get(p.id);
    for (const track of p.tracks) {
      if (!now?.tracks.some((t) => t.track === track.track)) {
        events.push({ type: 'trackRemoved', participant: now ?? p, track });
      }
    }
    if (!now) events.push({ type: 'participantLeft', participant: p });
  }
  for (const p of after.values()) {
    const old = before.get(p.id);
    if (!old) events.push({ type: 'participantJoined', participant: p });
    for (const track of p.tracks) {
      if (!old?.tracks.some((t) => t.track === track.track)) {
        events.push({ type: 'trackAdded', participant: p, track });
      }
    }
  }
  return events;
}
