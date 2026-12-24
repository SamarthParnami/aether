/**
 * LiveKit adapter. The app injects the vendor client, so this package has no LiveKit dependency:
 *
 * ```ts
 * import { Room } from 'livekit-client';
 * const provider = liveKitProvider({ createRoom: () => new Room() });
 * ```
 *
 * NOT YET RUN AGAINST A REAL SERVER, only against a fake. Names were checked on 2026-12-25 against
 * the v2.26.3 reference:
 * - https://docs.livekit.io/reference/client-sdk-js/classes/Room.html
 * - https://docs.livekit.io/reference/client-sdk-js/classes/LocalParticipant.html
 * - https://docs.livekit.io/reference/client-sdk-js/classes/RemoteParticipant.html
 * - https://docs.livekit.io/reference/client-sdk-js/classes/RemoteTrackPublication.html
 * - https://docs.livekit.io/reference/client-sdk-js/enums/RoomEvent.html
 * - https://docs.livekit.io/reference/client-sdk-js/enums/ConnectionState.html
 *
 * `Room.off` is not in that reference. It comes from the emitter Room extends:
 * https://github.com/livekit/client-sdk-js/blob/main/src/room/CoreRoom.ts
 */
import {
  listenerBag,
  type OpenSession,
  type SessionOptions,
  SessionProvider,
  type VendorEmitter,
} from './provider.js';
import type { MediaProvider, MediaSource, MediaTrack, RemoteParticipant } from './types.js';

/** The members of a LiveKit `TrackPublication` this adapter reads. */
export interface LiveKitPublication {
  /** `Track.Source`: `'microphone'`, `'camera'`, `'screen_share'`, … */
  readonly source: string;
  readonly isMuted: boolean;
  /** Undefined until subscribed. */
  readonly track?: { readonly mediaStreamTrack: MediaStreamTrack } | undefined;
}

export interface LiveKitParticipant {
  readonly identity: string;
  readonly name?: string | undefined;
  readonly trackPublications: ReadonlyMap<string, LiveKitPublication>;
}

/** The string values of the `RoomEvent` members this adapter listens to. */
export type LiveKitRoomEvent = 'disconnected' | (typeof CHANGE_EVENTS)[number];

/** The members of a LiveKit `Room` this adapter uses. */
export interface LiveKitRoom extends VendorEmitter<LiveKitRoomEvent> {
  /** `ConnectionState`. */
  readonly state: string;
  readonly remoteParticipants: ReadonlyMap<string, LiveKitParticipant>;
  readonly localParticipant: {
    readonly isMicrophoneEnabled: boolean;
    readonly isCameraEnabled: boolean;
    setMicrophoneEnabled(enabled: boolean): Promise<unknown>;
    setCameraEnabled(enabled: boolean): Promise<unknown>;
  };
  connect(url: string, token: string): Promise<void>;
  disconnect(): Promise<void>;
}

const CHANGE_EVENTS = [
  'connectionStateChanged',
  'participantConnected',
  'participantDisconnected',
  'participantNameChanged',
  'trackSubscribed',
  'trackUnsubscribed',
  'trackMuted',
  'trackUnmuted',
  'localTrackPublished',
  'localTrackUnpublished',
] as const;

/**
 * `DisconnectReason` values that are a decision about this user rather than a fault. Numbers from
 * https://docs.livekit.io/reference/client-sdk-js/enums/DisconnectReason.html, except ROOM_CLOSED,
 * which only the protocol lists:
 * https://github.com/livekit/protocol/blob/main/protobufs/livekit_models.proto
 */
const REMOVED_REASONS: ReadonlySet<number | undefined> = new Set([
  2, // DUPLICATE_IDENTITY
  4, // PARTICIPANT_REMOVED
  5, // ROOM_DELETED
  10, // ROOM_CLOSED
]);

const isMediaSource = (source: string): source is MediaSource =>
  source === 'microphone' || source === 'camera';

function toParticipant(p: LiveKitParticipant): RemoteParticipant {
  const tracks: MediaTrack[] = [];
  for (const { source, isMuted, track } of p.trackPublications.values()) {
    if (track && !isMuted && isMediaSource(source)) {
      tracks.push({ source, track: track.mediaStreamTrack });
    }
  }
  return { id: p.identity, identity: p.identity, name: p.name, tracks };
}

export interface LiveKitProviderOptions extends SessionOptions {
  /** Called once per connect; must return a new `Room` each time. */
  createRoom: () => LiveKitRoom;
}

export function liveKitProvider({ createRoom, ...options }: LiveKitProviderOptions): MediaProvider {
  const open: OpenSession = ({ url, token }, hooks) => {
    if (url === undefined) throw new Error('media: livekit needs credentials.url');
    const room = createRoom();
    const local = room.localParticipant;
    const { listen, detach } = listenerBag();
    for (const event of CHANGE_EVENTS) listen(room, event, () => hooks.changed());
    listen(room, 'trackMuted', ({ source }: LiveKitPublication, by: unknown) => {
      if (by === local && isMediaSource(source)) hooks.muted(source);
    });
    listen(room, 'disconnected', (reason?: number) =>
      hooks.ended(REMOVED_REASONS.has(reason) ? 'removed' : 'failed'),
    );
    return {
      connect: () => room.connect(url, token),
      disconnect: () => room.disconnect(),
      setEnabled: (source, enabled) =>
        source === 'microphone'
          ? local.setMicrophoneEnabled(enabled)
          : local.setCameraEnabled(enabled),
      read: () => ({
        // 'signalReconnecting' counts as connected: only signalling dropped, media still flows.
        state: room.state === 'reconnecting' ? 'reconnecting' : 'connected',
        local: { microphone: local.isMicrophoneEnabled, camera: local.isCameraEnabled },
        remoteParticipants: [...room.remoteParticipants.values()].map(toParticipant),
      }),
      detach,
    };
  };
  return new SessionProvider('livekit', open, options);
}
