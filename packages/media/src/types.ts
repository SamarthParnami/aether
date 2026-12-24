/**
 * The provider-neutral media surface. An app (and {@link RedundantMedia}) talks to a
 * {@link MediaProvider}; which vendor carries the audio and video is an adapter detail.
 */

export type MediaSource = 'microphone' | 'camera';

export const MEDIA_SOURCES: readonly MediaSource[] = ['microphone', 'camera'];

/** What a vendor needs to join. `url` is required by LiveKit and unused by Dyte. */
export interface MediaCredentials {
  readonly token: string;
  readonly url?: string;
}

/** `reconnecting` means the vendor SDK is recovering by itself; `disconnected` means it is not. */
export type MediaConnectionState = 'disconnected' | 'connecting' | 'connected' | 'reconnecting';

/**
 * Why a session ended when we did not ask it to. `removed` is a decision (kicked, room closed, same
 * identity joined elsewhere), so reconnecting would be wrong; `failed` is trouble, so it is not.
 */
export type EndReason = 'removed' | 'failed';

/** Whether we are sending each source right now, as the vendor reports it. */
export type LocalMedia = Readonly<Record<MediaSource, boolean>>;

/** A remote track that can be rendered. A muted or unsubscribed track is absent, not flagged. */
export interface MediaTrack {
  readonly source: MediaSource;
  readonly track: MediaStreamTrack;
}

export interface RemoteParticipant {
  /** Unique within one provider's session; use it as a list key. */
  readonly id: string;
  /** The app's own id for this person, the same whichever provider carries them. */
  readonly identity: string;
  readonly name: string | undefined;
  readonly tracks: readonly MediaTrack[];
}

export interface MediaSnapshot {
  readonly state: MediaConnectionState;
  /** Why the last session ended, until the next connect or disconnect. Unset if we ended it. */
  readonly endReason: EndReason | undefined;
  readonly local: LocalMedia;
  readonly remoteParticipants: readonly RemoteParticipant[];
}

/** Derived from consecutive snapshots, so events and {@link MediaProvider.getSnapshot} agree. */
export type MediaEvent =
  | { type: 'state'; state: MediaConnectionState; endReason: EndReason | undefined }
  | { type: 'localMedia'; source: MediaSource; enabled: boolean }
  | { type: 'participantJoined'; participant: RemoteParticipant }
  | { type: 'participantLeft'; participant: RemoteParticipant }
  | { type: 'trackAdded'; participant: RemoteParticipant; track: MediaTrack }
  | { type: 'trackRemoved'; participant: RemoteParticipant; track: MediaTrack };

export interface MediaProvider {
  /** Which vendor this is, e.g. `livekit`. Every client in a room must use the same names. */
  readonly name: string;
  /**
   * Join. Rejects if the vendor refuses, or if {@link disconnect} is called first. While a session
   * is already connecting or connected this returns that session's promise and ignores `credentials`.
   */
  connect(credentials: MediaCredentials): Promise<void>;
  /**
   * Leave, from any state. The provider is `disconnected` and can be connected again as soon as this
   * returns; the promise settles when the vendor has let go, and rejects if it failed to.
   */
  disconnect(): Promise<void>;
  /** Start sending. Idempotent. Rejects if not connected, or if the vendor or the user refuses. */
  publish(source: MediaSource): Promise<void>;
  /** Stop sending. Idempotent. The vendor may keep a muted publication open underneath. */
  unpublish(source: MediaSource): Promise<void>;
  /** `useSyncExternalStore` subscribe: called after each snapshot change; returns unsubscribe. */
  subscribe(onChange: () => void): () => void;
  /** Immutable, and the same reference until something changed. */
  getSnapshot(): MediaSnapshot;
  /** Observe what changed, one event per change; returns unsubscribe. */
  on(listener: (event: MediaEvent) => void): () => void;
}
