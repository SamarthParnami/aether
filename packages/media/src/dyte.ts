/**
 * Dyte adapter. The app injects the vendor client, so this package has no Dyte dependency:
 *
 * ```ts
 * import DyteClient from '@dytesdk/web-core';
 * const provider = dyteProvider({
 *   createClient: (authToken) =>
 *     DyteClient.init({ authToken, defaults: { audio: false, video: false } }),
 * });
 * ```
 *
 * NOT YET RUN AGAINST A REAL SERVER, only against a fake. Names were checked on 2026-12-25 against:
 * - https://docs.dyte.io/web-core/reference/DyteClient (init, join, leave)
 * - https://docs.dyte.io/web-core/reference/DyteSelf and /web-core/local-user/introduction
 * - https://docs.dyte.io/web-core/local-user/events (roomJoined, roomLeft and its states)
 * - https://docs.dyte.io/web-core/participants/events and /participants/participant-object
 * - https://docs.dyte.io/web-core/room-metadata (mediaConnectionUpdate)
 *
 * The guides do not mention `off`, `joined.toArray()`, the `waitlisted` event or the roomLeft state
 * `stageLeft`; those come from the published types:
 * https://unpkg.com/@dytesdk/web-core/dist/index.d.ts
 *
 * DYTE'S SDK IS END-OF-LIFE. The product is now Cloudflare RealtimeKit
 * (https://developers.cloudflare.com/realtime/realtimekit/). Its client documents the same
 * join/leave/self/participants/meta shape, but this adapter has not been checked against it name by
 * name. Do that before relying on it.
 *
 * Unknown: does enableAudio() reject when permission is denied? The types also have a
 * `mediaPermissionError` event. If it resolves instead, a refusal leaves the intent on.
 */
import {
  listenerBag,
  type OpenSession,
  type SessionOptions,
  SessionProvider,
  type VendorEmitter,
} from './provider.js';
import type { MediaProvider, MediaSource, MediaTrack, RemoteParticipant } from './types.js';

/** The members of a Dyte participant this adapter reads. */
export interface DyteParticipant {
  /** The peer id: new for every join. */
  readonly id: string;
  /** The id the app gave this person when it added them to the meeting. */
  readonly customParticipantId?: string | undefined;
  readonly name?: string | undefined;
  readonly audioEnabled: boolean;
  readonly videoEnabled: boolean;
  readonly audioTrack?: MediaStreamTrack | null | undefined;
  readonly videoTrack?: MediaStreamTrack | null | undefined;
}

export interface DyteSelf extends VendorEmitter<
  'roomJoined' | 'roomLeft' | 'waitlisted' | 'audioUpdate' | 'videoUpdate'
> {
  readonly roomJoined: boolean;
  readonly audioEnabled: boolean;
  readonly videoEnabled: boolean;
  enableAudio(): Promise<void>;
  disableAudio(): Promise<void>;
  enableVideo(): Promise<void>;
  disableVideo(): Promise<void>;
}

/** The members of a `DyteClient` this adapter uses. */
export interface DyteClient {
  readonly self: DyteSelf;
  readonly participants: {
    readonly joined: VendorEmitter<
      'participantJoined' | 'participantLeft' | 'audioUpdate' | 'videoUpdate'
    > & { toArray(): DyteParticipant[] };
  };
  readonly meta: VendorEmitter<'mediaConnectionUpdate'>;
  join(): Promise<void>;
  leave(): Promise<void>;
}

const TRANSPORT_DOWN: ReadonlySet<string> = new Set(['disconnected', 'reconnecting', 'failed']);

function toParticipant(p: DyteParticipant): RemoteParticipant {
  const tracks: MediaTrack[] = [];
  if (p.audioEnabled && p.audioTrack) tracks.push({ source: 'microphone', track: p.audioTrack });
  if (p.videoEnabled && p.videoTrack) tracks.push({ source: 'camera', track: p.videoTrack });
  return { id: p.id, identity: p.customParticipantId ?? p.id, name: p.name, tracks };
}

export interface DyteProviderOptions extends SessionOptions {
  /** Called once per connect; must return a new client each time, with mic and camera off. */
  createClient: (authToken: string) => Promise<DyteClient>;
}

export function dyteProvider({ createClient, ...options }: DyteProviderOptions): MediaProvider {
  const open: OpenSession = async ({ token }, hooks) => {
    const client = await createClient(token);
    const { self, meta } = client;
    const { joined } = client.participants;
    const { listen, detach } = listenerBag();
    const downTransports = new Set<string>();
    let away = false;
    const isOn = (source: MediaSource): boolean =>
      source === 'microphone' ? self.audioEnabled : self.videoEnabled;
    /** To tell a source going off from any other update about it. */
    const known = { microphone: false, camera: false };
    let onJoined = (): void => {};
    const roomJoined = new Promise<void>((resolve) => (onJoined = resolve));

    listen(self, 'roomJoined', () => {
      // Also fires after a reconnect, when media works again in both directions.
      away = false;
      downTransports.clear();
      onJoined();
      hooks.changed();
    });
    listen(self, 'waitlisted', () => hooks.waiting(true));
    listen(self, 'roomLeft', ({ state }: { state: string }) => {
      if (state === 'disconnected') {
        // Documented as a temporary network loss. That the SDK then rejoins by itself is our guess;
        // if it does not, the controller's `reconnectTimeoutMs` replaces the session.
        away = true;
        hooks.waiting(false); // if we were in the waiting room, we cannot tell that we still are
        hooks.changed();
      } else {
        // The rest (left, kicked, ended, rejected, connected-meeting, stageLeft) are decisions.
        hooks.ended(state === 'failed' ? 'failed' : 'removed');
      }
    });
    // Only media counts. The socket carries chat and signalling, so its loss does not stop a call.
    listen(meta, 'mediaConnectionUpdate', (u: { transport: string; state: string }) => {
      if (TRANSPORT_DOWN.has(u.state)) downTransports.add(u.transport);
      else downTransports.delete(u.transport);
      hooks.changed();
    });
    for (const event of ['audioUpdate', 'videoUpdate'] as const) {
      const source = event === 'audioUpdate' ? 'microphone' : 'camera';
      listen(self, event, () => {
        const was = known[source];
        known[source] = isOn(source);
        if (was && !known[source]) hooks.muted(source);
        hooks.changed();
      });
      listen(joined, event, () => hooks.changed());
    }
    listen(joined, 'participantJoined', () => hooks.changed());
    listen(joined, 'participantLeft', () => hooks.changed());

    return {
      connect: async () => {
        await client.join();
        // join() can settle before we are in, e.g. in the waiting room; the event is the proof.
        if (!self.roomJoined) await roomJoined;
      },
      disconnect: () => client.leave(),
      setEnabled: async (source, enabled) => {
        if (source === 'microphone') await (enabled ? self.enableAudio() : self.disableAudio());
        else await (enabled ? self.enableVideo() : self.disableVideo());
        known[source] = isOn(source); // so a late event about our own call is not a mute
      },
      read: () => ({
        state: away || downTransports.size > 0 ? 'reconnecting' : 'connected',
        local: { microphone: isOn('microphone'), camera: isOn('camera') },
        remoteParticipants: joined.toArray().map(toParticipant),
      }),
      detach: () => {
        detach();
        onJoined(); // nothing else can end the wait in connect() now
      },
    };
  };
  return new SessionProvider('dyte', open, options);
}
