/**
 * In-memory vendor clients behind one control surface, so one contract suite can drive both
 * adapters. Test-only: excluded from the build and not exported.
 */
import type { DyteClient, DyteParticipant } from '../dyte.js';
import type { LiveKitParticipant, LiveKitPublication, LiveKitRoom } from '../livekit.js';
import type { EndReason, MediaSource } from '../types.js';

type AnyListener = (...args: never[]) => void;

class FakeEmitter {
  private readonly listeners = new Map<string, Set<AnyListener>>();

  on(event: string, fn: AnyListener): this {
    const set = this.listeners.get(event) ?? new Set();
    this.listeners.set(event, set.add(fn));
    return this;
  }

  off(event: string, fn: AnyListener): this {
    this.listeners.get(event)?.delete(fn);
    return this;
  }

  emit(event: string, ...args: unknown[]): void {
    for (const fn of [...(this.listeners.get(event) ?? [])]) {
      (fn as (...a: unknown[]) => void)(...args);
    }
  }

  get count(): number {
    return [...this.listeners.values()].reduce((n, s) => n + s.size, 0);
  }
}

/** A point where a vendor call waits until the test lets it through. Open by default. */
export class Gate {
  private waiting: (() => void)[] = [];
  private closed = false;
  private failure: Error | undefined;

  close(): void {
    this.closed = true;
  }

  open(): void {
    this.closed = false;
    for (const go of this.waiting.splice(0)) go();
  }

  /** Every later pass rejects with `error`; undefined clears it. */
  failWith(error: Error | undefined): void {
    this.failure = error;
  }

  async pass(): Promise<void> {
    if (this.closed) await new Promise<void>((go) => this.waiting.push(go));
    if (this.failure) throw this.failure;
  }
}

/** Faults that apply to every client a fake vendor hands out, including future ones. */
export class VendorGates {
  readonly join = new Gate();
  readonly leave = new Gate();
  readonly publish = new Gate();
  readonly unpublish = new Gate();
  /** Between a source being sent and the vendor's publish promise resolving. */
  readonly published = new Gate();
}

/** What a test can do to, and see of, one vendor client. */
export interface FakeClient {
  /** The server's view: is this client in the room? */
  readonly inRoom: boolean;
  /** The server's view: how many times is each source being sent? */
  readonly sending: Record<MediaSource, number>;
  /** Everything the client was asked to do, e.g. `microphone:on`. */
  readonly calls: string[];
  readonly listenerCount: number;
  /** The connection drops and the vendor SDK starts recovering. */
  drop(): void;
  recover(): void;
  /** Only signalling drops; media keeps flowing. */
  dropSignalling(): void;
  end(reason: EndReason): void;
  /** Someone else turns our source off. */
  muteLocal(source: MediaSource): void;
  addRemote(identity: string, name?: string): void;
  removeRemote(identity: string): void;
  /** Start sending `track`, or stop with undefined. */
  setRemoteTrack(identity: string, source: MediaSource, track: MediaStreamTrack | undefined): void;
}

export const fakeTrack = (id: string): MediaStreamTrack => ({ id }) as MediaStreamTrack;

/** Shared bookkeeping. A naive vendor: two overlapping publishes send the source twice. */
abstract class FakeBase {
  inRoom = false;
  readonly sending = { microphone: 0, camera: 0 };
  readonly calls: string[] = [];

  constructor(protected readonly gates: VendorGates) {}

  protected async doLeave(): Promise<void> {
    this.calls.push('leave');
    await this.gates.leave.pass();
    this.inRoom = false;
    this.sending.microphone = this.sending.camera = 0;
  }

  protected async doSet(source: MediaSource, on: boolean, changed: () => void): Promise<void> {
    this.calls.push(`${source}:${on ? 'on' : 'off'}`);
    await (on ? this.gates.publish : this.gates.unpublish).pass();
    this.sending[source] = on ? this.sending[source] + 1 : 0;
    changed();
    if (on) await this.gates.published.pass();
  }
}

export class FakeLiveKitRoom extends FakeBase implements LiveKitRoom, FakeClient {
  state = 'disconnected';
  readonly remoteParticipants = new Map<
    string,
    LiveKitParticipant & { trackPublications: Map<string, LiveKitPublication> }
  >();
  readonly localParticipant: LiveKitRoom['localParticipant'];
  private readonly emitter = new FakeEmitter();

  constructor(gates: VendorGates) {
    super(gates);
    const { sending } = this;
    const changed = (source: MediaSource, on: boolean) => () =>
      on ? this.emitter.emit('localTrackPublished') : this.emitMuted(source);
    this.localParticipant = {
      get isMicrophoneEnabled() {
        return sending.microphone > 0;
      },
      get isCameraEnabled() {
        return sending.camera > 0;
      },
      setMicrophoneEnabled: (on) => this.doSet('microphone', on, changed('microphone', on)),
      setCameraEnabled: (on) => this.doSet('camera', on, changed('camera', on)),
    };
  }

  get listenerCount(): number {
    return this.emitter.count;
  }

  on(event: string, fn: AnyListener): this {
    this.emitter.on(event, fn);
    return this;
  }

  off(event: string, fn: AnyListener): this {
    this.emitter.off(event, fn);
    return this;
  }

  async connect(url: string, token: string): Promise<void> {
    this.calls.push(`connect:${url}:${token}`);
    this.setState('connecting');
    await this.gates.join.pass();
    this.inRoom = true;
    this.setState('connected');
  }

  async disconnect(): Promise<void> {
    await this.doLeave();
    if (this.state === 'disconnected') return;
    this.setState('disconnected');
    this.emitter.emit('disconnected', 1);
  }

  drop(): void {
    this.setState('reconnecting');
  }

  recover(): void {
    this.setState('connected');
  }

  dropSignalling(): void {
    this.setState('signalReconnecting');
  }

  end(reason: EndReason): void {
    this.inRoom = false;
    this.setState('disconnected');
    this.emitter.emit('disconnected', reason === 'removed' ? 4 : 9);
  }

  muteLocal(source: MediaSource): void {
    this.sending[source] = 0;
    this.emitMuted(source);
  }

  /** The start of a full reconnect: the SDK takes our own track down... */
  unpublishForReconnect(source: MediaSource): void {
    this.sending[source] = 0;
    this.emitter.emit('localTrackUnpublished');
  }

  /** ...and puts it back, knowing nothing of an "off" that found no track. */
  republish(source: MediaSource): void {
    this.sending[source] = 1;
    this.emitter.emit('localTrackPublished');
  }

  private emitMuted(source: MediaSource): void {
    this.emitter.emit('trackMuted', { source, isMuted: true }, this.localParticipant);
  }

  addRemote(identity: string, name?: string): void {
    this.remoteParticipants.set(identity, { identity, name, trackPublications: new Map() });
    this.emitter.emit('participantConnected');
  }

  removeRemote(identity: string): void {
    this.remoteParticipants.delete(identity);
    this.emitter.emit('participantDisconnected');
  }

  /** `source` is a plain string here so tests can add ones the adapter should skip. */
  setRemoteTrack(identity: string, source: string, track: MediaStreamTrack | undefined): void {
    const pubs = this.remoteParticipants.get(identity)?.trackPublications;
    const known = pubs?.get(source)?.track;
    pubs?.set(source, {
      source,
      isMuted: !track,
      track: track ? { mediaStreamTrack: track } : known,
    });
    this.emitter.emit(
      track ? 'trackSubscribed' : 'trackMuted',
      { source, isMuted: !track },
      this.remoteParticipants.get(identity),
    );
  }

  private setState(state: string): void {
    this.state = state;
    this.emitter.emit('connectionStateChanged', state);
  }
}

type Writable<T> = { -readonly [K in keyof T]: T[K] };

export class FakeDyteClient extends FakeBase implements DyteClient, FakeClient {
  /** While true, join() resolves into the waiting room; see {@link admit}. */
  waitingRoom = false;
  private waiting = false;
  readonly self: DyteClient['self'];
  readonly participants: DyteClient['participants'];
  readonly meta = new FakeEmitter();
  private readonly selfEvents = new FakeEmitter();
  private readonly joinedEvents = new FakeEmitter();
  private readonly people = new Map<string, Writable<DyteParticipant>>();

  constructor(
    gates: VendorGates,
    private readonly authToken: string,
  ) {
    super(gates);
    const isJoined = (): boolean => this.inRoom;
    const { sending, selfEvents, joinedEvents } = this;
    const update = (event: string) => () => selfEvents.emit(event, {});
    this.self = {
      get roomJoined() {
        return isJoined();
      },
      get audioEnabled() {
        return sending.microphone > 0;
      },
      get videoEnabled() {
        return sending.camera > 0;
      },
      enableAudio: () => this.doSet('microphone', true, update('audioUpdate')),
      disableAudio: () => this.doSet('microphone', false, update('audioUpdate')),
      enableVideo: () => this.doSet('camera', true, update('videoUpdate')),
      disableVideo: () => this.doSet('camera', false, update('videoUpdate')),
      on: (event, fn) => selfEvents.on(event, fn),
      off: (event, fn) => selfEvents.off(event, fn),
    };
    this.participants = {
      joined: {
        toArray: () => [...this.people.values()],
        on: (event, fn) => joinedEvents.on(event, fn),
        off: (event, fn) => joinedEvents.off(event, fn),
      },
    };
  }

  get listenerCount(): number {
    return this.selfEvents.count + this.joinedEvents.count + this.meta.count;
  }

  async join(): Promise<void> {
    this.calls.push(`connect:${this.authToken}`);
    await this.gates.join.pass();
    this.waiting = true;
    if (this.waitingRoom) this.selfEvents.emit('waitlisted');
    else this.admit();
  }

  /** Let in from the waiting room, unless we left it; or back in after a temporary loss. */
  admit(): void {
    if (!this.waiting && !this.inRoom) return;
    this.inRoom = true;
    this.selfEvents.emit('roomJoined', { reconnected: false });
  }

  async leave(): Promise<void> {
    await this.doLeave();
    this.waiting = false;
    this.selfEvents.emit('roomLeft', { state: 'left' });
  }

  drop(): void {
    this.meta.emit('mediaConnectionUpdate', { transport: 'consuming', state: 'disconnected' });
  }

  recover(): void {
    this.meta.emit('mediaConnectionUpdate', { transport: 'consuming', state: 'connected' });
  }

  /** The room itself reports a temporary loss, rather than one transport. */
  leaveTemporarily(): void {
    this.selfEvents.emit('roomLeft', { state: 'disconnected' });
  }

  dropSignalling(): void {
    this.meta.emit('socketConnectionUpdate', { state: 'reconnecting' });
  }

  end(reason: EndReason): void {
    this.inRoom = false;
    this.selfEvents.emit('roomLeft', { state: reason === 'removed' ? 'kicked' : 'failed' });
  }

  muteLocal(source: MediaSource): void {
    this.sending[source] = 0;
    this.selfEvents.emit(source === 'microphone' ? 'audioUpdate' : 'videoUpdate', {});
  }

  addRemote(identity: string, name?: string): void {
    this.people.set(identity, {
      id: `peer-${identity}`,
      customParticipantId: identity,
      name,
      audioEnabled: false,
      videoEnabled: false,
    });
    this.joinedEvents.emit('participantJoined');
  }

  removeRemote(identity: string): void {
    // Emits first: the docs do not say which order the SDK uses, so the adapter must not care.
    this.joinedEvents.emit('participantLeft');
    this.people.delete(identity);
  }

  setRemoteTrack(identity: string, source: MediaSource, track: MediaStreamTrack | undefined): void {
    const person = this.people.get(identity);
    if (!person) throw new Error(`no participant ${identity}`);
    if (source === 'microphone') {
      person.audioEnabled = track !== undefined;
      person.audioTrack = track;
    } else {
      person.videoEnabled = track !== undefined;
      person.videoTrack = track;
    }
    this.joinedEvents.emit(source === 'microphone' ? 'audioUpdate' : 'videoUpdate');
  }
}
