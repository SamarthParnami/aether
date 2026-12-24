/**
 * The part of a {@link MediaProvider} that is the same for every vendor: session lifecycle, races
 * and snapshots. An adapter only supplies {@link OpenSession}.
 *
 * Every `connect()` opens a NEW vendor client, and everything asynchronous is tied to that session
 * object. So a result that arrives after `disconnect()` cannot touch a later session, and a vendor
 * client that finishes connecting too late is disconnected instead of being left in the room.
 */
import { Emitter } from './emitter.js';
import { diffSnapshots, EMPTY_SNAPSHOT, shareSnapshot } from './snapshot.js';
import type {
  EndReason,
  LocalMedia,
  MediaCredentials,
  MediaEvent,
  MediaProvider,
  MediaSnapshot,
  MediaSource,
  RemoteParticipant,
} from './types.js';

/** The vendor's current truth, re-read after each {@link SessionHooks.changed}. */
export interface VendorView {
  state: 'connected' | 'reconnecting';
  local: LocalMedia;
  remoteParticipants: RemoteParticipant[];
}

/** One vendor client, used for one connection. */
export interface VendorSession {
  connect(): Promise<unknown>;
  disconnect(): Promise<unknown>;
  setEnabled(source: MediaSource, enabled: boolean): Promise<unknown>;
  read(): VendorView;
  /** Remove every listener from the vendor client. Idempotent. */
  detach(): void;
}

export interface SessionHooks {
  /** Something in the {@link VendorView} may have changed. */
  changed(): void;
  /** The vendor ended the session for good. */
  ended(reason: EndReason): void;
}

export type OpenSession = (
  credentials: MediaCredentials,
  hooks: SessionHooks,
) => VendorSession | Promise<VendorSession>;

interface Session {
  phase: 'connecting' | 'connected' | 'ended';
  vendor: VendorSession | undefined;
  connecting: Promise<void>;
  /** Rejects when the session ends, releasing anyone waiting on a vendor call that may hang. */
  ended: Promise<never>;
  rejectEnded: (error: Error) => void;
  /** Tail of each source's operation queue. */
  queue: Record<MediaSource, Promise<void>>;
  refreshQueued: boolean;
}

const noop = (): void => {};

export const toError = (e: unknown): Error => (e instanceof Error ? e : new Error(String(e)));

/** Takes any vendor callback: its real argument types are declared where it is subscribed. */
export type VendorListener = (...args: never[]) => void;

export interface VendorEmitter<E extends string> {
  on(event: E, listener: VendorListener): unknown;
  off(event: E, listener: VendorListener): unknown;
}

/** Subscribe through the returned function; the paired `detach` removes everything it added. */
export function listenerBag(): {
  listen: <E extends string>(target: VendorEmitter<E>, event: E, listener: VendorListener) => void;
  detach: () => void;
} {
  const undo: (() => void)[] = [];
  return {
    listen: (target, event, listener) => {
      target.on(event, listener);
      undo.push(() => target.off(event, listener));
    },
    detach: () => {
      for (const off of undo.splice(0)) off();
    },
  };
}

export class SessionProvider implements MediaProvider {
  private session: Session | undefined;
  private snapshot = EMPTY_SNAPSHOT;
  private readonly changes = new Emitter<[]>();
  private readonly events = new Emitter<[MediaEvent]>();
  private readonly eventQueue: MediaEvent[] = [];
  private emitting = false;

  constructor(
    readonly name: string,
    private readonly open: OpenSession,
  ) {}

  connect(credentials: MediaCredentials): Promise<void> {
    if (this.session) return this.session.connecting;
    let rejectEnded: (error: Error) => void = noop;
    const ended = new Promise<never>((_, reject) => (rejectEnded = reject));
    ended.catch(noop); // usually nobody is waiting when a session ends
    const session: Session = {
      phase: 'connecting',
      vendor: undefined,
      connecting: Promise.resolve(),
      ended,
      rejectEnded,
      queue: { microphone: Promise.resolve(), camera: Promise.resolve() },
      refreshQueued: false,
    };
    this.session = session;
    session.connecting = Promise.race([
      // Deferred, so an open() that fails at once cannot end the session before it is announced.
      Promise.resolve().then(() => this.establish(session, credentials)),
      ended,
    ]);
    this.commit({ ...EMPTY_SNAPSHOT, state: 'connecting' });
    return session.connecting;
  }

  async disconnect(): Promise<void> {
    if (this.session) await this.end(this.session, undefined, new Error('media: disconnected'));
    else this.commit(EMPTY_SNAPSHOT); // forget why the last session ended
  }

  publish(source: MediaSource): Promise<void> {
    return this.setEnabled(source, true);
  }

  unpublish(source: MediaSource): Promise<void> {
    return this.setEnabled(source, false);
  }

  subscribe(onChange: () => void): () => void {
    return this.changes.add(onChange);
  }

  getSnapshot(): MediaSnapshot {
    return this.snapshot;
  }

  on(listener: (event: MediaEvent) => void): () => void {
    return this.events.add(listener);
  }

  private async establish(session: Session, credentials: MediaCredentials): Promise<void> {
    const hasEnded = (): boolean => session.phase === 'ended';
    if (hasEnded()) return;
    try {
      const vendor = await this.open(credentials, {
        changed: () => this.queueRefresh(session),
        ended: (reason) => {
          this.end(session, reason, new Error(`media: ${this.name} ended the session`)).catch(noop);
        },
      });
      session.vendor = vendor;
      if (!hasEnded()) await vendor.connect();
      // Ended while opening or connecting: end() ran too early to stop this client, so stop it now.
      if (hasEnded()) return await release(vendor).catch(noop);
    } catch (e) {
      this.end(session, 'failed', toError(e)).catch(noop);
      return;
    }
    session.phase = 'connected';
    this.refresh(session);
  }

  /** The only way a session ends. The provider is reusable before this returns. */
  private end(session: Session, endReason: EndReason | undefined, error: Error): Promise<void> {
    if (session.phase === 'ended') return Promise.resolve();
    session.phase = 'ended';
    this.session = undefined;
    session.rejectEnded(error);
    const released = session.vendor ? release(session.vendor) : Promise.resolve();
    this.commit({ ...EMPTY_SNAPSHOT, endReason });
    return released;
  }

  private setEnabled(source: MediaSource, enabled: boolean): Promise<void> {
    const session = this.session;
    if (session?.phase !== 'connected') {
      return Promise.reject(new Error(`media: ${this.name} is not connected`));
    }
    // One at a time per source: a vendor given overlapping calls may publish the source twice.
    const done = session.queue[source].then(() => this.apply(session, source, enabled));
    session.queue[source] = done.catch(noop);
    return Promise.race([done, session.ended]);
  }

  private async apply(session: Session, source: MediaSource, enabled: boolean): Promise<void> {
    const { vendor } = session;
    if (!vendor || session.phase === 'ended' || vendor.read().local[source] === enabled) return;
    await vendor.setEnabled(source, enabled);
    if (this.session === session) this.refresh(session);
    // The capture started after we left; without this the device would stay on with no owner.
    else if (enabled) await vendor.setEnabled(source, false);
  }

  /**
   * Refresh on a microtask: it folds a burst of vendor events into one change, and it reads the
   * vendor after its emit has finished, so it does not matter whether that SDK updates its own
   * participant map before or after emitting.
   */
  private queueRefresh(session: Session): void {
    if (session.refreshQueued) return;
    session.refreshQueued = true;
    queueMicrotask(() => {
      session.refreshQueued = false;
      this.refresh(session);
    });
  }

  private refresh(session: Session): void {
    if (session.phase !== 'connected' || !session.vendor) return;
    this.commit({ ...session.vendor.read(), endReason: undefined });
  }

  private commit(next: MediaSnapshot): void {
    const prev = this.snapshot;
    const shared = shareSnapshot(prev, next);
    if (shared === prev) return;
    this.snapshot = shared;
    this.eventQueue.push(...diffSnapshots(prev, shared));
    this.changes.emit();
    // A listener may cause another commit; the outer loop drains its events, keeping them in order.
    if (this.emitting) return;
    this.emitting = true;
    try {
      for (let e = this.eventQueue.shift(); e; e = this.eventQueue.shift()) this.events.emit(e);
    } finally {
      this.emitting = false;
    }
  }
}

async function release(vendor: VendorSession): Promise<void> {
  vendor.detach();
  await vendor.disconnect();
}
