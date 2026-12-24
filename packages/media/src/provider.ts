/**
 * The part of a {@link MediaProvider} that is the same for every vendor: session lifecycle, races
 * and snapshots. An adapter only supplies {@link OpenSession}.
 *
 * Every `connect()` opens a NEW vendor client, and everything asynchronous is tied to that session
 * object. So a result that arrives after `disconnect()` cannot touch a later session, and a vendor
 * client that finishes connecting too late is disconnected instead of being left in the room.
 */
import { Emitter } from './emitter.js';
import { defaultSchedule, type Schedule } from './schedule.js';
import { diffSnapshots, EMPTY_SNAPSHOT, shareSnapshot } from './snapshot.js';
import {
  type EndReason,
  type LocalMedia,
  MEDIA_SOURCES,
  type MediaCredentials,
  type MediaEvent,
  type MediaProvider,
  type MediaSnapshot,
  type MediaSource,
  type RemoteParticipant,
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
  /** The vendor says our source went off. Report every case; ones we asked for are ignored. */
  muted(source: MediaSource): void;
  /** While connecting: whether a host has yet to let us in. */
  waiting(waiting: boolean): void;
  /** The vendor ended the session for good. */
  ended(reason: EndReason): void;
}

export type OpenSession = (
  credentials: MediaCredentials,
  hooks: SessionHooks,
) => VendorSession | Promise<VendorSession>;

export interface SessionOptions {
  /** How long one try at leaving, or at turning a device off, may take. Default 5000. */
  leaveTimeoutMs?: number;
  /** Teardown failures that no `disconnect()` promise reports, e.g. of a client that joined late. */
  onError?: (error: Error) => void;
  schedule?: Schedule;
}

const TEARDOWN_TRIES = 3;
const TEARDOWN_RETRY_MS = 1000;

/**
 * One rule: `wanted` is the truth, and vendor calls follow until the vendor agrees. "Off" is always
 * sent, whatever the vendor reports, because it may be about to republish the source.
 */
interface SourceState {
  wanted: boolean;
  /** Counts requests, so a late failure cannot overwrite a newer one. */
  request: number;
  /** We told the vendor "on" at least once in this session. */
  used: boolean;
  /** As of the last vendor event. */
  wasLocal: boolean;
  /** {@link SessionProvider.turnOff} runs in progress. */
  stopping: number;
  /** Vendor "off" calls in flight that we have not given up on. */
  offCalls: number;
  /** Settles when every earlier operation has. */
  queue: Promise<unknown>;
}

const newSource = (): SourceState => ({
  wanted: false,
  request: 0,
  used: false,
  wasLocal: false,
  stopping: 0,
  offCalls: 0,
  queue: Promise.resolve(),
});

interface Session {
  phase: 'connecting' | 'connected' | 'ended';
  vendor: VendorSession | undefined;
  connecting: Promise<void>;
  /** Rejects when the session ends, releasing anyone waiting on a vendor call that may hang. */
  ended: Promise<never>;
  rejectEnded: (error: Error) => void;
  readonly sources: Record<MediaSource, SourceState>;
  refreshQueued: boolean;
}

const noop = (): void => {};

export const toError = (e: unknown): Error => (e instanceof Error ? e : new Error(String(e)));

/** Call an app's error callback. If that throws, it must not stop the retry or teardown around it. */
export function reportTo(onError: (error: Error) => void, e: unknown): void {
  try {
    onError(toError(e));
  } catch {
    // Nowhere left to report to.
  }
}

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
  private readonly opts: Required<SessionOptions>;

  constructor(
    readonly name: string,
    private readonly open: OpenSession,
    { leaveTimeoutMs = 5000, onError = noop, schedule = defaultSchedule }: SessionOptions = {},
  ) {
    this.opts = { leaveTimeoutMs, onError, schedule };
  }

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
      sources: { microphone: newSource(), camera: newSource() },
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
        muted: (source) => this.onMuted(session, source),
        waiting: (waiting) => {
          if (session.phase !== 'connecting') return;
          this.commit({ ...EMPTY_SNAPSHOT, state: waiting ? 'waiting' : 'connecting' });
        },
        ended: (reason) => {
          this.end(session, reason, new Error(`media: ${this.name} ended the session`)).catch(
            this.report,
          );
        },
      });
      session.vendor = vendor;
      if (!hasEnded()) await vendor.connect();
      // Ended while opening or connecting: end() ran too early to stop this client, so stop it now.
      if (hasEnded()) return await this.release(session, vendor).catch(this.report);
    } catch (e) {
      this.end(session, 'failed', toError(e)).catch(this.report);
      return;
    }
    session.phase = 'connected';
    this.refresh(session);
  }

  /** The only way a session ends. The provider is reusable before this returns. */
  private end(session: Session, endReason: EndReason | undefined, error: Error): Promise<void> {
    if (session.phase === 'ended') return Promise.resolve();
    session.phase = 'ended';
    for (const source of MEDIA_SOURCES) session.sources[source].wanted = false;
    this.session = undefined;
    session.rejectEnded(error);
    const released = session.vendor ? this.release(session, session.vendor) : Promise.resolve();
    this.commit({ ...EMPTY_SNAPSHOT, endReason });
    return released;
  }

  private setEnabled(source: MediaSource, enabled: boolean): Promise<void> {
    const session = this.session;
    if (session?.phase !== 'connected' || !session.vendor) {
      return Promise.reject(new Error(`media: ${this.name} is not connected`));
    }
    const { vendor } = session;
    const s = session.sources[source];
    s.wanted = enabled;
    const request = ++s.request;
    // "On" waits its turn: a vendor given overlapping calls may publish the source twice. "Off" does
    // not, because the call ahead of it may be waiting on a permission prompt or a dead connection.
    return Promise.race([
      enabled
        ? this.queueOn(session, vendor, source, request)
        : this.enqueue(s, this.turnOff(session, vendor, source)),
      session.ended,
    ]);
  }

  private enqueue(s: SourceState, done: Promise<void>): Promise<void> {
    s.queue = Promise.allSettled([s.queue, done]);
    return done;
  }

  private queueOn(
    session: Session,
    vendor: VendorSession,
    source: MediaSource,
    request: number,
  ): Promise<void> {
    const s = session.sources[source];
    return this.enqueue(
      s,
      s.queue.then(() => this.turnOn(session, vendor, source, request)),
    );
  }

  private async turnOn(
    session: Session,
    vendor: VendorSession,
    source: MediaSource,
    request: number,
  ): Promise<void> {
    const s = session.sources[source];
    if (!s.wanted || vendor.read().local[source]) return;
    s.used = true;
    try {
      await vendor.setEnabled(source, true);
    } catch (e) {
      if (s.request === request) s.wanted = false;
      throw e;
    }
    // If we turned it off, or left, while the device was starting, this turns it off again.
    this.refresh(session);
  }

  private async turnOff(
    session: Session,
    vendor: VendorSession,
    source: MediaSource,
  ): Promise<void> {
    const s = session.sources[source];
    if (!s.used && !vendor.read().local[source]) return;
    s.stopping++;
    try {
      await this.persist(
        `turn off ${source}`,
        async () => {
          await this.callOff(session, vendor, source);
          if (!s.wanted && vendor.read().local[source]) {
            throw new Error(`media: ${this.name} is still sending ${source}`);
          }
        },
        () => s.wanted,
      );
    } catch (e) {
      // Stuck behind a permission prompt, say. If the source does start, refresh() turns it off.
      if (vendor.read().local[source]) throw e;
    } finally {
      s.stopping--;
      this.show(session);
    }
  }

  private async callOff(
    session: Session,
    vendor: VendorSession,
    source: MediaSource,
  ): Promise<void> {
    const s = session.sources[source];
    const { schedule, leaveTimeoutMs } = this.opts;
    let counted = true;
    const uncount = (): void => {
      if (counted) s.offCalls--;
      counted = false;
    };
    s.offCalls++;
    // Past this, a mute counts as the host's, even if it is this call landing late: better off than on.
    const cancel = schedule(uncount, leaveTimeoutMs);
    try {
      await vendor.setEnabled(source, false);
    } finally {
      cancel();
      uncount();
    }
  }

  private onMuted(session: Session, source: MediaSource): void {
    const s = session.sources[source];
    if (session.phase !== 'connected' || !s.wanted || s.offCalls > 0) return; // our own doing
    s.wanted = false;
    this.eventQueue.push({ type: 'muted', source });
    this.drainEvents();
  }

  /**
   * Stop sending first, without waiting for the leave: a vendor that cannot leave must go quiet. We
   * keep listening until it has left, so a source it republishes meanwhile is turned off too.
   */
  private async release(session: Session, vendor: VendorSession): Promise<void> {
    await Promise.all([
      ...MEDIA_SOURCES.map((source) => this.turnOff(session, vendor, source)),
      this.persist('leave', () => vendor.disconnect()).then(() => vendor.detach()),
    ]);
  }

  /**
   * Try a few times, giving up on each try after `leaveTimeoutMs`, or for good once `moot`. The first
   * call is synchronous.
   */
  private async persist(
    what: string,
    call: () => Promise<unknown>,
    moot = (): boolean => false,
  ): Promise<void> {
    const { schedule, leaveTimeoutMs } = this.opts;
    for (let tries = 1; ; tries++) {
      let cancel = noop;
      try {
        await new Promise((resolve, reject) => {
          const late = new Error(`media: ${this.name} timed out: ${what}`);
          cancel = schedule(() => reject(late), leaveTimeoutMs);
          call().then(resolve, reject);
        });
        return;
      } catch (e) {
        if (moot()) return;
        if (tries === TEARDOWN_TRIES) throw e;
      } finally {
        cancel();
      }
      await new Promise<void>((resolve) => schedule(resolve, TEARDOWN_RETRY_MS));
      if (moot()) return;
    }
  }

  private readonly report = (e: unknown): void => reportTo(this.opts.onError, e);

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
    const { vendor } = session;
    if (!vendor || session.phase === 'connecting') return;
    const { local } = vendor.read();
    for (const source of MEDIA_SOURCES) {
      const s = session.sources[source];
      const cameOn = local[source] && !s.wasLocal;
      s.wasLocal = local[source];
      // E.g. republished by the vendor after we turned it off.
      if (local[source] && !s.wanted && (cameOn || s.stopping === 0)) {
        this.turnOff(session, vendor, source).catch(this.report);
      }
    }
    this.show(session);
  }

  private show(session: Session): void {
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
    this.drainEvents();
  }

  private drainEvents(): void {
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
