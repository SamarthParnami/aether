/**
 * RedundantMedia — one media connection, backed by a primary and a standby provider.
 *
 * People only hear each other if everyone in the room is on the same provider, so one client in
 * trouble must not move by itself. The controller therefore only REPORTS: after `graceMs` without a
 * working connection it sets {@link RedundantMediaSnapshot.failoverSuggested} and keeps retrying the
 * provider it was told to use. It moves when {@link RedundantMedia.setActive} says so, which the app
 * drives from a durable room event (01-design-backbone.md: media is signalled over the durable
 * channel, on a separate plane).
 *
 * Decisions carry a monotonic `epoch` and a stale one is ignored, so replayed or reordered events
 * are harmless. It also settles races: every client that suggests a move proposes the same next
 * epoch, so the first event in the room's log wins and the rest are stale.
 */
import { Emitter } from './emitter.js';
import { toError } from './provider.js';
import { EMPTY_SNAPSHOT } from './snapshot.js';
import {
  type LocalMedia,
  MEDIA_SOURCES,
  type MediaCredentials,
  type MediaProvider,
  type MediaSource,
  type RemoteParticipant,
} from './types.js';

/** Run `fn` after `ms`; the returned function cancels it. Injected so tests control time. */
export type Schedule = (fn: () => void, ms: number) => () => void;

export interface RedundantMediaOptions {
  primary: MediaProvider;
  standby: MediaProvider;
  /** Fetch credentials for a provider, by name. Called per attempt, since tokens expire. */
  credentials: (provider: string) => MediaCredentials | Promise<MediaCredentials>;
  /** How long the active provider may be down before a failover is suggested. Default 8000. */
  graceMs?: number;
  /** How long one attempt may take, credentials included, before it is abandoned. Default 15000. */
  connectTimeoutMs?: number;
  /** Wait before retry `n` (0-based), in ms. Default: exponential 500ms→10s cap. */
  retryDelayMs?: (attempt: number) => number;
  /** Failures nobody is awaiting: a connect attempt, a republish, a teardown. */
  onError?: (error: Error) => void;
  schedule?: Schedule;
}

/**
 * `reconnecting` covers both the vendor's own recovery and our retries. `removed` is final until
 * {@link RedundantMedia.start}: the user was removed, or the room was closed.
 */
export type RedundantMediaState = 'idle' | 'connecting' | 'connected' | 'reconnecting' | 'removed';

/** The arguments for the {@link RedundantMedia.setActive} this client would like the room to make. */
export interface FailoverSuggestion {
  readonly provider: string;
  readonly epoch: number;
}

export interface RedundantMediaSnapshot {
  readonly active: string;
  readonly epoch: number;
  readonly state: RedundantMediaState;
  readonly failoverSuggested: FailoverSuggestion | undefined;
  /** What the user wants on. Survives reconnects and failovers. */
  readonly intent: LocalMedia;
  /** What is really being sent. */
  readonly local: LocalMedia;
  readonly remoteParticipants: readonly RemoteParticipant[];
}

/** One period on one provider. Replaced, never reused, so stale callbacks are easy to spot. */
interface Run {
  readonly provider: MediaProvider;
  /** Identity of the connect attempt in flight, if any. */
  attempt: object | undefined;
  failures: number;
  /** The connect timeout or the retry delay; never both. */
  cancelTimer: (() => void) | undefined;
  unsubscribe: () => void;
  online: boolean;
  wasOnline: boolean;
  lastLocal: LocalMedia;
  readonly pending: Record<MediaSource, number>;
}

const defaultSchedule: Schedule = (fn, ms) => {
  const timer = setTimeout(fn, ms);
  return () => clearTimeout(timer);
};

const NOTHING_ON: LocalMedia = EMPTY_SNAPSHOT.local;

export class RedundantMedia {
  private readonly opts: Required<RedundantMediaOptions>;
  private readonly changes = new Emitter<[]>();
  private active: string;
  private epoch = 0;
  private intent = NOTHING_ON;
  private removed = false;
  private suggestion: FailoverSuggestion | undefined;
  private cancelGrace: (() => void) | undefined;
  private run: Run | undefined;
  private snapshot: RedundantMediaSnapshot;

  constructor(opts: RedundantMediaOptions) {
    if (opts.primary.name === opts.standby.name) {
      throw new Error('media: primary and standby need different names');
    }
    this.opts = {
      graceMs: 8000,
      connectTimeoutMs: 15000,
      retryDelayMs: (attempt) => Math.min(10000, 500 * 2 ** attempt),
      onError: () => {},
      schedule: defaultSchedule,
      ...opts,
    };
    this.active = opts.primary.name;
    this.snapshot = this.compose();
  }

  /** Connect to the active provider and keep it connected. No-op while running. */
  start(): void {
    if (this.run) return;
    this.removed = false;
    this.begin();
    this.update();
  }

  /** Leave, and forget what the user had on. Resolves when the vendor has let go. */
  async stop(): Promise<void> {
    this.intent = NOTHING_ON;
    this.removed = false;
    const released = this.endRun();
    this.update();
    await released;
  }

  /**
   * Obey the room's choice of provider. Returns false, changing nothing, unless `epoch` is newer
   * than the last one obeyed. Works before {@link start} too, so a late joiner can apply the room's
   * current choice first.
   */
  setActive(provider: string, epoch: number): boolean {
    if (provider !== this.opts.primary.name && provider !== this.opts.standby.name) {
      throw new Error(`media: unknown provider ${provider}`);
    }
    if (!(epoch > this.epoch)) return false;
    this.epoch = epoch;
    this.clearGrace();
    if (provider !== this.active) {
      this.active = provider;
      if (this.run) {
        // Not awaited: the old provider may be too broken to leave, and that must not hold us up.
        this.endRun().catch((e: unknown) => this.opts.onError(toError(e)));
        this.begin();
      }
    } else if (this.run && !this.run.online) {
      this.armGrace();
    }
    this.update();
    return true;
  }

  /**
   * Turn a source on, now and after any reconnect or failover. If not connected, it resolves at once
   * and is applied on connect. Rejects, and drops the intent, if the vendor or the user refuses.
   */
  publish(source: MediaSource): Promise<void> {
    return this.setIntent(source, true);
  }

  unpublish(source: MediaSource): Promise<void> {
    return this.setIntent(source, false);
  }

  subscribe(onChange: () => void): () => void {
    return this.changes.add(onChange);
  }

  /** Immutable, and the same reference until something changed. */
  getSnapshot(): RedundantMediaSnapshot {
    return this.snapshot;
  }

  private begin(): void {
    const { primary, standby } = this.opts;
    const provider = this.active === primary.name ? primary : standby;
    const run: Run = {
      provider,
      attempt: undefined,
      failures: 0,
      cancelTimer: undefined,
      unsubscribe: provider.subscribe(() => this.onProviderChange(run)),
      online: false,
      wasOnline: false,
      lastLocal: NOTHING_ON,
      pending: { microphone: 0, camera: 0 },
    };
    this.run = run;
    this.armGrace();
    this.connect(run);
  }

  private endRun(): Promise<void> {
    const run = this.run;
    this.run = undefined;
    this.clearGrace();
    if (!run) return Promise.resolve();
    run.attempt = undefined;
    run.cancelTimer?.();
    run.unsubscribe();
    return run.provider.disconnect();
  }

  private connect(run: Run): void {
    const attempt = {};
    const settle = (error?: Error): void => {
      if (run.attempt !== attempt) return; // timed out, or the run is over
      run.attempt = undefined;
      run.cancelTimer?.();
      run.cancelTimer = undefined;
      if (error) {
        run.provider.disconnect().catch((e: unknown) => this.opts.onError(toError(e)));
        this.opts.onError(error);
      }
      this.onProviderChange(run);
    };
    const establish = async (): Promise<void> => {
      const credentials = await this.opts.credentials(run.provider.name);
      if (run.attempt === attempt) await run.provider.connect(credentials);
    };
    run.attempt = attempt;
    run.cancelTimer = this.opts.schedule(
      () => settle(new Error(`media: ${run.provider.name} connect timed out`)),
      this.opts.connectTimeoutMs,
    );
    establish().then(
      () => settle(),
      (e: unknown) => settle(toError(e)),
    );
  }

  private onProviderChange(run: Run): void {
    if (this.run !== run) return;
    const { state, endReason, local } = run.provider.getSnapshot();
    if (endReason === 'removed') {
      this.removed = true;
      this.endRun().catch((e: unknown) => this.opts.onError(toError(e)));
    } else if (state === 'connected') {
      const cameOnline = !run.online;
      run.online = run.wasOnline = true;
      run.failures = 0;
      this.clearGrace();
      if (cameOnline) this.applyIntent(run);
      else this.adoptRemoteMute(run, local);
      run.lastLocal = local;
    } else {
      run.online = false;
      this.armGrace();
      if (state === 'disconnected' && !run.attempt && !run.cancelTimer) {
        run.cancelTimer = this.opts.schedule(() => {
          run.cancelTimer = undefined;
          this.connect(run);
        }, this.opts.retryDelayMs(run.failures++));
      }
    }
    this.update();
  }

  private applyIntent(run: Run): void {
    const { local } = run.provider.getSnapshot();
    for (const source of MEDIA_SOURCES) {
      if (local[source] === this.intent[source]) continue;
      this.apply(run, source).catch((e: unknown) => this.opts.onError(toError(e)));
    }
  }

  /**
   * A source that went off while connected, without us asking, was turned off by a host or by the
   * device going away. Drop the intent, or the next failover would undo a teacher's mute.
   */
  private adoptRemoteMute(run: Run, local: LocalMedia): void {
    for (const source of MEDIA_SOURCES) {
      const wentOff = run.lastLocal[source] && !local[source];
      if (wentOff && run.pending[source] === 0) this.setIntentValue(source, false);
    }
  }

  private setIntentValue(source: MediaSource, on: boolean): void {
    if (this.intent[source] !== on) this.intent = { ...this.intent, [source]: on };
  }

  private async setIntent(source: MediaSource, wanted: boolean): Promise<void> {
    this.setIntentValue(source, wanted);
    this.update();
    if (this.run?.online) await this.apply(this.run, source);
  }

  private async apply(run: Run, source: MediaSource): Promise<void> {
    const wanted = this.intent[source];
    run.pending[source]++;
    try {
      await (wanted ? run.provider.publish(source) : run.provider.unpublish(source));
    } catch (e) {
      // The connection went, not the permission: the intent is applied when we are back online.
      if (this.run !== run || !run.online) return;
      if (wanted) this.setIntentValue(source, false);
      this.update();
      throw e;
    } finally {
      run.pending[source]--;
    }
  }

  private armGrace(): void {
    if (this.cancelGrace || this.suggestion) return;
    this.cancelGrace = this.opts.schedule(() => {
      this.cancelGrace = undefined;
      const { primary, standby } = this.opts;
      const other = this.active === primary.name ? standby : primary;
      this.suggestion = { provider: other.name, epoch: this.epoch + 1 };
      this.update();
    }, this.opts.graceMs);
  }

  private clearGrace(): void {
    this.cancelGrace?.();
    this.cancelGrace = undefined;
    this.suggestion = undefined;
  }

  private compose(): RedundantMediaSnapshot {
    const { local, remoteParticipants } = this.run?.provider.getSnapshot() ?? EMPTY_SNAPSHOT;
    let state: RedundantMediaState = this.removed ? 'removed' : 'idle';
    if (this.run?.online) state = 'connected';
    else if (this.run) state = this.run.wasOnline ? 'reconnecting' : 'connecting';
    return {
      active: this.active,
      epoch: this.epoch,
      state,
      failoverSuggested: this.suggestion,
      intent: this.intent,
      local,
      remoteParticipants,
    };
  }

  private update(): void {
    const next = this.compose();
    const keys = Object.keys(next) as (keyof RedundantMediaSnapshot)[];
    if (keys.every((k) => next[k] === this.snapshot[k])) return;
    this.snapshot = next;
    this.changes.emit();
  }
}
