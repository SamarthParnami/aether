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
import { reportTo, toError } from './provider.js';
import { defaultSchedule, type Schedule } from './schedule.js';
import { EMPTY_SNAPSHOT } from './snapshot.js';
import {
  type LocalMedia,
  MEDIA_SOURCES,
  type MediaCredentials,
  type MediaProvider,
  type MediaSource,
  type RemoteParticipant,
} from './types.js';

export interface RedundantMediaOptions {
  primary: MediaProvider;
  standby: MediaProvider;
  /** Fetch credentials for a provider, by name. Called per attempt, since tokens expire. */
  credentials: (provider: string) => MediaCredentials | Promise<MediaCredentials>;
  /** How long the active provider may be down before a failover is suggested. Default 8000. */
  graceMs?: number;
  /**
   * How long one attempt may take, credentials included, before it is abandoned. Default 15000. Time
   * spent waiting for a host to let us in does not count.
   */
  connectTimeoutMs?: number;
  /** How long the vendor may try to recover by itself before we start a new session. Default 60000. */
  reconnectTimeoutMs?: number;
  /**
   * The longest wait before retry `n` (0-based), in ms; jitter makes the real one 50–100% of it.
   * Default: exponential 500ms→10s cap.
   */
  retryDelayMs?: (attempt: number) => number;
  /** How long a connection must last before `retryDelayMs` starts from 0 again. Default 30000. */
  stableMs?: number;
  /** For the jitter: a number in [0, 1). Default `Math.random`. */
  random?: () => number;
  /** Failures nobody is awaiting: a connect attempt, a republish, a teardown. */
  onError?: (error: Error) => void;
  schedule?: Schedule;
}

/**
 * `waiting` means a host has yet to let us in. `reconnecting` covers both the vendor's own recovery and our retries. `removed` is final until
 * {@link RedundantMedia.start}: the user was removed, or the room was closed.
 */
export type RedundantMediaState =
  | 'idle'
  | 'connecting'
  | 'waiting'
  | 'connected'
  | 'reconnecting'
  | 'removed';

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

/** `getUserMedia` errors that mean "no" however good the connection is. */
const DEVICE_REFUSALS: ReadonlySet<string> = new Set([
  'NotAllowedError',
  'NotFoundError',
  'NotReadableError',
]);

type TimerKind = 'connect' | 'reconnect' | 'retry' | 'stable';

/** One period on one provider. Replaced, never reused, so stale callbacks are easy to spot. */
interface Run {
  readonly provider: MediaProvider;
  /** Settles the connect attempt in flight, if any; also its identity. */
  attempt: ((error?: Error) => void) | undefined;
  failures: number;
  /** What we are waiting for, by connection state; see {@link RedundantMedia.syncTimer}. */
  timer: { readonly kind: TimerKind; readonly cancel: () => void } | undefined;
  unsubscribe: () => void;
  online: boolean;
  wasOnline: boolean;
  /** How many times it went offline. */
  drops: number;
  /** The request being applied to each source, if any. */
  readonly applying: Record<MediaSource, number | undefined>;
}

const NOTHING_ON: LocalMedia = EMPTY_SNAPSHOT.local;

const hasSession = ({ provider }: Run): boolean => {
  const { state } = provider.getSnapshot();
  return state === 'connected' || state === 'reconnecting';
};

export class RedundantMedia {
  private readonly opts: Required<RedundantMediaOptions>;
  private readonly changes = new Emitter<[]>();
  private active: string;
  private epoch = 0;
  private intent = NOTHING_ON;
  /** Counts the user's requests, so a late failure cannot overwrite a newer one. */
  private readonly requests: Record<MediaSource, number> = { microphone: 0, camera: 0 };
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
      reconnectTimeoutMs: 60000,
      retryDelayMs: (attempt) => Math.min(10000, 500 * 2 ** attempt),
      stableMs: 30000,
      random: Math.random,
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

  /**
   * Leave, and forget what the user had on. Both sources are told to stop before this returns; the
   * promise settles when the vendor has let go, and rejects if it still has not after a few tries.
   */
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
        this.endRun().catch(this.report);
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
   * and is applied on connect. Rejects, and drops the intent, if the vendor or the user refuses; a
   * failure caused by a drop is not a refusal, and is tried again on recovery.
   */
  publish(source: MediaSource): Promise<void> {
    return this.setIntent(source, true);
  }

  /** Turn a source off, at once, even while the connection is down or a publish is pending. */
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
    const offChange = provider.subscribe(() => this.onProviderChange(run));
    const offEvent = provider.on((e) => {
      if (this.run === run && e.type === 'muted') this.onMuted(e.source);
    });
    const run: Run = {
      provider,
      attempt: undefined,
      failures: 0,
      timer: undefined,
      unsubscribe: () => {
        offChange();
        offEvent();
      },
      online: false,
      wasOnline: false,
      drops: 0,
      applying: { microphone: undefined, camera: undefined },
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
    this.setTimer(run, undefined);
    run.unsubscribe();
    return run.provider.disconnect();
  }

  private connect(run: Run): void {
    const settle = (error?: Error): void => {
      if (run.attempt !== settle) return; // timed out, or the run is over
      run.attempt = undefined;
      if (error) {
        run.provider.disconnect().catch(this.report);
        this.report(error);
      }
      this.onProviderChange(run);
    };
    const establish = async (): Promise<void> => {
      const credentials = await this.opts.credentials(run.provider.name);
      if (run.attempt === settle) await run.provider.connect(credentials);
    };
    run.attempt = settle;
    this.syncTimer(run);
    establish().then(
      () => settle(),
      (e: unknown) => settle(toError(e)),
    );
  }

  private onProviderChange(run: Run): void {
    if (this.run !== run) return;
    const { state, endReason } = run.provider.getSnapshot();
    if (endReason === 'removed') {
      this.removed = true;
      this.endRun().catch(this.report);
    } else {
      if (state === 'connected') {
        this.clearGrace();
        const recovered = !run.online;
        run.online = run.wasOnline = true;
        if (recovered) this.applyIntent(run);
      } else {
        if (run.online) run.drops++;
        run.online = false;
        if (state === 'waiting') this.clearGrace();
        else this.armGrace();
      }
      this.syncTimer(run);
    }
    this.update();
  }

  /** Each connection state waits for one thing. Entering a state starts its timer. */
  private syncTimer(run: Run): void {
    const { connectTimeoutMs, reconnectTimeoutMs, stableMs, retryDelayMs, random } = this.opts;
    const { name } = run.provider;
    switch (run.provider.getSnapshot().state) {
      case 'connected':
        if (run.failures === 0) return this.setTimer(run, undefined);
        return this.setTimer(run, 'stable', stableMs, () => (run.failures = 0));
      case 'waiting': // for a person, so there is no limit
        return this.setTimer(run, undefined);
      case 'reconnecting':
        return this.setTimer(run, 'reconnect', reconnectTimeoutMs, () => {
          run.provider.disconnect().catch(this.report); // its state change starts the retry
          this.report(new Error(`media: ${name} did not recover`));
        });
      default:
        if (run.attempt) {
          return this.setTimer(run, 'connect', connectTimeoutMs, () =>
            run.attempt?.(new Error(`media: ${name} connect timed out`)),
          );
        }
        if (run.timer?.kind === 'retry') return;
        this.setTimer(run, 'retry', retryDelayMs(run.failures) * (0.5 + random() / 2), () => {
          run.failures++;
          this.connect(run);
        });
    }
  }

  /** Replace the run's timer. One of the same kind keeps running. */
  private setTimer(run: Run, kind: undefined): void;
  private setTimer(run: Run, kind: TimerKind, ms: number, fn: () => void): void;
  private setTimer(run: Run, kind: TimerKind | undefined, ms = 0, fn = (): void => {}): void {
    if (run.timer?.kind === kind) return;
    run.timer?.cancel();
    run.timer = kind && {
      kind,
      cancel: this.opts.schedule(() => {
        run.timer = undefined;
        fn();
      }, ms),
    };
  }

  /** Back online: say again what the user wants. The provider skips what is already so. */
  private applyIntent(run: Run): void {
    for (const source of MEDIA_SOURCES) {
      // Still in flight: a second call would show a refused user a second prompt.
      if (run.applying[source] === this.requests[source]) continue;
      this.apply(run, source).catch(this.report);
    }
  }

  /** Drop the intent, or the next session would undo a teacher's mute. */
  private onMuted(source: MediaSource): void {
    this.requests[source]++;
    this.setIntentValue(source, false);
    this.update();
  }

  private setIntentValue(source: MediaSource, on: boolean): void {
    if (this.intent[source] !== on) this.intent = { ...this.intent, [source]: on };
  }

  private async setIntent(source: MediaSource, wanted: boolean): Promise<void> {
    this.requests[source]++;
    this.setIntentValue(source, wanted);
    this.update();
    const { run } = this;
    // Only "on" waits for a drop to end.
    if (run && (wanted ? run.online : hasSession(run))) await this.apply(run, source);
  }

  private async apply(run: Run, source: MediaSource): Promise<void> {
    const request = this.requests[source];
    const wanted = this.intent[source];
    const { drops } = run;
    run.applying[source] = request;
    try {
      await (wanted ? run.provider.publish(source) : run.provider.unpublish(source));
    } catch (e) {
      if (this.run !== run) return;
      const dropped = !run.online || run.drops !== drops;
      const refused = e instanceof Error && DEVICE_REFUSALS.has(e.name);
      const current = this.requests[source] === request;
      if (wanted && dropped && !refused) {
        // If still down, recovery does it. If back already, it skipped this one as in flight.
        if (run.online && current) await this.apply(run, source);
        return;
      }
      if (!wanted && !hasSession(run)) return; // nothing is sent any more
      if (wanted && current) this.setIntentValue(source, false);
      this.update();
      throw e;
    } finally {
      if (run.applying[source] === request) run.applying[source] = undefined;
    }
  }

  private readonly report = (e: unknown): void => reportTo(this.opts.onError, e);

  private armGrace(): void {
    if (this.cancelGrace || this.suggestion) return;
    if (this.run?.provider.getSnapshot().state === 'waiting') return; // for a host, not a fault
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
    const provider = this.run?.provider.getSnapshot() ?? EMPTY_SNAPSHOT;
    const { local, remoteParticipants } = provider;
    let state: RedundantMediaState = this.removed ? 'removed' : 'idle';
    if (this.run?.online) state = 'connected';
    else if (provider.state === 'waiting') state = 'waiting';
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
