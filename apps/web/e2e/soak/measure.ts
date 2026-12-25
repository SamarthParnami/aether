import { appendFileSync } from 'node:fs';

import { type ClassroomState, emptyClassroom, type Event, foldClassroom } from '@aether/protocol';

import { digest, type Notes } from './pageProbe.js';
import { Samples, spread } from './stats.js';

/**
 * How long after a fault is over its effects may still show. The worst is a dial that began in the
 * outage: the SDK gives it up to 60 s, waits up to 5 s, and dials again.
 */
const SETTLE_MS = 75_000;
/** The SDK sends a write again after 5 s. Without a fault, nothing should ever need that. */
const CALM_MAX_MS = 5000;
/** Median from click to screen on one page in one window. See README.md for the measurements. */
const CALM_MEDIAN_MS = 150;
const FEWEST_SAMPLES = 20;

/** One load of one page. */
export interface View {
  readonly name: string;
  readonly browser: string;
  /** When it first showed the class; it answers for writes made after that. */
  since: number;
  seq: number;
  diverged: boolean;
  /** Its faults that are over, but it has shown nothing new since. */
  waiting: { kind: string; since: number }[];
}
export const newView = (name: string, browser: string): View => ({
  name,
  browser,
  since: Infinity,
  seq: 0,
  diverged: false,
  waiting: [],
});

export interface Disturbance {
  /** Whom it hits; undefined for everyone. */
  who: string | undefined;
  start: number;
  end: number;
}

interface Write {
  who: View;
  kind: string;
  at: number;
  confirmed?: number;
  seq?: number;
}
interface Tracked {
  seq: number;
  id: string;
  shown: Map<View, number>;
}

/** Follows every write from the click to every screen, and compares each screen with the log. */
export class Measure {
  readonly disturbances: Disturbance[] = [];
  readonly recent: unknown[] = [];
  readonly overall = new Samples();
  readonly recoveries = new Samples();
  readonly windows: Record<string, unknown>[] = [];
  confirmedWrites = 0;
  private window = new Samples();
  private perPage = new Samples();
  private readonly writes = new Map<string, Write>();
  private readonly events = new Map<number, Tracked>();
  private readonly logged = new Map<string, number>();
  private readonly digests = new Map<number, number>();
  private readonly entries = new Map<string, Uint8Array>();
  private classroom: ClassroomState = emptyClassroom();

  constructor(
    private readonly file: string,
    private readonly fail: (check: string, detail: string) => void,
  ) {}

  line(type: string, data: object): void {
    const line = { t: new Date().toISOString(), type, ...data };
    this.recent.push(line);
    if (this.recent.length > 300) this.recent.shift();
    appendFileSync(this.file, `${JSON.stringify(line)}\n`);
  }

  /** Writes that nobody has confirmed yet, from pages that are still there. */
  unsettled = (views: View[]): number =>
    [...this.writes.values()].filter((w) => w.confirmed === undefined && views.includes(w.who))
      .length;

  /** `notes` were taken from the pages before `log` was read, so the log holds all they show. */
  add(notes: [View, Notes][], log: Event[], views: View[]): void {
    for (const e of log) this.addEvent(e);
    for (const [view, n] of notes) {
      const id = (i: number): string => `${n.clientId}/${i}`;
      for (const [i, kind, at] of n.issued) this.writes.set(id(i), { who: view, kind, at });
      for (const [i, at, error] of n.settled) {
        const write = this.writes.get(id(i));
        if (error || !write) {
          this.fail('write refused', `${view.name}'s write ${i}: ${error ?? 'never issued'}`);
          this.writes.delete(id(i));
          continue;
        }
        write.confirmed = at;
        this.confirmedWrites++;
        if (!this.logged.has(id(i)))
          this.fail('confirmed, not in the log', `${view.name}'s write ${i} (${write.kind})`);
      }
      for (const [seq, state] of n.states) this.compare(view, seq, state);
      for (const [seq, at] of n.shown) this.show(view, seq, at);
    }
    this.finish(views);
  }

  private addEvent(e: Event): void {
    const seq = Number(e.roomSeq);
    const id = `${e.originClientId}/${e.originClientSeq}`;
    if (this.logged.has(id))
      this.fail('written twice', `${id} at ${this.logged.get(id)} and ${seq}`);
    this.logged.set(id, seq);
    if (e.body?.kind.case === 'kvSet')
      this.entries.set(e.body.kind.value.key, e.body.kind.value.value);
    if (e.body) this.classroom = foldClassroom(this.classroom, e.body);
    this.digests.set(seq, digest(this.entries, this.classroom));
    this.digests.delete(seq - 20_000); // far more than anyone catches up on
    this.events.set(seq, { seq, id, shown: new Map() });
  }

  private compare(view: View, seq: number, state: number): void {
    if (view.diverged || seq === 0 || this.digests.get(seq) === state) return;
    view.diverged = true; // everything after it is wrong too
    this.fail('state differs from the log', `${view.name} (${view.browser}) at ${seq}`);
  }

  private show(view: View, seq: number, at: number): void {
    if (view.seq === 0) view.since = at;
    else for (let s = view.seq + 1; s <= seq; s++) this.events.get(s)?.shown.set(view, at);
    if (seq < view.seq) this.fail('went back', `${view.name} from ${view.seq} to ${seq}`);
    view.seq = seq;
    for (const w of view.waiting.filter((x) => at >= x.since)) {
      this.recoveries.put(`${w.kind} ${view.browser}`, at - w.since);
      view.waiting.splice(view.waiting.indexOf(w), 1);
    }
  }

  /** From the end of a fault on, note how long `views` take to show something new. */
  healed(kind: string, views: View[]): void {
    const since = Date.now();
    for (const view of views) {
      // Two faults at once would be counted twice, and one of them wrongly.
      const others = this.disturbances.filter((d) => d.who === view.name);
      if (kind !== 'kill' || others.every((d) => d.end + SETTLE_MS < since))
        view.waiting.push({ kind, since });
    }
  }

  /** Take the times of every event that all pages have shown. */
  private finish(views: View[]): void {
    for (const [seq, e] of this.events) {
      const write = this.writes.get(e.id);
      const due = views.filter((v) => !write || v.since < write.at);
      if (due.some((v) => !e.shown.has(v) && v.seq < seq)) continue;
      if (write && write.confirmed === undefined && views.includes(write.who)) continue;
      this.events.delete(seq);
      this.writes.delete(e.id);
      if (!write) continue; // the auditor's, or its page closed before it could tell
      if (write.confirmed !== undefined) this.sample('confirm', write, write.who, write.confirmed);
      for (const [view, at] of e.shown)
        if (view.since < write.at) this.sample('show', write, view, at);
      const shown = Object.fromEntries([...e.shown].map(([v, at]) => [v.name, at - write.at]));
      const { kind, at, confirmed, who } = write;
      const confirm = confirmed && confirmed - at;
      this.line('event', { seq, by: who.name, kind, at, confirm, shown });
    }
  }

  private sample(what: string, write: Write, view: View, at: number): void {
    const hits = this.disturbances.filter(
      (d) =>
        (d.who === undefined || d.who === write.who.name || d.who === view.name) &&
        d.start <= at &&
        d.end + SETTLE_MS >= write.at,
    );
    // The length of an outage is ours, not Aether's: count from its end.
    const from = Math.max(write.at, ...hits.map((d) => d.end).filter((end) => end <= at));
    const ms = at - from;
    this.window.put(`${what} ${hits.length > 0 ? 'fault' : 'calm'} ${view.browser}`, ms);
    if (hits.length > 0) return;
    if (what === 'show') this.perPage.put(`${view.name} (${view.browser})`, ms);
    if (ms > CALM_MAX_MS)
      this.fail(
        'slow without a fault',
        `${write.kind} by ${write.who.name}: ${what} on ${view.name} after ${ms} ms`,
      );
  }

  closeWindow(extra: object): void {
    const delays = Object.fromEntries([...this.window].sort().map(([k, v]) => [k, spread(v)]));
    const medians = [...this.perPage]
      .filter(([, v]) => v.length >= FEWEST_SAMPLES)
      .map(([page, v]) => ({ page, p50: spread(v).p50 }))
      .sort((a, b) => b.p50 - a.p50);
    for (const { page, p50 } of medians)
      if (p50 > CALM_MEDIAN_MS) this.fail('slow page', `${page}: median ${p50} ms without a fault`);
    const window = { ended: new Date().toISOString(), delays, slowestPage: medians[0], ...extra };
    this.windows.push(window);
    this.line('window', window);
    for (const [k, v] of this.window) this.overall.put(k, ...v);
    this.window = new Samples();
    this.perPage = new Samples();
    const old = Date.now() - 2 * SETTLE_MS;
    this.disturbances.splice(0, Infinity, ...this.disturbances.filter((d) => d.end > old));
  }
}
