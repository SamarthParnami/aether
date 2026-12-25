import { mulberry32 } from '../random.js';

export type FaultKind =
  /** Every connection reset, once. */
  | 'cut'
  | 'refuse'
  | 'blackhole'
  | 'deaf'
  | 'slow'
  /** kill -9 of the server, and a restart on the same data. */
  | 'kill'
  | 'reload'
  /** The tab closed, with or without a goodbye, and opened again. */
  | 'close'
  | 'crash'
  /** A student leaves for good, and a new one comes. */
  | 'swap';

export interface Fault {
  /** Seconds from the start of its cycle. */
  at: number;
  kind: FaultKind;
  who: string;
  /** How long it lasts, in seconds. */
  lasts: number;
  /** Who comes instead, for a swap. */
  next?: string;
}

/** Faults per minute, for the whole class, and the longest each may last, in seconds. */
const FAULTS: Record<FaultKind, [perMinute: number, longest: number]> = {
  cut: [1, 0],
  refuse: [0.4, 180],
  blackhole: [0.4, 180],
  deaf: [0.2, 20],
  slow: [0.4, 90],
  kill: [0.25, 10],
  reload: [0.5, 0],
  close: [0.2, 20],
  crash: [0.2, 20],
  swap: [0.2, 10],
};
/** These end the page, so they only hit pages that are not watched for leaks or reloads. */
const ENDS_PAGE: FaultKind[] = ['reload', 'close', 'crash', 'swap'];

/** Every fault of the run, from the seed alone: one list per cycle. All are over when theirs ends. */
export function plan(
  seed: number,
  cycles: number,
  cycleSeconds: number,
  steady: readonly string[],
  moving: readonly string[],
): Fault[][] {
  const random = mulberry32(seed);
  const movers = [...moving];
  let newcomers = 0;
  const kinds = Object.keys(FAULTS) as FaultKind[];
  const total = kinds.reduce((sum, k) => sum + FAULTS[k][0], 0);
  const pickKind = (): FaultKind => {
    let r = random() * total;
    return kinds.find((k) => (r -= FAULTS[k][0]) < 0) ?? 'cut';
  };
  return Array.from({ length: cycles }, () => {
    const faults: Fault[] = [];
    const busy = new Map<string, number>();
    for (let at = 0; ; ) {
      at += (-Math.log(1 - random()) * 60) / total;
      if (at > cycleSeconds - 5) return faults;
      const kind = pickKind();
      const longest = Math.min(FAULTS[kind][1], cycleSeconds - at);
      const lasts = longest === 0 ? 0 : 2 * Math.max(1, longest / 2) ** random(); // short ones more often
      const from =
        kind === 'kill' ? ['server'] : ENDS_PAGE.includes(kind) ? movers : [...steady, ...movers];
      const free = from.filter((n) => (busy.get(n) ?? 0) < at);
      const who = free[Math.floor(random() * free.length)];
      if (!who) continue;
      busy.set(who, at + lasts + 10);
      const fault: Fault = { at, kind, who, lasts };
      if (kind === 'swap') {
        fault.next = `new${++newcomers}`;
        movers[movers.indexOf(who)] = fault.next;
        busy.set(fault.next, at + lasts + 10);
      }
      faults.push(fault);
    }
  });
}
