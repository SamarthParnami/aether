import type { Schedule } from '../redundant.js';

/** Let every already-runnable promise callback finish. */
export const flush = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/** Time that moves only when told to. */
export class ManualClock {
  private now = 0;
  private timers: { at: number; fn: () => void }[] = [];

  readonly schedule: Schedule = (fn, ms) => {
    const timer = { at: this.now + ms, fn };
    this.timers.push(timer);
    return () => {
      this.timers = this.timers.filter((t) => t !== timer);
    };
  };

  get pending(): number {
    return this.timers.length;
  }

  /** Fire due timers in order, settling promises after each, so chained timers work. */
  async advance(ms: number): Promise<void> {
    const end = this.now + ms;
    await flush();
    for (;;) {
      const next = this.timers.filter((t) => t.at <= end).sort((a, b) => a.at - b.at)[0];
      if (!next) break;
      this.timers = this.timers.filter((t) => t !== next);
      this.now = next.at;
      next.fn();
      await flush();
    }
    this.now = end;
  }
}
