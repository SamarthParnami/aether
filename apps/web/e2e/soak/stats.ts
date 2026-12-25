export interface Spread {
  n: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
}

export function spread(values: number[]): Spread {
  const s = [...values].sort((a, b) => a - b);
  const p = (q: number): number => s[Math.min(s.length - 1, Math.floor(q * s.length))] ?? 0;
  return { n: s.length, p50: p(0.5), p95: p(0.95), p99: p(0.99), max: s.at(-1) ?? 0 };
}

export interface Trend {
  perHour: number;
  first: number;
  last: number;
}

/** Slope by least squares, and the means of the first and the last third. */
export function trend(points: [hours: number, value: number][]): Trend | undefined {
  if (points.length < 3) return undefined;
  const mean = (v: number[]): number => v.reduce((a, b) => a + b, 0) / v.length;
  const mx = mean(points.map(([x]) => x));
  const my = mean(points.map(([, y]) => y));
  const top = points.reduce((sum, [x, y]) => sum + (x - mx) * (y - my), 0);
  const bottom = points.reduce((sum, [x]) => sum + (x - mx) ** 2, 0);
  const third = Math.ceil(points.length / 3);
  const values = points.map(([, y]) => y);
  return {
    perHour: top / bottom,
    first: mean(values.slice(0, third)),
    last: mean(values.slice(-third)),
  };
}

/** Lists of numbers under a name. */
export class Samples extends Map<string, number[]> {
  put(key: string, ...values: number[]): void {
    const list = this.get(key);
    if (list) for (const v of values) list.push(v);
    else this.set(key, values);
  }
}
