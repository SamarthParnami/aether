import { sleep } from './faultProxy.js';
import { type Client, expect, test } from './fixtures.js';

// A leak ends in a slow tab that somebody has to reload. Chromium only: it can say what is in use.
const ROUNDS = Number(process.env.AETHER_E2E_ROUNDS ?? 60);

interface Usage {
  JSHeapUsedSize: number;
  JSEventListeners: number;
  Nodes: number;
}

async function usage(c: Client): Promise<Usage> {
  const cdp = await c.page.context().newCDPSession(c.page);
  await cdp.send('Performance.enable');
  for (let i = 0; i < 3; i++) await cdp.send('HeapProfiler.collectGarbage');
  const { metrics } = await cdp.send('Performance.getMetrics');
  await cdp.detach();
  return Object.fromEntries(metrics.map((m) => [m.name, m.value])) as unknown as Usage;
}

test('many reconnects and thousands of events leave nothing behind', async ({ lesson }) => {
  test.setTimeout(ROUNDS * 2000 + 90_000);
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  const round = async (): Promise<void> => {
    // The same keys again and again, so the room itself does not grow.
    await tara.page.evaluate(async () => {
      const { aether } = window as unknown as {
        aether: { write: (k: string, v: number) => Promise<void> };
      };
      await Promise.all(Array.from({ length: 50 }, (_, i) => aether.write(`k${i}`, Math.random())));
    });
    for (const c of [tara, sam]) c.net.cut();
    for (const c of [tara, sam])
      await expect(c.root()).not.toHaveAttribute('data-status', 'live', { timeout: 5000 });
    for (const c of [tara, sam]) await expect(c.root()).toHaveAttribute('data-status', 'live');
  };

  const measure = async (): Promise<Usage[]> => {
    await lesson.verify();
    await sleep(1000);
    return [await usage(tara), await usage(sam)];
  };

  for (let i = 0; i < 10; i++) await round(); // caches and compiled code settle
  const samples = [await measure()];
  for (let half = 0; half < 2; half++) {
    for (let i = 0; i < ROUNDS / 2; i++) await round();
    samples.push(await measure());
  }

  for (const [i, name] of ['Tara', 'Sam'].entries()) {
    const [a, b, c] = samples.map((s) => s[i]);
    if (!a || !b || !c) throw new Error('not measured');
    const kB = [a, b, c].map((u) => Math.round(u.JSHeapUsedSize / 1024));
    console.log(
      `${name}, ${ROUNDS} reconnects: heap ${kB.join(' → ')} kB, ` +
        `listeners ${a.JSEventListeners} → ${c.JSEventListeners}, nodes ${a.Nodes} → ${c.Nodes}`,
    );
    // A leak grows in both halves; a cache that fills late, or a low first reading, in one.
    const grown = Math.min(
      b.JSHeapUsedSize - a.JSHeapUsedSize,
      c.JSHeapUsedSize - b.JSHeapUsedSize,
    );
    expect(grown / 1024 / (ROUNDS / 2), `${name}: kB kept per reconnect`).toBeLessThan(5);
    expect(c.JSEventListeners, `${name}'s listeners`).toBeLessThanOrEqual(a.JSEventListeners + 5);
    expect(c.Nodes, `${name}'s DOM nodes`).toBeLessThanOrEqual(a.Nodes + 50);
  }
});
