import type { Client } from './fixtures.js';

export interface Usage {
  JSHeapUsedSize: number;
  JSEventListeners: number;
  Nodes: number;
}

/** What a Chromium page holds on to, after a garbage collection. */
export async function usage(c: Client): Promise<Usage> {
  const cdp = await c.page.context().newCDPSession(c.page);
  await cdp.send('Performance.enable');
  for (let i = 0; i < 3; i++) await cdp.send('HeapProfiler.collectGarbage');
  const { metrics } = await cdp.send('Performance.getMetrics');
  await cdp.detach();
  return Object.fromEntries(metrics.map((m) => [m.name, m.value])) as unknown as Usage;
}
