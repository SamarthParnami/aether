import { fileURLToPath } from 'node:url';

import { effectiveSlide, type Event, isMuted } from '@aether-rt/protocol';
import {
  type Browser,
  type BrowserContext,
  expect,
  type Page,
  test as base,
} from '@playwright/test';
import { preview } from 'vite';

import { AetherServer, freePort } from './aetherServer.js';
import { FaultProxy } from './faultProxy.js';
import { askRoom, foldEntries, foldLog, openLog, readLog, writtenBy } from './roomLog.js';

type Role = 'student' | 'tutor' | 'admin';

/** One person's browser window, on an internet connection of its own. */
export class Client {
  private scheduled = 0;

  constructor(
    readonly name: string,
    readonly role: Role,
    readonly page: Page,
    readonly net: FaultProxy,
  ) {}

  get id(): string {
    return this.name.toLowerCase();
  }
  root = () => this.page.locator('[data-status]').first();
  status = () => this.root().getAttribute('data-status');
  clientId = async () => (await this.root().getAttribute('data-client')) ?? '';
  /** How often this tab has loaded the page, itself included. Counted by the page: see COUNT_LOADS. */
  loadCount = () => this.page.evaluate(() => Number(sessionStorage.getItem('e2e-loads')));

  /**
   * Durable writes 1..n, each under a key of its own, made as fast as the page can, without waiting for each other. Returns at
   * once; `results()` tells how they ended.
   */
  async write(from: number, to: number, everyMs = 0): Promise<void> {
    this.scheduled += to - from + 1;
    await this.page.evaluate(
      ([a, b, ms, id]) => {
        const w = window as unknown as E2EWindow;
        w.results ??= [];
        for (let n = a; n <= b; n++) {
          setTimeout(
            () => {
              const i = w.results.push('pending') - 1;
              w.aether.write(`${id}/${n}`, n).then(
                () => (w.results[i] = 'ok'),
                (e: Error) => (w.results[i] = e.message),
              );
            },
            (n - a) * ms,
          );
        }
      },
      [from, to, everyMs, this.id] as const,
    );
  }
  /** From now on, note the longest time in which no timer of the page ran. */
  async watchTimers(): Promise<() => Promise<number>> {
    await this.page.evaluate(() => {
      const w = window as unknown as { longestStop: number };
      w.longestStop = 0;
      let last = Date.now();
      setInterval(() => {
        w.longestStop = Math.max(w.longestStop, Date.now() - last);
        last = Date.now();
      }, 50);
    });
    return () =>
      this.page.evaluate(() => (window as unknown as { longestStop: number }).longestStop);
  }
  results = (): Promise<string[] | undefined> =>
    this.page.evaluate(() => (window as unknown as E2EWindow).results);
  /** Why writes failed that this page has made. */
  failed = async (): Promise<string[]> =>
    ((await this.results()) ?? []).filter((r) => r !== 'ok' && r !== 'pending');
  /** How many of the scheduled writes have no outcome yet. */
  async unsettled(): Promise<number> {
    if (this.scheduled === 0) return 0;
    return this.scheduled - ((await this.results()) ?? []).filter((r) => r !== 'pending').length;
  }
}
export const COUNT_LOADS = `if (location.protocol === 'http:')
  sessionStorage.setItem('e2e-loads', String(Number(sessionStorage.getItem('e2e-loads')) + 1));`;

interface E2EWindow {
  aether: {
    write: (key: string, value: unknown) => Promise<void>;
    room: { getState: () => ReadonlyMap<string, Uint8Array> };
  };
  results: string[];
}

export interface JoinOptions {
  ttl?: number;
  /** Seconds between presence announcements. */
  presence?: number;
  browser?: Browser;
  /** Open as another tab of this client's browser window. */
  tabOf?: Client;
}

export class Class {
  readonly clients: Client[] = [];
  private readonly contexts: BrowserContext[] = [];
  private readonly nets: FaultProxy[] = [];

  constructor(
    readonly room: string,
    readonly server: AetherServer,
    private readonly webPort: number,
    private readonly browser: Browser,
  ) {}

  async join(name: string, role: Role, opts: JoinOptions = {}): Promise<Client> {
    const net = opts.tabOf?.net ?? (await FaultProxy.start(this.webPort));
    if (!opts.tabOf) this.nets.push(net);
    let context = opts.tabOf?.page.context();
    if (!context) {
      context = await (opts.browser ?? this.browser).newContext();
      await context.addInitScript(COUNT_LOADS);
      this.contexts.push(context);
    }
    const client = new Client(name, role, await context.newPage(), net);
    if (process.env.AETHER_E2E_NET) logNetwork(client);
    client.page.on('pageerror', (e) => expect.soft(e, `${name}'s page threw`).toBeUndefined());
    const query = new URLSearchParams({ name, role, room: this.room });
    if (opts.ttl) query.set('ttl', String(opts.ttl));
    if (opts.presence) query.set('presence', String(opts.presence));
    await client.page.goto(`http://127.0.0.1:${net.port}/?${query}`);
    await client.page.getByRole('button', { name: 'Join' }).click();
    this.clients.push(client);
    return client;
  }

  /** Someone in a browser that the test runs itself: a connection and the address to open. */
  async invite(name: string, role: Role): Promise<{ net: FaultProxy; url: string }> {
    const net = await FaultProxy.start(this.webPort);
    this.nets.push(net);
    const query = new URLSearchParams({ name, role, room: this.room });
    return { net, url: `http://127.0.0.1:${net.port}/?${query}` };
  }

  /** Close a window as a crash would: no goodbye reaches anyone. */
  async crash(client: Client): Promise<void> {
    client.net.set('refuse');
    await client.page.close();
    this.clients.splice(this.clients.indexOf(client), 1);
  }

  /**
   * The promise Aether makes. Everyone still here is live, at the end of the log and showing what the
   * log says; the log has no gap and no write twice or out of its writer's order; and no page was
   * reloaded, except as often as the test did so itself. Nobody was told that a write failed, and no
   * number is missing from a writer's own count unless the test had some `refused`.
   */
  async verify(
    opts: { reloads?: Map<Client, number>; timeout?: number; refused?: boolean } = {},
  ): Promise<Event[]> {
    const timeout = opts.timeout ?? 20_000;
    for (const c of this.clients)
      await expect(c.root(), `${c.name} is live`).toHaveAttribute('data-status', 'live', {
        timeout,
      });
    for (const c of this.clients)
      await expect.poll(() => c.unsettled(), { message: `${c.name}'s writes`, timeout }).toBe(0);
    if (!opts.refused)
      for (const c of this.clients)
        expect(await c.failed(), `${c.name}'s writes were all confirmed`).toEqual([]);
    for (const c of this.clients)
      await expect(c.page.getByTestId('saving'), `${c.name} has saved everything`).toHaveCount(0, {
        timeout,
      });

    const log = await readLog(this.server.port, this.room);
    log.forEach((e, i) => expect(e.roomSeq, 'the log has no gap').toBe(BigInt(i + 2)));
    const last = new Map<string, bigint>();
    for (const e of log) {
      const before = last.get(e.originClientId) ?? 0n;
      if (opts.refused) expect(e.originClientSeq, 'in order').toBeGreaterThan(before);
      else expect(e.originClientSeq, 'no write twice, missing or out of order').toBe(before + 1n);
      last.set(e.originClientId, e.originClientSeq);
    }

    const state = foldLog(log);
    const entries = foldEntries(log);
    const seq = String(log.length + 1);
    expect(await askRoom(this.server.port, this.room), 'what a newcomer gets').toEqual({
      seq: BigInt(seq),
      entries,
      classroom: state,
    });
    for (const c of this.clients) {
      await expect(c.root(), `${c.name} is at the end of the log`).toHaveAttribute(
        'data-seq',
        seq,
        {
          timeout,
        },
      );
      await expect(c.page.getByRole('alert'), `${c.name} saw no error`).toHaveCount(0);
      const shown = await c.page.evaluate(() => ({
        entries: [...(window as unknown as E2EWindow).aether.room.getState()].map(
          ([k, v]) => [k, new TextDecoder().decode(v)] as const,
        ),
        slide: Number(document.querySelector('[data-testid=slide]')?.getAttribute('data-index')),
        hands: [...document.querySelectorAll('[data-testid=hands] > li')].map((li) =>
          li.getAttribute('data-id'),
        ),
        muted: [...document.querySelectorAll('[data-testid=people] > li[data-muted=true]')].map(
          (li) => li.getAttribute('data-id') ?? '',
        ),
      }));
      expect(Object.fromEntries(shown.entries), `${c.name}'s room state`).toEqual(entries);
      expect(shown.slide, `${c.name}'s slide`).toBe(effectiveSlide(state)?.slideIndex ?? 0);
      expect(shown.hands, `${c.name}'s raised hands`).toEqual([...state.raisedHands]);
      const people = this.clients.map((p) => p.id).filter((id) => isMuted(state, id));
      expect([...new Set(shown.muted)].sort(), `${c.name}'s muted list`).toEqual(
        [...new Set(people)].sort(),
      );
      expect(await c.loadCount(), `${c.name} never had to reload`).toBe(
        1 + (opts.reloads?.get(c) ?? 0),
      );
    }
    return log;
  }

  async stop(): Promise<void> {
    await Promise.all(this.contexts.map((c) => c.close().catch(() => undefined)));
    await Promise.all(this.nets.map((n) => n.stop()));
  }
}

/** AETHER_E2E_NET=1: print every sign-in, socket and drop with its time, for debugging. */
function logNetwork({ name, page }: Client): void {
  const t0 = Date.now();
  const log = (what: string): void =>
    console.log(`${((Date.now() - t0) / 1000).toFixed(1).padStart(6)}s ${name}: ${what}`);
  page.on('request', (r) => r.url().includes('/v1/') && log('sign-in asked'));
  page.on('requestfinished', (r) => r.url().includes('/v1/') && log('sign-in answered'));
  page.on(
    'requestfailed',
    (r) => r.url().includes('/v1/') && log(`sign-in failed: ${r.failure()?.errorText}`),
  );
  page.on('websocket', (ws) => {
    log('socket dialed');
    let frames = 0;
    ws.on('framesent', () => ++frames === 1 && log('first frame sent'));
    let received = 0;
    ws.on('framereceived', () => ++received === 1 && log('first frame received'));
    ws.on('socketerror', (e) => log(`socket error: ${e}`));
    ws.on('close', () => log(`socket closed after ${received} frames`));
  });
}

/** The numbers a client committed with `write`, as the log has them. */
export function numbers(log: Event[], clientId: string): number[] {
  return writtenBy(log, clientId).flatMap((b) =>
    b?.kind.case === 'kvSet' ? [Number(new TextDecoder().decode(b.kind.value.value))] : [],
  );
}
export const upTo = (n: number): number[] => Array.from({ length: n }, (_, i) => i + 1);

export const test = base.extend<
  { lesson: Class; brandNew: boolean },
  { stack: { server: AetherServer; web: number } }
>({
  stack: [
    async ({}, use) => {
      const server = await AetherServer.start();
      process.env.AETHER_SERVER = `http://127.0.0.1:${server.port}`; // read by vite.config.ts
      const web = await freePort();
      const site = await preview({
        configFile: fileURLToPath(new URL('../vite.config.ts', import.meta.url)),
        preview: { port: web, strictPort: true, host: '127.0.0.1' },
        logLevel: 'silent',
      });
      await use({ server, web });
      await site.close();
      await server.remove();
    },
    { scope: 'worker' },
  ],
  /** Leave the log empty. `readLog` and `verify` need its first event, so they do not work then. */
  brandNew: [false, { option: true }],
  lesson: async ({ stack, browser, brandNew }, use, info) => {
    const lesson = new Class(
      `c-${info.testId.slice(-20)}-${info.repeatEachIndex}`,
      stack.server,
      stack.web,
      browser,
    );
    if (!brandNew) await openLog(stack.server.port, lesson.room);
    await use(lesson);
    await lesson.stop();
  },
});
export { expect };
