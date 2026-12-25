import { copyFile, mkdir, writeFile } from 'node:fs/promises';
import { cpus, loadavg } from 'node:os';
import { join, resolve } from 'node:path';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

import { type Browser, chromium, expect, firefox, webkit } from '@playwright/test';
import { preview } from 'vite';

import { AetherServer, freePort } from '../aetherServer.js';
import { sleep } from '../faultProxy.js';
import { Class, type Client } from '../fixtures.js';
import { mulberry32 } from '../random.js';
import { openLog } from '../roomLog.js';
import { type Usage, usage } from '../usage.js';
import { Journal } from './journal.js';
import { Measure, newView, type View } from './measure.js';
import { footprints } from './memory.js';
import { type Notes, PROBE, type ProbedWindow } from './pageProbe.js';
import { type Fault, plan } from './schedule.js';
import { spread, trend } from './stats.js';

const ENGINES = { chromium, firefox, webkit };
type Engine = keyof typeof ENGINES;
const ORDER = Object.keys(ENGINES) as Engine[];

const CYCLE_MIN = 5;
const WINDOW_MIN = 10;
const WARM_UP_H = 1 / 6;
/** A page may grow by this much. See README.md for the measurements. */
const HEAP_MB_PER_HOUR = 3;
const HEAP_MB = 0.5;

interface Member {
  readonly client: Client;
  readonly engine: Engine;
  view: View;
  /** Its page is going away or loading: nobody clicks in it or asks it anything. */
  busy: boolean;
}

export async function main(argv: string[]): Promise<void> {
  const { values } = parseArgs({
    args: argv,
    options: {
      minutes: { type: 'string', default: '180' },
      students: { type: 'string', default: '24' },
      seed: { type: 'string', default: String(Date.now() % 1e9) },
      out: { type: 'string' },
    },
  });
  if (!values.out) throw new Error('--out: a folder for the results, outside the repo');
  const [minutes, students, seed] = [values.minutes, values.students, values.seed].map(Number);
  if (!minutes || !students || seed === undefined) throw new Error('numbers, please');
  const soak = new Soak(minutes, students, seed, resolve(values.out));
  process.exit((await soak.run()) ? 0 : 1); // whatever a browser left open does not hold us
}

class Soak {
  private readonly members: Member[] = [];
  private readonly reloads = new Map<Client, number>();
  private readonly browsers = {} as Record<Engine, Browser>;
  private readonly pids: Record<string, number> = {};
  private readonly tasks = new Set<Promise<void>>();
  private readonly failures: string[] = [];
  private readonly evidence = new Map<string, number>();
  private readonly saving: Promise<void>[] = [];
  private readonly memory: {
    hours: number;
    mb: Record<string, number>;
    heap: Record<string, Usage>;
  }[] = [];
  private readonly loop = monitorEventLoopDelay();
  private readonly random: () => number;
  private readonly measure: Measure;
  private readonly startedAt = Date.now();
  private readonly steady: string[] = ['Tara', 'Ada'];
  private schedule: Fault[][] = [];
  private server!: AetherServer;
  private lesson!: Class;
  private journal!: Journal;
  private stopped = false;
  private paused = true;
  private killing = false;
  private missed = 0;

  constructor(
    private readonly minutes: number,
    private readonly students: number,
    private readonly seed: number,
    private readonly out: string,
  ) {
    this.random = mulberry32(seed ^ 0x5eed);
    this.measure = new Measure(join(out, 'soak.jsonl'), (check, detail) =>
      this.fail(check, detail),
    );
  }

  async run(): Promise<boolean> {
    await mkdir(join(this.out, 'data'), { recursive: true });
    process.once('SIGINT', () => {
      console.log('\nstopping; Ctrl-C again to stop at once');
      this.stopped = true;
      process.once('SIGINT', () => process.exit(130));
    });
    process.on('exit', () => void this.server?.kill());
    const web = await this.setUp();
    const cycles = Math.max(3, Math.round(this.minutes / CYCLE_MIN));
    const cycleMs = (this.minutes * 60_000) / cycles;
    const names = Array.from({ length: this.students }, (_, i) => `s${i + 1}`);
    // Half of each browser's pages stay open to the end.
    const moving = names.filter((_, i) => Math.floor(i / ORDER.length) % 2 === 1);
    this.steady.push(...names.filter((n) => !moving.includes(n)));
    this.schedule = plan(this.seed, cycles, cycleMs / 1000, this.steady, moving);
    const { minutes, seed, students } = this;
    this.measure.line('start', { minutes, students, seed, cycles, schedule: this.schedule });
    console.log(
      `seed ${seed}: ${cycles} rounds of ${(cycleMs / 60_000).toFixed(1)} min, results in ${this.out}`,
    );

    try {
      await this.add('Tara', 'tutor', 'chromium');
      await this.add('Ada', 'admin', 'firefox');
      for (const [i, name] of names.entries())
        await this.add(name, 'student', ORDER[i % ORDER.length] ?? 'chromium');
      const collecting = this.collectForever();
      const driving = this.drive();
      await this.quietPoint();
      this.loop.enable();
      let windowEnds = Date.now() + WINDOW_MIN * 60_000;
      for (const [i, faults] of this.schedule.entries()) {
        this.paused = false;
        await this.cycle(faults, cycleMs);
        this.paused = true;
        await this.quietPoint();
        const last = this.stopped || i === cycles - 1;
        if (last || Date.now() > windowEnds) {
          windowEnds = Date.now() + WINDOW_MIN * 60_000;
          this.closeWindow();
        }
        if (this.stopped) break;
      }
      this.stopped = true;
      await Promise.all([collecting, driving]);
    } catch (e) {
      this.fail('the run broke off', e instanceof Error ? (e.stack ?? e.message) : String(e));
    }
    this.stopped = true;
    this.checkHeap();
    await this.summary();
    await Promise.allSettled(this.saving);
    await this.lesson.stop();
    await Promise.all(Object.values(this.browsers).map((b) => b.close().catch(() => undefined)));
    await web.close();
    await this.server.kill();
    return this.failures.length === 0;
  }

  private async setUp(): Promise<{ close: () => Promise<void> }> {
    this.server = await AetherServer.start(join(this.out, 'data'));
    process.env.AETHER_SERVER = `http://127.0.0.1:${this.server.port}`; // read by vite.config.ts
    const port = await freePort();
    const web = await preview({
      configFile: fileURLToPath(new URL('../../vite.config.ts', import.meta.url)),
      preview: { port, strictPort: true, host: '127.0.0.1' },
      logLevel: 'silent',
    });
    for (const engine of ORDER) {
      const options = { handleSIGINT: false, handleSIGTERM: false, handleSIGHUP: false };
      const server = await ENGINES[engine].launchServer(options);
      this.browsers[engine] = await ENGINES[engine].connect(server.wsEndpoint());
      this.pids[engine] = server.process().pid ?? 0;
    }
    const room = `soak-${this.seed}`;
    this.lesson = new Class(room, this.server, port, this.browsers.chromium);
    this.lesson.onPageError = (name, e) => this.fail('page error', `${name}: ${e.message}`);
    await openLog(this.server.port, room);
    this.journal = await Journal.of(this.server.dataDir, room);
    return web;
  }

  private async add(name: string, role: Client['role'], engine: Engine): Promise<void> {
    const client = await this.lesson.join(name, role, {
      browser: this.browsers[engine],
      script: PROBE,
    });
    this.members.push({ client, engine, view: newView(name, engine), busy: false });
  }

  // ===== the class =====

  private async drive(): Promise<void> {
    const { random } = this;
    const by = (name: string): Member | undefined =>
      this.members.find((m) => m.client.name === name);
    const pick = <T>(from: T[]): T | undefined => from[Math.floor(random() * from.length)];
    // One minute in every quarter of an hour, everything happens at once.
    const burst = (): boolean => Math.floor((Date.now() - this.startedAt) / 60_000) % 15 === 2;
    const every = async (seconds: number, act: () => Promise<void>): Promise<void> => {
      while (!this.stopped) {
        await sleep(seconds * (0.5 + random()) * (burst() ? 100 : 1000));
        if (!this.paused && !this.stopped) await this.track(act());
      }
    };
    const press = async (m: Member | undefined, name: RegExp): Promise<void> => {
      if (!m || m.busy) return;
      const button = m.client.page.getByRole('button', { name }).first();
      // A button waits for its last write; one that is not ready now is left alone.
      if (!(await button.isEnabled({ timeout: 2000 }).catch(() => false)) || m.busy) return;
      await button.click({ timeout: 2000 }).catch(() => this.missed++);
    };
    const mutable = this.steady.slice(2); // whoever leaves muted would stay so on other screens
    let writes = 0;
    await Promise.all([
      every(30, () => press(by('Tara'), pick([/^Next$/, /^Next$/, /^Previous$/]) ?? /^Next$/)),
      every(100 / this.students, () =>
        press(
          pick(this.members.filter((m) => m.client.role === 'student')),
          /^(Raise|Lower) hand$/,
        ),
      ),
      every(40, () => press(by('Tara'), new RegExp(`^(Mute|Unmute) ${pick(mutable)}$`))),
      every(90, () => press(by('Ada'), new RegExp(`^(Keep muted:|Release) ${pick(mutable)}$`))),
      every(4, async () => {
        const m = by(pick(['Tara', 'Ada']) ?? 'Tara');
        await m?.client.page.evaluate(
          ([key, value]) => {
            const { aether } = window as unknown as {
              aether: { write: (k: string, v: number) => Promise<void> };
            };
            aether.write(key, value).catch(() => undefined); // the probe notes how it ended
          },
          [`note/${Math.floor(random() * 50)}`, ++writes] as const,
        );
      }),
      every(15, async () => {
        const mouse = by('Tara')?.client.page.mouse;
        for (let i = 0; i < 20; i++) await mouse?.move(100 + 10 * i, 150 + 5 * i);
      }),
    ]);
  }

  private track(work: Promise<void>): Promise<void> {
    const task = work
      .catch((e: unknown) => this.fail('a step of the test failed', String(e)))
      .finally(() => this.tasks.delete(task));
    this.tasks.add(task);
    return task;
  }

  // ===== the faults =====

  /** Sleep, but not beyond the end of the run. */
  private async pause(ms: number): Promise<void> {
    for (const end = Date.now() + ms; !this.stopped && Date.now() < end; )
      await sleep(Math.min(250, Math.max(0, end - Date.now())));
  }

  private async cycle(faults: Fault[], ms: number): Promise<void> {
    const start = Date.now();
    for (const fault of faults) {
      await this.pause(start + fault.at * 1000 - Date.now());
      if (this.stopped) break;
      void this.track(this.inflict(fault));
    }
    await this.pause(start + ms - Date.now());
  }

  private async inflict({ kind, who, lasts, next }: Fault): Promise<void> {
    const everyone = kind === 'kill';
    const m = this.members.find((x) => x.client.name === who);
    if (!m && !everyone) throw new Error(`${who} is not in class`);
    this.measure.line('fault', { kind, who, lasts });
    const d = { who: everyone ? undefined : who, start: Date.now(), end: Infinity };
    this.measure.disturbances.push(d);
    if (next) this.measure.disturbances.push({ ...d, who: next, end: d.start + lasts * 1000 });
    const ms = lasts * 1000;
    if (everyone) {
      this.killing = true;
      await this.server.kill();
      await this.pause(ms);
      await this.server.up();
      this.killing = false;
    } else if (m) {
      const { net, page } = m.client;
      if (kind === 'cut') net.cut();
      else if (kind === 'slow') {
        net.shape({
          latencyMs: [100, 400],
          bytesPerSecond: 20_000,
          stallChance: 0.05,
          stallMs: 1500,
        });
        await this.pause(ms);
        net.shape(undefined);
      } else if (kind === 'refuse' || kind === 'blackhole' || kind === 'deaf') {
        net.set(kind);
        await this.pause(ms);
        net.set('pass');
      } else {
        await this.endPage(m, kind);
        if (kind === 'reload') {
          this.reloads.set(m.client, (this.reloads.get(m.client) ?? 0) + 1);
          m.view = newView(who, m.engine);
          await page.reload();
          m.busy = false;
        } else {
          await this.pause(ms);
          await this.add(next ?? who, 'student', m.engine);
        }
      }
    }
    d.end = Date.now();
    const views = this.members.map((x) => x.view);
    this.measure.healed(
      kind,
      views.filter((v) => everyone || v.name === who),
    );
  }

  /** Whoever goes with an unsaved write loses it, and is warned; so wait until all is saved. */
  private async endPage(m: Member, kind: Fault['kind']): Promise<void> {
    const { client } = m;
    const saved = (): Promise<void> =>
      expect(client.page.getByTestId('saving')).toHaveCount(0, { timeout: 100_000 });
    m.busy = true;
    await sleep(500); // a click may be on its way
    await saved();
    await this.collect([m]);
    if (kind === 'reload') return;
    this.members.splice(this.members.indexOf(m), 1);
    if (kind === 'swap') await client.page.getByRole('button', { name: 'Leave' }).click();
    if (kind === 'crash') client.net.set('refuse');
    await client.page.close();
    this.lesson.clients.splice(this.lesson.clients.indexOf(client), 1);
    await client.page.context().close();
    await client.net.stop();
  }

  // ===== the checks =====

  private collecting: Promise<void> = Promise.resolve();

  private async collectForever(): Promise<void> {
    while (!this.stopped) {
      await sleep(3000);
      await this.collect();
      if (!this.server.pid && !this.killing) {
        this.fail('the server stopped by itself', '');
        await this.server.up();
      }
    }
  }

  /** One at a time: the notes of two rounds must not overtake each other. */
  private collect(from?: Member[]): Promise<void> {
    this.collecting = this.collecting.then(() => this.collectNow(from));
    return this.collecting;
  }

  private async collectNow(from = this.members.filter((m) => !m.busy)): Promise<void> {
    const notes: [View, Notes][] = [];
    await Promise.all(
      from.map(async (m) => {
        const { client, view } = m;
        const taken = client.page
          .evaluate(() => (window as unknown as ProbedWindow).probe.take())
          .catch((e: Error) => e);
        const n = await Promise.race([taken, sleep(20_000)]);
        if (!n || n instanceof Error) {
          if (!m.busy)
            this.fail('a page does not answer', `${client.name}: ${n?.message ?? '20 s'}`);
          return;
        }
        notes.push([view, n]);
        const expected = 1 + (this.reloads.get(client) ?? 0);
        if (n.loads === expected) return;
        this.fail('unexpected reload', `${client.name}: loaded ${n.loads} times, not ${expected}`);
        this.reloads.set(client, n.loads - 1);
        m.view = newView(client.name, m.engine);
      }),
    );
    this.measure.add(
      notes,
      await this.journal.read(),
      this.members.map((m) => m.view),
    );
  }

  /** Everything heals, nobody writes, and the class must agree with the log in every detail. */
  private async quietPoint(): Promise<void> {
    const from = Date.now();
    await Promise.all(this.tasks);
    if (!this.server.pid) await this.server.up(); // a Ctrl-C reaches it too
    const present = this.members.map((m) => m.client.id).sort();
    let ghosts: string[] = [];
    try {
      // Announcements get lost, and are repeated every 24 to 36 s.
      for (const { client } of this.members) {
        const list = client.page.locator('[data-testid=people] > li');
        const shown = (): Promise<string[]> =>
          list.evaluateAll((all) => all.map((li) => li.getAttribute('data-id') ?? ''));
        await expect
          .poll(shown, { message: `${client.name} sees everyone`, timeout: 100_000 })
          .toEqual(expect.arrayContaining(present));
        ghosts.push(...(await shown()).filter((id) => !present.includes(id)));
      }
      ghosts = [...new Set(ghosts)];
      await this.lesson.verify({ reloads: this.reloads, timeout: 100_000 });
    } catch (e) {
      this.fail('quiet point', e instanceof Error ? e.message : String(e));
    }
    await this.collect();
    const unsettled = this.measure.unsettled(this.members.map((m) => m.view));
    if (unsettled > 0) this.fail('unsettled writes', String(unsettled));
    await this.takeMemory();
    const { confirmedWrites } = this.measure;
    this.measure.line('quiet', { ms: Date.now() - from, confirmedWrites, ghosts });
    const minutes = ((Date.now() - this.startedAt) / 60_000).toFixed(1);
    console.log(
      `${minutes} min: ${confirmedWrites} writes, ${this.members.length} pages, ` +
        `${this.failures.length} failed checks, ${JSON.stringify(this.memory.at(-1)?.mb)}`,
    );
  }

  private async takeMemory(): Promise<void> {
    const heap: Record<string, Usage> = {};
    for (const { client, engine } of this.members)
      if (engine === 'chromium' && this.steady.includes(client.name))
        heap[client.name] = await usage(client);
    const mb = await footprints({ ...this.pids, server: this.server.pid ?? 0 });
    mb.test = Math.round(process.memoryUsage.rss() / 1048576);
    mb.log = (await this.journal.size()) / 1048576;
    const hours = (Date.now() - this.startedAt) / 3_600_000;
    this.memory.push({ hours, mb, heap });
    this.measure.line('memory', { hours, mb, heap });
  }

  private closeWindow(): void {
    const ms = (ns: number): number => Math.round(ns / 1e6);
    this.measure.closeWindow({
      load: loadavg()[0],
      testLoopMs: { p50: ms(this.loop.percentile(50)), p99: ms(this.loop.percentile(99)) },
    });
    this.loop.reset();
  }

  /** Points after the warm-up; all but the first if the run was too short for one. */
  private warm = () => {
    const warm = this.memory.filter((m) => m.hours > WARM_UP_H);
    return warm.length >= 6 ? warm : this.memory.slice(1);
  };

  private checkHeap(): void {
    for (const name of this.steady) {
      const points = this.warm().filter((m) => m.heap[name]);
      const of = (key: keyof Usage, unit: number) =>
        trend(points.map((m) => [m.hours, (m.heap[name]?.[key] ?? 0) / unit]));
      const heap = of('JSHeapUsedSize', 1048576);
      if (heap && heap.perHour > HEAP_MB_PER_HOUR && heap.last - heap.first > HEAP_MB)
        this.fail('a page leaks', `${name}: ${heap.perHour.toFixed(1)} MB per hour`);
    }
  }

  private fail(check: string, detail: string): void {
    this.failures.push(`${new Date().toISOString()} ${check}: ${detail}`);
    this.measure.line('fail', { check, detail });
    console.error(`FAILED ${check}: ${detail}`);
    // The first two of a kind say enough.
    const seen = this.evidence.get(check) ?? 0;
    this.evidence.set(check, seen + 1);
    if (seen < 2)
      this.saving.push(this.saveEvidence(`${check.replace(/\W+/g, '-')}-${seen + 1}`, detail));
  }

  private async saveEvidence(name: string, detail: string): Promise<void> {
    const dir = join(this.out, 'failures', name);
    await mkdir(dir, { recursive: true });
    const { recent, disturbances } = this.measure;
    const { seed, minutes, students, schedule } = this;
    const replacer = (_: string, v: unknown): unknown =>
      typeof v === 'bigint' ? String(v) : v instanceof Map ? [...v] : v;
    const save = (file: string, data: unknown): Promise<void> =>
      writeFile(join(dir, file), JSON.stringify(data, replacer, 1));
    await save('run.json', { detail, seed, minutes, students, disturbances, schedule });
    await save('recent.json', recent);
    if (this.journal) await copyFile(this.journal.path, join(dir, 'room.log'));
    const pages = this.members.map(async ({ client, view }) => {
      const html = client.page.evaluate(() => document.body.innerHTML);
      const page = await Promise.race([html.catch(String), sleep(5000)]);
      return { name: client.name, view, page };
    });
    await save('pages.json', await Promise.all(pages));
  }

  private async summary(): Promise<void> {
    const { measure, memory, failures } = this;
    const n = (x: number | undefined, digits = 0): string => x?.toFixed(digits) ?? '–';
    const row = (cells: (string | number | undefined)[]): string => `| ${cells.join(' | ')} |`;
    const head = (cells: string[]): string[] => [row(cells), row(cells.map(() => '---'))];
    const spreads = (from: Map<string, number[]>): string[] =>
      [...from].sort().map(([k, v]) => {
        const s = spread(v);
        return row([k, s.n, s.p50, s.p95, s.p99, s.max]);
      });
    const faults = this.schedule.flat().length;
    const warm = this.warm();
    const names = Object.keys(memory.at(-1)?.mb ?? {});
    const pages = Object.keys(memory.at(-1)?.heap ?? {});
    const grown = (label: string, points: [number, number][], digits = 0): string => {
      const t = trend(points);
      return row([label, n(t?.first, digits), n(t?.last, digits), n(t?.perHour, digits)]);
    };
    const lines = [
      `# Soak: ${failures.length === 0 ? 'passed' : `${failures.length} FAILED CHECKS`}`,
      '',
      `Seed ${this.seed}, ${n((Date.now() - this.startedAt) / 60_000)} min, ${this.members.length} pages, ` +
        `${measure.confirmedWrites} confirmed writes, ${faults} faults planned, ${this.missed} clicks missed, ` +
        `${cpus().length} cores.`,
      '',
      ...failures.slice(0, 50).map((f) => `- ${f.split('\n')[0]}`),
      '',
      '## Delay in ms, from the click to the confirmation and to every screen',
      '',
      'With a fault: on either side, or in the minute after it. Counted from the end of the outage.',
      '',
      ...head(['', 'n', 'p50', 'p95', 'p99', 'max']),
      ...spreads(measure.overall),
      '',
      '## From the end of a fault to the next news on the screen, in ms',
      '',
      ...head(['', 'n', 'p50', 'p95', 'p99', 'max']),
      ...spreads(measure.recoveries),
      '',
      '## Per window',
      '',
      ...head(['ended', 'delay', 'n', 'p50', 'p95', 'p99', 'max', 'slowest page', 'load']),
      ...measure.windows.flatMap((w) => {
        const { ended, delays, slowestPage, load } = w as {
          ended: string;
          delays: Record<string, ReturnType<typeof spread>>;
          slowestPage?: { page: string; p50: number };
          load: number;
        };
        return Object.entries(delays).map(([k, s]) =>
          row([
            ended.slice(11, 16),
            k,
            s.n,
            s.p50,
            s.p95,
            s.p99,
            s.max,
            slowestPage && `${slowestPage.page} ${slowestPage.p50}`,
            n(load, 1),
          ]),
        );
      }),
      '',
      '## Memory in MB, after the warm-up',
      '',
      ...head(['', 'first third', 'last third', 'per hour']),
      ...names.map((k) =>
        grown(
          k,
          warm.map((m) => [m.hours, m.mb[k] ?? 0]),
          k === 'log' ? 2 : 0,
        ),
      ),
      ...pages.flatMap((p) => [
        grown(
          `${p} heap`,
          warm.map((m) => [m.hours, (m.heap[p]?.JSHeapUsedSize ?? 0) / 1048576]),
          2,
        ),
        grown(
          `${p} DOM nodes`,
          warm.map((m) => [m.hours, m.heap[p]?.Nodes ?? 0]),
        ),
        grown(
          `${p} listeners`,
          warm.map((m) => [m.hours, m.heap[p]?.JSEventListeners ?? 0]),
        ),
      ]),
      '',
    ];
    await writeFile(join(this.out, 'summary.md'), lines.join('\n'));
    console.log(`${lines[0]}\n${join(this.out, 'summary.md')}`);
  }
}
