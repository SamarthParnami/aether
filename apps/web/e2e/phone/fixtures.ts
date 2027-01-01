import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { fileURLToPath } from 'node:url';

import {
  EphemeralBodySchema,
  type Event,
  type EventBody,
  EventBodySchema,
  Role,
} from '@aether-rt/protocol';
import { create, type MessageInitShape } from '@bufbuild/protobuf';

import { FaultProxy, type Handshake, sleep } from '../faultProxy.js';
import { expect, type Lesson, type Person, test as base, upTo } from '../node/fixtures.js';
import { readLog } from '../roomLog.js';

export const OS = process.env.AETHER_PHONE === 'ios' ? 'ios' : 'android';
/** What the phone calls this machine. An emulator has a network of its own; the simulator shares ours. */
const MACHINE = OS === 'android' ? '10.0.2.2' : '127.0.0.1';
const APP_ID = OS === 'android' ? 'com.helloworld' : 'org.reactjs.native.example.HelloWorld';
const FLOWS = fileURLToPath(new URL('../../../../examples/phone/flows/', import.meta.url));
const RESULTS = fileURLToPath(new URL('../../../../examples/phone/results/', import.meta.url));

type Kind = NonNullable<MessageInitShape<typeof EventBodySchema>['kind']>;
export const event = (kind: Kind): EventBody => create(EventBodySchema, { kind });
export const slideSet = (slideIndex: number): EventBody =>
  event({ case: 'slideSet', value: { deckId: 'demo', slideIndex } });

/** Maestro puts a driver of its own on the phone. On iOS that takes a minute or two: do it once there. */
let driverIsThere = false;

/** The test's side of each step of a flow. What it returns is in the flow's `output`. */
export type Steps = Record<string, () => Promise<Record<string, unknown> | void>>;

/** Sam's phone, on an internet connection of its own, and Ola, who is in the class without one. */
export class Phone {
  /** What Ola has heard of Sam: whether they are here. */
  here = false;
  /** How often Sam said goodbye: only the SDK does that, when it hangs up itself. */
  goodbyes = 0;
  /** The machine, or the server on it, was seen to stand still since the flow began. */
  machineWasBusy = false;
  /** How many connections it had asked for by the time it was in. */
  entered = 1;
  private maestro: ChildProcess | undefined;
  private stopped = false;

  private constructor(
    readonly net: FaultProxy,
    readonly ola: Person,
    private readonly lesson: Lesson,
  ) {
    ola.room.subscribeEphemeral((_, { kind }) => {
      if (kind.case !== 'presence' || kind.value.participantId !== 'sam') return;
      this.here = !kind.value.leaving;
      if (kind.value.leaving) this.goodbyes++;
      if (this.here) this.announceOla();
    });
  }

  static async start(lesson: Lesson): Promise<Phone> {
    lesson.expectWritesOf('sam');
    const net = await FaultProxy.start(lesson.server.port);
    return new Phone(net, await lesson.join('ola'), lesson);
  }

  private announceOla(): void {
    const value = {
      participantId: 'ola',
      displayName: 'Ola',
      role: Role.ADMIN,
      intervalSeconds: this.ola.room.presenceIntervalSeconds(),
    };
    this.ola.room.broadcast(create(EphemeralBodySchema, { kind: { case: 'presence', value } }));
  }

  /** The connection it has now, or had last. */
  connection(): Handshake {
    const last = this.net.handshakes.at(-1);
    if (!last) throw new Error('the phone has not connected');
    return last;
  }

  /** How many of the phone's own writes the log holds by now, whether the phone has heard of them or not. */
  async logged(): Promise<number> {
    return (await readLog(this.lesson.server.port, this.lesson.room)).filter(isMine).length;
  }

  /**
   * Once the phone writes: lose the server's answers for a moment, then cut the connection. The phone
   * sends a write every 100 ms, one at a time, so each time the log holds one that it has not heard of.
   */
  async cutWhileWriting(times: number, burst: number): Promise<void> {
    let logged = 0;
    for (let i = 0; i < times; i++) {
      // Until it writes, and after a cut until it writes again. The first time, the button is still to come.
      await expect
        .poll(() => this.logged(), { intervals: [50], timeout: 120_000 })
        .toBeGreaterThan(logged);
      const dials = this.net.handshakes.length;
      this.net.set('deaf');
      await sleep(400);
      logged = await this.logged();
      note(`cut with ${logged} of ${burst} writes in the log, the last one unheard`);
      expect(logged, 'it was still writing').toBeLessThan(burst);
      this.net.cut();
      this.net.set('pass');
      await expect
        .poll(() => this.net.handshakes.length, { intervals: [20] })
        .toBeGreaterThan(dials);
    }
  }

  /** Run a flow on the phone. It calls `steps` as it gets to them, and has to call each one. */
  async run(flow: string, steps: Steps, ttl = 3600): Promise<void> {
    const { retry } = test.info();
    const results = `${RESULTS}${flow}${retry > 0 ? '-again' : ''}`;
    const ended = `${RESULTS}${flow}.ended-by-ios`;
    if (retry > 0 && !existsSync(ended)) throw new Error('only run again if iOS ended the app');
    rmSync(ended, { force: true });
    rmSync(results, { recursive: true, force: true });
    this.machineWasBusy = false;
    const unwatch = watchMachine(this.lesson.server.port, () => (this.machineWasBusy = true));
    try {
      await this.play(flow, results, steps, ttl);
    } catch (e) {
      if (iosEndedTheApp(results)) {
        note('iOS ended the app, as it was given no time to end a background task of UIKit’s own');
        writeFileSync(ended, '');
      }
      throw e;
    } finally {
      unwatch();
    }
  }

  private async play(flow: string, results: string, steps: Steps, ttl: number): Promise<void> {
    let broken: unknown;
    const todo = new Map(Object.entries(steps));
    const called = new Set<string>();
    let begun = false;
    const control = createServer((req, res) => {
      const name = (req.url ?? '').slice(1);
      if (name === 'begun') {
        begun = true;
        res.end('{}');
        return;
      }
      const step = todo.get(name);
      called.add(name);
      void (
        typeof step === 'function' ? step() : Promise.reject(new Error(`no step ${name}`))
      ).then(
        (values) => res.end(JSON.stringify(values ?? {})),
        (e: Error) => {
          broken ??= e;
          res.writeHead(500).end(e.message);
        },
      );
    });
    control.listen(0, '127.0.0.1');
    await once(control, 'listening');
    const query = new URLSearchParams({ room: this.lesson.room, name: 'Sam', role: 'admin' });
    query.set('ttl', String(ttl));
    const values = {
      APP_ID,
      LINK: `${MACHINE}:${this.net.port}/?${query}`,
      CONTROL: `http://127.0.0.1:${(control.address() as AddressInfo).port}`,
    };
    const env = Object.entries(values).flatMap(([k, v]) => ['-e', `${k}=${v}`]);
    const args = ['test', '--debug-output', results, '--flatten-debug-output', ...env];
    const start = async (): Promise<number> => {
      const again = driverIsThere && OS === 'ios' ? ['--no-reinstall-driver'] : [];
      const maestro = (this.maestro = spawn(
        process.env.MAESTRO ?? 'maestro',
        [...args, ...again, `${FLOWS}${flow}.yaml`],
        {
          stdio: ['ignore', 'inherit', 'inherit'],
          env: {
            ...process.env,
            MAESTRO_CLI_NO_ANALYTICS: '1',
            MAESTRO_CLI_ANALYSIS_NOTIFICATION_DISABLED: 'true',
            MAESTRO_DRIVER_STARTUP_TIMEOUT: '900000',
          },
        },
      ));
      const [exit] = (await once(maestro, 'exit')) as [number];
      driverIsThere = exit === 0;
      return exit;
    };
    let code = await start();
    // On a busy machine Maestro's own driver can crash before the flow begins. Then nothing was tested yet.
    for (let n = 0; n < 2 && code !== 0 && !begun && !this.stopped; n++) {
      note('Maestro broke off before the phone did anything: once more');
      code = await start();
    }
    control.closeAllConnections();
    control.close();
    if (broken) throw broken as Error;
    expect(code, `the flow ${flow} got to its end`).toBe(0);
    expect([...called].sort(), 'and called every step').toEqual([...todo.keys()].sort());
    for (const { headers, path } of this.net.handshakes) {
      expect(headers.authorization, 'each token came in the header').toBe('Bearer <token>');
      expect(path, 'and not in the address').toBe('/v1/ws');
      if (headers.origin !== undefined)
        expect(headers.origin, 'the origin is the server’s own').toBe(`http://${headers.host}`);
    }
  }

  /**
   * The phone's own numbered writes in the log are 1 to `count`, each once and in order, all from one
   * client. Ola's are looked at too, and everything that `Lesson.verify` promises.
   */
  async verify(count: number): Promise<Event[]> {
    const log = await this.lesson.verify();
    const mine = log.filter(isMine);
    const keys = mine.map(({ body }) => (body?.kind.case === 'kvSet' ? body.kind.value.key : ''));
    expect(keys, 'each of the phone’s writes is in the log exactly once').toEqual(
      upTo(count).map((n) => `sam/${n}`),
    );
    const sam = new Set(mine.map((e) => e.originClientId));
    expect(sam.size, 'it was one client all along').toBe(count > 0 ? 1 : 0);
    const numbers = log.filter((e) => sam.has(e.originClientId)).map((e) => e.originClientSeq);
    expect(numbers).toEqual([...new Set(numbers)].sort((a, b) => Number(a - b)));
    return log;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.maestro?.kill(); // still there if the test ran out of time
    await this.net.stop();
  }
}

const isMine = ({ body }: Event): boolean =>
  body?.kind.case === 'kvSet' && body.kind.value.key.startsWith('sam/');

/** The background tasks that UIKit begins in any app. */
const UIKITS =
  /^(com\.apple\.|_UI|Launch Background Task for Coalescing$|Persistent SceneSession Map Update$)/;

/**
 * Whether iOS ended the app because a background task had not ended in time (0x2182BAD2). On a busy machine the
 * app gets no time at all in the background, and then it is a task of UIKit's own. If the app had any other task,
 * it may be that one, and a finding. So is any other end of the app, a crash above all.
 */
function iosEndedTheApp(results: string): boolean {
  if (OS !== 'ios' || !existsSync(results)) return false;
  return readdirSync(results, { recursive: true, encoding: 'utf8' })
    .filter((file) => file.endsWith('device-simulator.log'))
    .some((file) => {
      const lines = readFileSync(`${results}/${file}`, 'latin1').split('\n');
      const marks = ['Terminating with context', 'code:0x2182BAD2', `app<${APP_ID}`];
      const ended = lines.some((line) => marks.every((mark) => line.includes(mark)));
      const begun = / HelloWorld\[\d+\].* Created background task .*taskName = (.*), creationTime/;
      const tasks = lines.flatMap((line) => begun.exec(line)?.[1] ?? []);
      return ended && tasks.every((name) => UIKITS.test(name));
    });
}

/** Says in the log when this process, or the server, stands still for seconds: then so does the phone. */
function watchMachine(port: number, onBusy: () => void): () => void {
  let watching = true;
  void (async () => {
    while (watching) {
      const start = Date.now();
      await sleep(1000);
      const late = Date.now() - start - 1000;
      const asked = Date.now();
      const signal = AbortSignal.timeout(10_000);
      await fetch(`http://127.0.0.1:${port}/healthz`, { signal }).catch(() => undefined);
      const answer = Date.now() - asked;
      if (late <= 1500 && answer <= 1500) continue;
      onBusy();
      console.log(
        `[${OS}] ${new Date().toISOString()} a busy machine: the test stood still for ${late} ms, and the server answered after ${answer} ms`,
      );
    }
  })();
  return () => (watching = false);
}

/** For the log of the run: what a phone did that the README tells of. */
export function note(what: string): void {
  console.log(`[${OS}] ${what}`);
  test.info().annotations.push({ type: OS, description: what });
}

export const test = base.extend<{ phone: Phone }>({
  phone: async ({ lesson }, use) => {
    const phone = await Phone.start(lesson);
    await use(phone);
    await phone.stop();
  },
});
export { expect };
