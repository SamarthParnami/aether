import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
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
  private maestro: ChildProcess | undefined;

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

  /** From now on, for each new connection: how many of the phone's writes the log held then. */
  watchDials(): () => number[] {
    const seen: number[] = [];
    let known = this.net.handshakes.length;
    let over = false;
    void (async () => {
      for (; !over; await sleep(50))
        if (this.net.handshakes.length > known) {
          known = this.net.handshakes.length;
          seen.push(await this.logged());
        }
    })();
    return () => {
      over = true;
      return seen;
    };
  }

  /** Run a flow on the phone. It calls `steps` as it gets to them, and has to call each one. */
  async run(flow: string, steps: Steps, ttl = 3600): Promise<void> {
    let broken: unknown;
    const todo = new Map(Object.entries(steps));
    const called = new Set<string>();
    const control = createServer((req, res) => {
      const name = (req.url ?? '').slice(1);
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
    const results = fileURLToPath(
      new URL(`../../../../examples/phone/results/${flow}`, import.meta.url),
    );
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
    for (let n = 0; n < 2 && code !== 0 && called.size + this.net.accepted === 0; n++) {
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
    this.maestro?.kill(); // still there if the test ran out of time
    await this.net.stop();
  }
}

const isMine = ({ body }: Event): boolean =>
  body?.kind.case === 'kvSet' && body.kind.value.key.startsWith('sam/');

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
