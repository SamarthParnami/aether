import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { fileURLToPath } from 'node:url';

import { type Event, type EventBody, EventBodySchema, Role } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';

import { FaultProxy, type Handshake } from '../faultProxy.js';
import { expect, type Lesson, type Person, test as base, upTo } from '../node/fixtures.js';

export const OS = process.env.AETHER_PHONE === 'ios' ? 'ios' : 'android';
/** What the phone calls this machine. An emulator has a network of its own; the simulator shares ours. */
const MACHINE = OS === 'android' ? '10.0.2.2' : '127.0.0.1';
const APP_ID = OS === 'android' ? 'com.helloworld' : 'org.reactjs.native.example.HelloWorld';
const FLOWS = fileURLToPath(new URL('../../../../examples/phone/flows/', import.meta.url));

export const say = (
  kind: NonNullable<Parameters<typeof create<typeof EventBodySchema>>[1]>['kind'],
) => create(EventBodySchema, kind ? { kind } : {}) satisfies EventBody;
export const slideSet = (slideIndex: number): EventBody =>
  say({ case: 'slideSet', value: { deckId: 'demo', slideIndex } });

/** Maestro puts a driver of its own on the phone. On iOS that takes a minute or two: do it once there. */
let driverIsThere = false;

/** The test's side of each step of a flow. What it returns is in the flow's `output`. */
export type Steps = Record<string, () => Promise<Record<string, unknown> | void>>;

/** Sam's phone, on an internet connection of its own, and Ola, who is in the class without one. */
export class Phone {
  /** What Ola has heard of Sam: whether they are here. */
  here = false;

  private constructor(
    readonly net: FaultProxy,
    readonly ola: Person,
    private readonly lesson: Lesson,
  ) {
    ola.room.subscribeEphemeral((_, { kind }) => {
      if (kind.case !== 'presence' || kind.value.participantId !== 'sam') return;
      this.here = !kind.value.leaving;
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
    this.ola.room.broadcast({
      $typeName: 'aether.v1.EphemeralBody',
      kind: {
        case: 'presence',
        value: { $typeName: 'aether.v1.Presence', leaving: false, ...value },
      },
    });
  }

  /** The connection it has now, or had last. */
  connection(): Handshake {
    const last = this.net.handshakes.at(-1);
    if (!last) throw new Error('the phone has not connected');
    return last;
  }

  /** Run a flow on the phone; it calls `steps` as it gets to them. */
  async run(flow: string, steps: Steps, ttl = 3600): Promise<void> {
    let broken: unknown;
    const control = createServer((req, res) => {
      const step = steps[req.url?.slice(1) ?? ''];
      void (step ? step() : Promise.reject(new Error(`no step ${req.url}`))).then(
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
    if (driverIsThere && OS === 'ios') args.push('--no-reinstall-driver');
    const maestro = spawn(process.env.MAESTRO ?? 'maestro', [...args, `${FLOWS}${flow}.yaml`], {
      stdio: ['ignore', 'inherit', 'inherit'],
      env: {
        ...process.env,
        MAESTRO_CLI_NO_ANALYTICS: '1',
        MAESTRO_CLI_ANALYSIS_NOTIFICATION_DISABLED: 'true',
        MAESTRO_DRIVER_STARTUP_TIMEOUT: '600000',
      },
    });
    const [code] = (await once(maestro, 'exit')) as [number];
    control.closeAllConnections();
    control.close();
    driverIsThere = code === 0;
    if (broken) throw broken as Error;
    expect(code, `the flow ${flow} got to its end`).toBe(0);
  }

  /**
   * The first `count` of the phone's own writes are in the log, each once and in order, all from one
   * client. Ola's are looked at too, and everything that `Lesson.verify` promises.
   */
  async verify(count: number): Promise<Event[]> {
    const log = await this.lesson.verify();
    const mine = log.filter(
      ({ body }) => body?.kind.case === 'kvSet' && body.kind.value.key.startsWith('sam/'),
    );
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
    await this.net.stop();
  }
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
