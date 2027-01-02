import {
  type Client,
  CLOSE_TOKEN_ENDED,
  type CloseInfo,
  type ConnectionStatus,
  type DialContext,
  Room,
  type RoomOptions,
  type Transport,
  webSocketTransport,
} from '@aether-rt/client';
import { type Event, EventBodySchema } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';
import { expect, test as base } from '@playwright/test';

import { AetherServer } from '../aetherServer.js';
import { FaultProxy, sleep } from '../faultProxy.js';
import { askRoom, foldEntries, foldLog, mint, openLog, readLog } from '../roomLog.js';

export interface JoinOptions extends Partial<RoomOptions> {
  /** How long each token lives, in seconds. */
  ttl?: number;
  /** Sign in with a client, given the port of this person's own connection, not with `dial` below. */
  client?: (port: number) => Client;
}

/** One person's app: the SDK in Node, with no page around it, on an internet connection of its own. */
export class Person {
  readonly room: Room;
  /** How each connection ended that was up; undefined is one that the SDK gave up on. */
  readonly drops: (CloseInfo | undefined)[] = [];
  /** The keys of all writes, in the order in which the test made them. */
  readonly asked: string[] = [];
  /** Those that were confirmed, in the order in which that happened. */
  readonly confirmed: string[] = [];
  readonly failed: string[] = [];
  dials = 0;
  tokens = 0;
  private token: string | undefined;

  constructor(
    readonly name: string,
    readonly net: FaultProxy,
    private readonly lesson: Lesson<{ port: number }>,
    { ttl, client, ...options }: JoinOptions,
  ) {
    this.room = new Room({
      ...options,
      roomId: lesson.room,
      ...(client
        ? { client: client(net.port) }
        : { dial: (context: DialContext | undefined) => this.dial(context, ttl) }),
    });
    let before: ConnectionStatus = 'idle';
    this.room.subscribeConnection(() => {
      const now = this.room.status();
      if (now === 'reconnecting' && before !== now) this.drops.push(this.room.lastClose());
      before = now;
    });
  }

  /**
   * Keeps its token until the server says that it ended, and goes by nothing else: not the time, not a
   * failed dial. The token travels in a header, as only an app outside the browser can do.
   */
  private dial(context: DialContext | undefined, ttl: number | undefined): Transport {
    this.dials++;
    if (context?.lastClose?.code === CLOSE_TOKEN_ENDED) this.token = undefined;
    return webSocketTransport(`ws://127.0.0.1:${this.net.port}/v1/ws`, {
      headers: async () => {
        if (this.token === undefined) {
          this.token = await mint(this.lesson.server.port, this.lesson.room, this.name, ttl);
          this.tokens++;
        }
        return { Authorization: `Bearer ${this.token}` };
      },
    });
  }

  /** Durable writes from..to, one every `everyMs`, not waiting for each other. */
  async write(from: number, to: number, everyMs = 0): Promise<void> {
    for (let n = from; n <= to; n++) {
      const key = `${this.name}/${n}`;
      const value = new TextEncoder().encode(String(n));
      this.asked.push(key);
      this.room
        .commit(create(EventBodySchema, { kind: { case: 'kvSet', value: { key, value } } }))
        .then(
          () => this.confirmed.push(key),
          (e: Error) => this.failed.push(`${key}: ${e.message}`),
        );
      if (everyMs > 0) await sleep(everyMs);
    }
  }
}

/** `S` is the server it is on. */
export class Lesson<S extends { port: number } = AetherServer> {
  private readonly people: Person[] = [];
  private readonly others = new Set<string>();

  constructor(
    readonly room: string,
    readonly server: S,
  ) {}

  async join(name: string, options: JoinOptions = {}): Promise<Person> {
    const person = new Person(name, await FaultProxy.start(this.server.port), this, options);
    this.people.push(person);
    await person.room.connect();
    return person;
  }

  /** Someone who is not a Person, such as a phone, writes too: `verify` leaves these keys to the test. */
  expectWritesOf(name: string): void {
    this.others.add(name);
  }

  /**
   * The promise Aether makes. Every write that the test made was confirmed and is in the log exactly
   * once, in its writer's order, and nothing else is; the log has no gap; and everyone's state is what
   * the log says.
   */
  async verify(timeout = 30_000): Promise<Event[]> {
    for (const { name, room, asked, confirmed, failed } of this.people) {
      await expect
        .poll(() => room.pendingCommits(), { message: `${name}'s writes are settled`, timeout })
        .toBe(0);
      expect(failed, `${name}'s writes did not fail`).toEqual([]);
      expect(confirmed, `${name}'s writes were all confirmed, in order`).toEqual(asked);
    }
    const log = await readLog(this.server.port, this.room);
    log.forEach((e, i) => expect(e.roomSeq, 'the log has no gap').toBe(BigInt(i + 2)));
    const keys = log.flatMap(({ originClientId, body }) =>
      body?.kind.case === 'kvSet' && !this.others.has(body.kind.value.key.split('/')[0] ?? '')
        ? [{ originClientId, key: body.kind.value.key }]
        : [],
    );
    const asked = this.people.flatMap((p) => p.asked);
    expect(keys, 'the log has these writes and no others').toHaveLength(asked.length);
    for (const { name, room, asked } of this.people) {
      const written = keys.filter((k) => k.originClientId === room.clientId()).map((k) => k.key);
      expect(written, `${name}'s writes are in the log, each once and in order`).toEqual(asked);
    }
    const entries = foldEntries(log);
    expect(await askRoom(this.server.port, this.room), 'what a newcomer gets').toEqual({
      seq: BigInt(log.length + 1),
      entries,
      classroom: foldLog(log),
    });
    for (const { name, room } of this.people) {
      await expect
        .poll(() => room.currentSeq(), { message: `${name} is at the end of the log`, timeout })
        .toBe(BigInt(log.length + 1));
      const shown = [...room.getState()].map(([k, v]) => [k, new TextDecoder().decode(v)] as const);
      expect(Object.fromEntries(shown), `${name}'s state`).toEqual(entries);
    }
    return log;
  }

  async stop(): Promise<void> {
    for (const { room } of this.people) room.close();
    await Promise.all(this.people.map(({ net }) => net.stop()));
  }
}

export const upTo = (n: number): number[] => Array.from({ length: n }, (_, i) => i + 1);

/** Like the browser tests' own `test`, but nothing in it starts a browser or serves a page. */
export const test = base.extend<{ lesson: Lesson }, { server: AetherServer }>({
  server: [
    async ({}, use) => {
      const server = await AetherServer.start();
      await use(server);
      await server.remove();
    },
    { scope: 'worker' },
  ],
  lesson: async ({ server }, use, info) => {
    const lesson = new Lesson(`n-${info.testId.slice(-20)}-${info.repeatEachIndex}`, server);
    await openLog(server.port, lesson.room);
    await use(lesson);
    await lesson.stop();
  },
});
export { expect };
