import { readFileSync } from 'node:fs';

import { CLOSE_TOKEN_ENDED, createClient, Room } from '@aether-rt/client';
import { Aether, AetherError, type TokenRequest } from '@aether-rt/server';
import { expect, test as base } from '@playwright/test';

import { FaultProxy, sleep } from '../faultProxy.js';
import { AetherNode, type Limits } from './aetherNode.js';
import { Backend } from './backend.js';
import { Lesson, type Person } from './fixtures.js';

// Sign-in with secrets, end to end: the real aether-node, a small backend with @aether-rt/server, and the
// SDK in the apps of its users.

const SCHOOL: Limits = {
  backend: 'lesson-service',
  roles: ['student', 'tutor'],
  rooms: ['*'],
  maxTtlSeconds: 3600,
};

const test = base.extend<{ node: AetherNode; lesson: Lesson<AetherNode> }>({
  node: async ({}, use) => {
    const node = await AetherNode.start();
    await use(node);
    await node.remove();
  },
  lesson: async ({ node }, use) => {
    const lesson = new Lesson('maths-7b', node);
    await use(lesson);
    await lesson.stop();
  },
});

/** Resolves once the node takes this secret, or once it does not. */
async function untilSecret(node: AetherNode, secret: string, works: boolean): Promise<void> {
  const aether = new Aether({ url: `http://127.0.0.1:${node.tokenPort}`, secret });
  const answer = (): Promise<string> =>
    aether.tokens.create({ participantId: 'probe', role: 'student', rooms: ['probe'] }).then(
      () => 'OK',
      (err: AetherError) => err.code,
    );
  await expect.poll(answer).toBe(works ? 'OK' : 'SECRET_REFUSED');
}

/** All writes were confirmed, each is in the room exactly once, and everybody sees the same. */
async function verify(
  people: Person[],
  lesson: Lesson<AetherNode>,
  backend: Backend,
): Promise<void> {
  for (const { name, room, asked, confirmed, failed } of people) {
    await expect.poll(() => room.pendingCommits(), { message: `${name} is done` }).toBe(0);
    expect(failed).toEqual([]);
    expect(confirmed).toEqual(asked);
  }
  // Somebody who comes last gets all of it from the server.
  const last = await lesson.join('last', { client: backend.app('last') });
  const keys = people.flatMap((p) => p.asked).sort();
  for (const { name, room } of [last, ...people]) {
    // Every write is one event, so none was stored twice.
    await expect
      .poll(() => room.currentSeq(), { message: `${name} has everything` })
      .toBe(BigInt(keys.length));
    expect([...room.getState().keys()].sort(), `what ${name} sees`).toEqual(keys);
  }
}

const kid = (token: string): string =>
  (JSON.parse(Buffer.from(token.split('.')[0] ?? '', 'base64url').toString()) as { kid: string })
    .kid;

test('the secret and the signing key change in mid-class, and nobody is dropped', async ({
  node,
  lesson,
}) => {
  const first = await node.newSecret(SCHOOL);
  const second = await node.newSecret(SCHOOL);
  const firstKey = await node.newKey(new Date(Date.now() - 3600_000));
  await node.setKeys(firstKey);
  await node.setSecrets(first.entry);
  await untilSecret(node, first.secret, true);
  const backend = await Backend.start(node.tokenPort, first.secret);
  const join = (name: string): Promise<Person> => lesson.join(name, { client: backend.app(name) });
  const signer = async (): Promise<string> => {
    const answer = await backend.signIn({ user: 'probe', role: 'student', roomId: 'probe' });
    return kid((answer as { token: string }).token);
  };

  const tara = await join('tara');
  const sam = await join('sam');
  const writing = Promise.all([tara.write(1, 200, 50), sam.write(1, 200, 50)]);
  // Sam's wifi fails now and then. He comes back on the token that he has.
  const samComesBack = async (): Promise<void> => {
    const drops = sam.drops.length;
    sam.net.cut();
    await expect.poll(() => sam.drops.length).toBe(drops + 1);
    await expect.poll(() => sam.room.status()).toBe('live');
  };

  // The secret: a second one beside it, then the backend changes over, then the first one goes.
  await node.setSecrets(first.entry, second.entry);
  await untilSecret(node, second.secret, true);
  await untilSecret(node, first.secret, true);
  backend.use(second.secret);
  const nina = await join('nina');
  await node.setSecrets(second.entry);
  await untilSecret(node, first.secret, false);
  await samComesBack();

  // The key: every server learns the next one first, and changes over by itself.
  const secondKey = await node.newKey(new Date(Date.now() + 2000));
  await node.setKeys(firstKey, secondKey);
  expect(await signer()).toBe(firstKey.kid);
  await expect.poll(signer).toBe(secondKey.kid);
  const omar = await join('omar');
  await samComesBack();

  await writing;
  await Promise.all([nina.write(1, 5), omar.write(1, 5)]);
  await verify([tara, sam, nina, omar], lesson, backend);
  for (const person of [tara, nina, omar]) expect(person.drops, person.name).toEqual([]);
  expect(sam.drops).toHaveLength(2);
  for (const name of ['tara', 'sam', 'nina', 'omar']) expect(backend.asked.get(name)).toBe(1);
  expect(backend.failures).toEqual([]);
  await backend.stop();
});

test('a secret leaks: its people are closed one by one, and come back on the next', async ({
  node,
  lesson,
}) => {
  test.setTimeout(180_000); // the server takes a minute to close them
  const leaked = await node.newSecret(SCHOOL);
  const next = await node.newSecret(SCHOOL);
  const other = await node.newSecret({ ...SCHOOL, backend: 'homework' });
  await node.setSecrets(leaked.entry, next.entry, other.entry);
  await untilSecret(node, leaked.secret, true);
  const school = await Backend.start(node.tokenPort, leaked.secret);
  const quick = await Backend.start(node.tokenPort, leaked.secret, '10s');
  const homework = await Backend.start(node.tokenPort, other.secret);

  const names = ['tara', 'sam', 'nina', 'omar', 'lena', 'paul'];
  const people = await Promise.all(
    names.map((name) => lesson.join(name, { client: school.app(name) })),
  );
  const ola = await lesson.join('ola', { client: homework.app('ola') });
  // Somebody took a token along. It works, until the leak is known.
  const stolen = await school.signIn({ user: 'mallory', role: 'tutor', roomId: lesson.room });
  const mallory = (): Room =>
    new Room({
      roomId: lesson.room,
      client: createClient({ url: `ws://127.0.0.1:${node.port}/v1/ws`, getToken: () => stolen }),
    });
  const before = mallory();
  await before.connect();
  before.close();

  // Rhea signed in with the leaked secret too, but her backend had the next one in time: she got a new
  // token from it without a reconnect, so the leak is not about her any more.
  const rhea = await lesson.join('rhea', { client: quick.app('rhea') });
  quick.use(next.secret);
  await expect.poll(() => quick.asked.get('rhea'), { timeout: 30_000 }).toBe(2);

  school.use(next.secret);
  const closedAt = new Map<string, number>(); // the first time: a write while it is down tells us again
  for (const { name, room } of people)
    room.subscribeConnection(() => {
      if (room.status() === 'reconnecting' && !closedAt.has(name)) closedAt.set(name, Date.now());
    });
  await node.setSecrets({ ...leaked.entry, leaked: true }, next.entry, other.entry);
  await untilSecret(node, leaked.secret, false);
  const writing = Promise.all([...people, ola, rhea].map((p) => p.write(1, 130, 500)));
  const after = mallory();
  after.connect().catch(() => undefined);

  await expect.poll(() => closedAt.size, { timeout: 75_000 }).toBe(people.length);
  await writing;
  expect(after.clientId(), 'the stolen token never got in again').toBeUndefined();
  after.close();
  await verify([...people, ola, rhea], lesson, school);
  for (const { name, drops } of people) {
    expect(drops, name).toEqual([{ code: CLOSE_TOKEN_ENDED, reason: 'token revoked' }]);
    expect(school.asked.get(name), `${name} asked for one new token`).toBe(2);
  }
  const times = [...closedAt.values()];
  expect(Math.max(...times) - Math.min(...times), 'not all at once').toBeGreaterThan(5_000);
  expect(ola.drops).toEqual([]);
  expect(rhea.drops).toEqual([]);
  expect(quick.asked.get('rhea'), 'and she went on getting new ones').toBeGreaterThanOrEqual(5);
  expect([...school.failures, ...homework.failures, ...quick.failures]).toEqual([]);
  await Promise.all([school.stop(), homework.stop(), quick.stop()]);
});

interface SharedCases {
  secrets: Record<string, Limits & { state?: 'removed' | 'leaked' }>;
  cases: {
    name: string;
    secret: string;
    ask: Omit<TokenRequest, 'ttl'> & { ttlSeconds?: number };
    code: string;
    lasts?: [number, number];
  }[];
}

test('the shared cases, asked with the SDK', async ({ node }) => {
  const shared = JSON.parse(
    readFileSync(new URL('../../../../testdata/signin/cases.json', import.meta.url), 'utf8'),
  ) as SharedCases;
  const made = await Promise.all(
    Object.entries(shared.secrets).map(
      async ([name, limits]) => [name, limits.state, await node.newSecret(limits)] as const,
    ),
  );
  const secrets = new Map(made.map(([name, , { secret }]) => [name, secret]));
  secrets.set('unknown', (await node.newSecret(SCHOOL)).secret);
  await node.setSecrets(
    ...made
      .filter(([, state]) => state !== 'removed')
      .map(([, state, { entry }]) => (state === 'leaked' ? { ...entry, leaked: true } : entry)),
  );
  await untilSecret(node, secrets.get('short') ?? '', true);

  for (const { name, secret, ask, code, lasts } of shared.cases)
    await test.step(name, async () => {
      const aether = new Aether({
        url: `http://127.0.0.1:${node.tokenPort}`,
        secret: secrets.get(secret),
      });
      const { ttlSeconds, ...rest } = ask;
      const made = await aether.tokens
        .create({ ...rest, ttl: ttlSeconds === undefined ? undefined : `${ttlSeconds}s` })
        .catch((err: unknown) => err as AetherError);
      if (made instanceof AetherError) {
        expect(made).toMatchObject({ code, retryable: false });
        return;
      }
      expect(code).toBe('OK');
      expect(made.expiresInSeconds).toBeGreaterThanOrEqual(lasts?.[0] ?? NaN);
      expect(made.expiresInSeconds).toBeLessThanOrEqual(lasts?.[1] ?? NaN);
      for (const id of ask.rooms) {
        const room = new Room({
          roomId: id === '*' ? 'any-room' : id,
          client: createClient({ url: `ws://127.0.0.1:${node.port}/v1/ws`, getToken: () => made }),
        });
        await room.connect();
        expect(room.status()).toBe('live');
        room.close();
      }
    });
});

test('Aether is down, and a school full of phones asks for tokens again and again', async ({
  node,
}) => {
  const { secret, entry } = await node.newSecret(SCHOOL);
  await node.setSecrets(entry);
  await untilSecret(node, secret, true);
  const way = await FaultProxy.start(node.tokenPort); // between the backend and Aether
  const backend = await Backend.start(way.port, secret);

  // A phone on screen asks up to once a second, and not before it has its last answer.
  const PHONES = 300;
  let over = false;
  const tookMs: Record<'ok' | 'failed', number[]> = { ok: [], failed: [] };
  const phone = async (n: number): Promise<void> => {
    await sleep((n / PHONES) * 1000);
    while (!over) {
      const began = performance.now();
      const got = await backend
        .signIn({ user: `phone-${n}`, role: 'student', roomId: 'maths-7b' })
        .then(
          () => 'ok' as const,
          () => 'failed' as const,
        );
      const took = performance.now() - began;
      tookMs[got].push(took);
      await sleep(Math.max(0, 1000 - took));
    }
  };
  const during = async (ms: number): Promise<typeof tookMs & { calls: number }> => {
    tookMs.ok = [];
    tookMs.failed = [];
    const before = way.accepted;
    await sleep(ms);
    return { ok: [...tookMs.ok], failed: [...tookMs.failed], calls: way.accepted - before };
  };
  /** By itself, and for everybody: a whole second in which all who ask get a token. */
  const comesBack = (): Promise<void> =>
    expect
      .poll(
        async () => {
          const { ok, failed } = await during(1_000);
          return failed.length === 0 && ok.length > PHONES / 2;
        },
        { message: 'everybody gets tokens again', timeout: 20_000, intervals: [0] },
      )
      .toBe(true);
  const p95 = (v: number[]): number => v.sort((a, b) => a - b)[Math.floor(v.length * 0.95)] ?? NaN;

  way.set('refuse');
  const phones = Promise.all(Array.from({ length: PHONES }, (_, n) => phone(n)));
  const down = await during(8_000);
  expect(down.ok).toEqual([]);
  expect(down.failed.length).toBeGreaterThan(PHONES * 2);
  // A second try each would be twice as many.
  expect(down.calls).toBeLessThan(down.failed.length * 1.1 + 20);

  way.set('pass');
  await comesBack();
  const back = await during(4_000);
  expect(back.ok.length).toBeGreaterThan(PHONES * 2);

  // Worse than down: everything is taken, and nothing is answered.
  way.set('blackhole');
  const silent = await during(6_000);
  expect(silent.failed.length, 'each phone heard at least once').toBeGreaterThanOrEqual(PHONES);
  expect(p95(silent.failed)).toBeLessThan(5_000); // an app gives its backend 8 to 10 seconds
  way.set('pass');
  way.cut(); // those that hang would never be answered
  await comesBack();

  over = true;
  await phones;
  console.log(
    `${PHONES} phones. Down: ${down.failed.length} asked, ${down.calls} calls, 95% told within ` +
      `${p95(down.failed).toFixed(0)} ms. Back: 95% within ${p95(back.ok).toFixed(0)} ms. ` +
      `Silent: 95% told within ${p95(silent.failed).toFixed(0)} ms.`,
  );
  await backend.stop();
  await way.stop();
});
