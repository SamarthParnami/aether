import { RemovedError, Room } from '@aether-rt/client';
import { EventBodySchema } from '@aether-rt/protocol';
import { Aether, AetherError } from '@aether-rt/server';
import { create } from '@bufbuild/protobuf';
import { expect, test as base } from '@playwright/test';

import { FaultProxy, sleep } from '../faultProxy.js';
import { AetherNode, type Limits } from './aetherNode.js';
import { Backend } from './backend.js';
import { Lesson, type Person } from './fixtures.js';

// One-off calls, end to end: a backend writes into a room of the real aether-node with @aether-rt/server,
// and never joins it.

const SCHOOL: Limits = {
  backend: 'lesson-service',
  roles: ['student', 'tutor', 'admin'],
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

const url = (port: number): string => `http://127.0.0.1:${port}`;

/** Resolves once the node takes this secret. */
async function untilSecret(node: AetherNode, secret: string): Promise<void> {
  const { tokens } = new Aether({ url: url(node.tokenPort), secret });
  const answer = (): Promise<string> =>
    tokens.create({ participantId: 'probe', role: 'admin', rooms: ['maths-7b'] }).then(
      () => 'OK',
      (err: AetherError) => err.code,
    );
  await expect.poll(answer).toBe('OK');
}

test('a backend turns the slide of a class that it is not in', async ({ node, lesson }) => {
  const school = await node.newSecret(SCHOOL);
  const signUp = await node.newSecret({ ...SCHOOL, backend: 'sign-up', roles: ['student'] });
  const maths = await node.newSecret({ ...SCHOOL, backend: 'maths-club', rooms: ['maths-7b'] });
  await node.setSecrets(school.entry, signUp.entry, maths.entry);
  await untilSecret(node, maths.secret);
  const backend = await Backend.start(node.tokenPort, school.secret);
  const people = [
    await lesson.join('tara', { client: backend.app('tara') }),
    await lesson.join('sam', { client: backend.app('sam', 'student') }),
  ];

  const aether = new Aether({ url: url(node.tokenPort), secret: school.secret });
  const room = aether.room('maths-7b');
  await room.setSlide({ deckId: 'fractions', slideIndex: 1 });
  await room.setMuted('sam', true);
  await room.setHand('sam', true);
  await room.setValue('title', 'Brüche');
  await room.setSlide({ deckId: 'fractions', slideIndex: 2 }, { idempotencyKey: 'second' });
  // Another copy of the backend does the same again, and then something else under the same key.
  const copy = new Aether({ url: url(node.tokenPort), secret: school.secret }).room('maths-7b');
  await copy.setSlide({ deckId: 'fractions', slideIndex: 2 }, { idempotencyKey: 'second' });
  await copy.setSlide({ deckId: 'fractions', slideIndex: 9 }, { idempotencyKey: 'second' });
  for (const { name, room } of people) {
    await expect.poll(() => room.currentSeq(), { message: name }).toBe(5n);
    const now = room.getClassroom();
    expect(now.slide, name).toMatchObject({ deckId: 'fractions', slideIndex: 2 });
    expect(now.raisedHands, name).toEqual(['sam']);
    expect(Buffer.from(room.getState().get('title') ?? []).toString(), name).toBe('Brüche');
  }

  // Everything that the key signed is refused from here on, the backend's own token too.
  await node.setKeys(await node.newKey());
  for (let slideIndex = 3; slideIndex < 40; slideIndex++) {
    await room.setSlide({ deckId: 'fractions', slideIndex });
    await sleep(10);
  }
  for (const { name, room } of people)
    await expect
      .poll(() => room.getClassroom().slide?.slideIndex, { message: `${name}, new key` })
      .toBe(39);

  const code = (secret: string, roomId: string): Promise<unknown> =>
    new Aether({ url: url(node.tokenPort), secret })
      .room(roomId)
      .setHand('sam', false)
      .then(
        () => 'OK',
        (err: AetherError) => err.code,
      );
  expect(await code(signUp.secret, 'maths-7b'), 'a secret for students').toBe('NOT_ALLOWED');
  expect(await code(maths.secret, 'physics'), 'a room of somebody else').toBe('NOT_ALLOWED');
  expect(await code(maths.secret, 'not a room'), 'no room at all').toBe('INVALID_REQUEST');
  expect(await code(maths.secret, 'maths-7b'), 'its own room').toBe('OK');
  await backend.stop();
});

test('on a network that keeps failing, every call counts once', async ({ node, lesson }) => {
  const school = await node.newSecret(SCHOOL);
  await node.setSecrets(school.entry);
  await untilSecret(node, school.secret);
  const backend = await Backend.start(node.tokenPort, school.secret);
  const tara = await lesson.join('tara', { client: backend.app('tara') });

  const net = await FaultProxy.start(node.tokenPort);
  const aether = new Aether({ url: url(net.port), secret: school.secret });
  let going = true;
  const cutting = (async () => {
    // First the answers are lost, and then the connections: nobody can tell what got through.
    for (; going; await sleep(Math.random() * 30)) {
      net.set('deaf');
      await sleep(Math.random() * 30);
      net.cut();
      net.set('pass');
    }
  })();
  let again = 0;
  const calls = Array.from({ length: 60 }, async (_, n) => {
    // As a job queue does it: the same call, under the same key, until it is done.
    for (;;) {
      try {
        await sleep(Math.random() * 1000);
        await aether.room('maths-7b').setValue(`k${n}`, `${n}`, { idempotencyKey: `job-${n}` });
        return;
      } catch (err) {
        expect(err).toMatchObject({ code: 'UNAVAILABLE', retryable: true });
        again++;
      }
    }
  });
  await Promise.all(calls);
  going = false;
  await cutting;
  await net.stop();
  await expect.poll(() => tara.room.getState().size).toBe(60);
  expect(tara.room.currentSeq(), `each is one event, after ${again} more tries`).toBe(60n);
  expect(again, 'the network did fail').toBeGreaterThan(0);
  await backend.stop();
});

test('somebody is removed: out at once, out for good, and the class goes on', async ({
  node,
  lesson,
}) => {
  const school = await node.newSecret(SCHOOL);
  await node.setSecrets(school.entry);
  await untilSecret(node, school.secret);
  const backend = await Backend.start(node.tokenPort, school.secret);
  const join = (name: string): Promise<Person> => lesson.join(name, { client: backend.app(name) });
  const tara = await join('tara');
  const [phone, laptop] = [await join('sam'), await join('sam')]; // two devices of one person
  await phone.write(1, 3);
  const hand = { case: 'handRaise', value: { participantId: 'sam', raised: true } } as const;
  await phone.room.commit(create(EventBodySchema, { kind: hand }));
  const class_ = new Aether({ url: url(node.tokenPort), secret: school.secret }).room('maths-7b');

  const writing = tara.write(1, 40, 25);
  await class_.removeParticipant('sam', { idempotencyKey: 'sam-out' });
  for (const { room } of [phone, laptop]) {
    await expect.poll(() => room.status()).toBe('closed');
    expect(room.closeError()).toBeInstanceOf(RemovedError);
  }
  const asked = backend.asked.get('sam');
  await writing;
  expect(tara.drops, 'the others notice nothing').toEqual([]);
  expect(tara.room.getClassroom().removed).toEqual(['sam']);
  expect(tara.room.getClassroom().raisedHands).toEqual([]);

  // A new token does not help, and nobody asks for one over and over.
  const client = backend.app('sam')(node.port);
  await expect(new Room({ client, roomId: 'maths-7b' }).connect()).rejects.toThrow(RemovedError);
  await sleep(1000);
  expect(backend.asked.get('sam')).toBe((asked ?? 0) + 1);

  await class_.readmitParticipant('sam');
  const again = await join('sam');
  await again.write(4, 5);
  const ofSam = (): string[] =>
    [...tara.room.getState().keys()].filter((k) => k.startsWith('sam/'));
  await expect.poll(ofSam).toEqual(['sam/1', 'sam/2', 'sam/3', 'sam/4', 'sam/5']);
  await backend.stop();
});
