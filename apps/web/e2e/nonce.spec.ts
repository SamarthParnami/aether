import { Room, webSocketTransport } from '@aether/client';
import { EventBodySchema } from '@aether/protocol';
import { create } from '@bufbuild/protobuf';

import { expect, numbers, test, upTo } from './fixtures.js';
import { readLog, signIn } from './roomLog.js';

test('an app that keeps its session nonce over a reload may write before it has joined', async ({
  lesson,
}) => {
  const { port } = lesson.server;
  const open = (): Room =>
    new Room({
      dial: () => webSocketTransport(() => signIn(port, lesson.room, 'nora')),
      roomId: lesson.room,
      sessionNonce: 'kept',
    });
  const write = (room: Room, n: number): Promise<void> =>
    room.commit(
      create(EventBodySchema, {
        kind: { case: 'kvSet', value: { key: `n/${n}`, value: new TextEncoder().encode(`${n}`) } },
      }),
    );

  const before = open();
  await before.connect();
  for (const n of upTo(5)) await write(before, n);
  before.close();

  // The server knows this client up to 5; the new page starts from nothing.
  const after = open();
  const early = Promise.all([6, 7].map((n) => write(after, n)));
  await after.connect();
  await early;
  expect(after.clientId()).toBe(before.clientId());
  after.close();

  const log = await readLog(port, lesson.room);
  expect(numbers(log, after.clientId() ?? '')).toEqual(upTo(7));
});
