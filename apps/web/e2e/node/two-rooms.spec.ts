import { Room, webSocketTransport } from '@aether-rt/client';
import { EventBodySchema } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';

import { readLog, signIn } from '../roomLog.js';
import { expect, test, upTo } from './fixtures.js';

test('one app with two Rooms of one class, and one that reopens in mid-write: no write is lost', async ({
  lesson,
}) => {
  const { port } = lesson.server;
  const open = async (): Promise<Room> => {
    const room = new Room({
      dial: () => webSocketTransport(() => signIn(port, lesson.room, 'nora')),
      roomId: lesson.room,
    });
    await room.connect();
    return room;
  };
  const write = (room: Room, key: string): Promise<void> =>
    room.commit(
      create(EventBodySchema, {
        kind: { case: 'kvSet', value: { key, value: new TextEncoder().encode(key) } },
      }),
    );
  const [a, b] = await Promise.all([open(), open()]);
  const confirmed: string[] = [];
  const all = async (room: Room, name: string): Promise<void> => {
    await Promise.all(
      upTo(50).map((n) => write(room, `${name}/${n}`).then(() => confirmed.push(`${name}/${n}`))),
    );
  };
  await Promise.all([all(a, 'a'), all(b, 'b')]);

  // Its last write may still be on the way when the next Room writes.
  let room = a;
  for (const n of upTo(20)) {
    void write(room, `late/${n}`).catch(() => undefined);
    room.close();
    room = await open();
    await write(room, `next/${n}`);
    confirmed.push(`next/${n}`);
  }
  room.close();
  b.close();

  const keys = (await readLog(port, lesson.room)).flatMap((e) =>
    e.body?.kind.case === 'kvSet' ? [e.body.kind.value.key] : [],
  );
  expect(confirmed).toHaveLength(120);
  expect(
    confirmed.filter((k) => !keys.includes(k)),
    'confirmed but not in the log',
  ).toEqual([]);
  expect(new Set(keys).size, 'written twice').toBe(keys.length);
});
