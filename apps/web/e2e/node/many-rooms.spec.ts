import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

import { Room } from '@aether-rt/client';
import { createSharedClient } from '@aether-rt/client/shared';
import { EventBodySchema } from '@aether-rt/protocol';
import { Aether, AetherError, type LiveRoom, type RoomEvent } from '@aether-rt/server';
import { create } from '@bufbuild/protobuf';
import { expect, test as base } from '@playwright/test';

import { AetherServer } from '../aetherServer.js';
import { FaultProxy, sleep } from '../faultProxy.js';
import { mint, openLog, readLog } from '../roomLog.js';
import { AetherNode } from './aetherNode.js';
import { upTo } from './fixtures.js';

// A backend that stays in hundreds of rooms at once, on one connection, with the real servers.

/** A backend's secret, and the network between it and the node. */
interface School {
  net: FaultProxy;
  /** As the backend that joins. It goes through `net`. */
  inside: Aether;
  /** As another one, which only makes calls, and always gets through. */
  outside: Aether;
}

const test = base.extend<{ school: (maxTtlSeconds: number) => Promise<School> }>({
  school: async ({}, use) => {
    const ends: (() => Promise<void>)[] = [];
    await use(async (maxTtlSeconds) => {
      const node = await AetherNode.start();
      ends.push(() => node.remove());
      const limits = { roles: ['admin'], rooms: ['*'], maxTtlSeconds };
      const bot = await node.newSecret({ ...limits, backend: 'bot' });
      const office = await node.newSecret({ ...limits, backend: 'office', maxTtlSeconds: 3600 });
      await node.setSecrets(bot.entry, office.entry);
      const net = await FaultProxy.start(node.tokenPort);
      ends.unshift(() => net.stop());
      const inside = new Aether({ url: `http://127.0.0.1:${net.port}`, secret: bot.secret });
      const outside = new Aether({
        url: `http://127.0.0.1:${node.tokenPort}`,
        secret: office.secret,
      });
      await expect(async () => outside.room('warm-up').setValue('up', '')).toPass();
      return { net, inside, outside };
    });
    for (const end of ends) await end();
  },
});

const ids = (n: number): string[] => upTo(n).map((k) => `class-${k}`);

/** Makes a call until it is done, as a job queue does: a busy machine may not answer in time. It needs a key. */
async function sure(call: () => Promise<void>): Promise<void> {
  for (;;) {
    try {
      return await call();
    } catch (err) {
      if (!(err instanceof AetherError && err.retryable)) throw err;
    }
  }
}

/** Joins them all at once, and keeps what each hears. */
async function joinAll(aether: Aether, rooms: string[]): Promise<[LiveRoom, RoomEvent[]][]> {
  return Promise.all(
    rooms.map(async (id): Promise<[LiveRoom, RoomEvent[]]> => {
      const room = await aether.room(id).join();
      const events: RoomEvent[] = [];
      room.on('event', (e) => events.push(e));
      return [room, events];
    }),
  );
}

test('500 rooms on one connection, which outlives its tokens', async ({ school }) => {
  const { net, inside, outside } = await school(10);
  const joined = await joinAll(inside, ids(500));
  const since = Date.now();
  expect(net.handshakes).toHaveLength(1);

  // Every room hears of its own, and of nothing else.
  for (const some of chunks(joined, 50))
    await Promise.all(some.map(([{ id }]) => outside.room(id).setValue('for', id)));
  await Promise.all(joined.map(([room]) => room.setHand(room.id, true)));
  for (const [{ id }, events] of joined) {
    await expect.poll(() => events.length, { message: id }).toBe(2);
    expect(events).toMatchObject([
      { type: 'value', own: false, seq: 1, key: 'for' },
      { type: 'hand', own: true, seq: 2, participantId: id },
    ]);
    expect(Buffer.from((events[0] as { value: Uint8Array }).value).toString()).toBe(id);
  }

  // Two lives of a token later it is the same connection, and it works.
  await sleep(since + 21_000 - Date.now());
  const waits = await Promise.all(
    joined.map(async ([room]) => {
      const start = performance.now();
      await room.setHand(room.id, false);
      return performance.now() - start;
    }),
  );
  console.log(`500 writes at once: the last was done after ${Math.max(...waits).toFixed(0)} ms`);
  expect(net.handshakes).toHaveLength(1);
  for (const [room] of joined) room.leave();
  await expect.poll(() => net.handshakes[0]?.closedAt).toBeDefined();
});

test('a connection that is cut again and again: every room hears each event once', async ({
  school,
}) => {
  const { net, inside, outside } = await school(3600);
  // With nothing in a room yet, coming back is the same as coming in: a `reset`, and no events.
  await Promise.all(ids(100).map((id) => outside.room(id).setValue('first', '')));
  const joined = await joinAll(inside, ids(100));
  let resets = 0;
  for (const [room] of joined) room.on('reset', () => resets++);
  const WRITES = 20;
  let going = true;
  const cutting = (async () => {
    for (; going; await sleep(300 + Math.random() * 700)) {
      net.set('deaf'); // first the answers are lost, so nobody can tell what got through
      await sleep(Math.random() * 50);
      net.cut();
      net.set('pass');
    }
  })();
  await Promise.all(
    joined.flatMap(([room]) => [
      ...upTo(WRITES).map(async (n) => {
        await sleep(Math.random() * 4_000);
        // A write that waits is replaced by the next one for the same key, so each has its own.
        await room.setValue(`in/${n}`, '');
      }),
      ...upTo(WRITES).map(async (n) => {
        await sleep(Math.random() * 4_000);
        const call = outside.room(room.id);
        await sure(() => call.setValue(`out/${n}`, '', { idempotencyKey: `${n}` }));
      }),
    ]),
  );
  going = false;
  await cutting;
  for (const [{ id }, events] of joined) {
    await expect.poll(() => events.length, { message: id }).toBe(2 * WRITES);
    expect(events.map((e) => e.seq)).toEqual(upTo(2 * WRITES).map((n) => n + 1));
    const keys = events.map((e) => (e.type === 'value' ? e.key : e.type));
    expect(new Set(keys).size, `${id}: each once`).toBe(2 * WRITES);
    expect(events.filter((e) => e.own)).toHaveLength(WRITES);
  }
  expect(resets).toBe(0);
  expect(net.handshakes.length, 'it was cut, and came back once for all').toBeGreaterThan(2);
  expect(net.handshakes.length).toBeLessThan(30);
  for (const [room] of joined) room.leave();
});

test('500 rooms for a long time: the memory stays flat', async ({ school }) => {
  const { net, inside, outside } = await school(3600);
  const rooms = ids(500);
  const joined = await Promise.all(rooms.map((id) => inside.room(id).join()));
  let heard = 0;
  for (const room of joined) room.on('event', () => heard++);
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc') as () => void;
  /** A tenth of a class or so: writes of both sides, and a connection that is lost. */
  const round = async (): Promise<number> => {
    for (const n of upTo(20)) {
      await Promise.all(joined.map((room) => room.setSlide({ deckId: 'd', slideIndex: n })));
      if (n % 10 === 0)
        for (const some of chunks(rooms, 50))
          await Promise.all(some.map((id) => outside.room(id).setHand('sam', n % 20 === 0)));
    }
    net.cut();
    await expect.poll(() => joined.every((r) => r.status() === 'live')).toBe(true);
    await sleep(100);
    gc();
    return process.memoryUsage().heapUsed / 1e6;
  };
  const warm = [await round(), await round()].at(-1) ?? 0;
  const later: number[] = [];
  while (later.length < 6) later.push(await round());
  console.log(`heap in MB: ${warm.toFixed(1)}, then ${later.map((mb) => mb.toFixed(1)).join(' ')}`);
  expect(heard).toBe(500 * 22 * 8);
  // 66,000 more events and 3,000 more joins. 100 bytes of each kept would be 7 MB.
  expect(Math.min(...later.slice(-3)) - warm).toBeLessThan(3);
  for (const room of joined) room.leave();
});

test('a server that is killed twice: 50 rooms come back, and no write is lost or doubled', async () => {
  const server = await AetherServer.start();
  const names = ids(50);
  for (const id of names) await openLog(server.port, id);
  const client = createSharedClient({
    url: `ws://127.0.0.1:${server.port}/v1/ws`,
    getToken: () => mint(server.port, names, 'bot'),
  });
  const rooms = names.map((roomId) => ({ roomId, room: new Room({ client, roomId }) }));
  await Promise.all(rooms.map(({ room }) => room.connect()));
  const writes = rooms.flatMap(({ room }) =>
    upTo(30).map(async (n) => {
      await sleep(Math.random() * 6_000);
      const value = { key: `k/${n}`, value: new Uint8Array() };
      await room.commit(create(EventBodySchema, { kind: { case: 'kvSet', value } }));
    }),
  );
  for (const pause of [1_500, 2_000]) {
    await sleep(pause);
    await server.kill();
    await sleep(300);
    await server.up();
  }
  await Promise.all(writes);
  for (const { roomId, room } of rooms) {
    const keys = (await readLog(server.port, roomId)).flatMap(({ body }) =>
      body?.kind.case === 'kvSet' ? [body.kind.value.key] : [],
    );
    expect(keys, roomId).toHaveLength(30);
    expect(new Set(keys), roomId).toEqual(new Set(upTo(30).map((n) => `k/${n}`)));
    await expect.poll(() => room.currentSeq(), { message: roomId }).toBe(31n);
    room.close();
  }
  await server.remove();
});

function chunks<T>(all: T[], size: number): T[][] {
  return Array.from({ length: Math.ceil(all.length / size) }, (_, i) =>
    all.slice(i * size, (i + 1) * size),
  );
}
