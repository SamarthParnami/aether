import { CLOSE_TOKEN_ENDED } from '@aether-rt/client';

import { sleep } from '../faultProxy.js';
import { expect, test } from './fixtures.js';

// The SDK in Node against the real server. In each test Nora's connection, or the server, fails while
// she writes; Ola writes too, on a good connection. `verify` then asks that every write was confirmed
// and is in the log exactly once.

const LOST = 1006; // what a WebSocket says when a connection ends without a goodbye

test('the connection is cut again and again', async ({ lesson }) => {
  const nora = await lesson.join('nora');
  const ola = await lesson.join('ola');
  const writing = Promise.all([nora.write(1, 200, 20), ola.write(1, 50, 80)]);
  for (let i = 0; i < 8; i++) {
    await sleep(300 + Math.random() * 300);
    nora.net.cut();
  }
  await writing;
  await lesson.verify();
  expect(nora.drops.length).toBeGreaterThan(4);
  for (const drop of nora.drops) expect(drop?.code).toBe(LOST);
  expect(ola.drops).toEqual([]);
});

for (const [mode, what] of [
  ['blackhole', 'nothing gets through'],
  ['deaf', 'the server hears us, but its answers are lost'],
] as const)
  test(`silence: ${what}`, async ({ lesson }) => {
    const nora = await lesson.join('nora', { keepAliveMs: 1000, responseTimeoutMs: 1500 });
    const ola = await lesson.join('ola');
    await nora.write(1, 5);
    await lesson.verify();
    nora.net.set(mode);
    await Promise.all([nora.write(6, 20), ola.write(1, 20, 100)]);
    await expect.poll(() => nora.room.status()).toBe('reconnecting');
    expect(nora.confirmed).toHaveLength(5);
    await sleep(2000);
    nora.net.set('pass');
    await lesson.verify();
    expect(nora.drops, 'nobody told us: the SDK found out by itself').toEqual([undefined]);
  });

test('connections are refused for a while', async ({ lesson }) => {
  const nora = await lesson.join('nora');
  const ola = await lesson.join('ola');
  nora.net.set('refuse');
  const dials = nora.dials;
  await Promise.all([nora.write(1, 30, 100), ola.write(1, 30, 100)]);
  expect(nora.room.status()).toBe('reconnecting');
  expect(nora.confirmed).toEqual([]);
  expect(nora.dials - dials, 'it kept trying').toBeGreaterThan(2);
  nora.net.set('pass');
  await lesson.verify();
  expect(nora.drops.map((d) => d?.code)).toEqual([LOST]);
});

test('a slow link that stalls, and drops now and then', async ({ lesson }) => {
  test.setTimeout(150_000);
  const nora = await lesson.join('nora');
  const ola = await lesson.join('ola');
  nora.net.shape({
    latencyMs: [50, 300],
    bytesPerSecond: 20_000,
    stallChance: 0.05,
    stallMs: 2000,
  });
  const start = performance.now();
  await nora.room.ping('how slow');
  expect(performance.now() - start, 'there and back').toBeGreaterThanOrEqual(100);
  const writing = Promise.all([nora.write(1, 30, 200), ola.write(1, 30, 200)]);
  for (let i = 0; i < 2; i++) {
    await sleep(2500);
    nora.net.cut();
  }
  await writing;
  await lesson.verify(90_000);
  expect(nora.drops.length).toBeGreaterThan(0);
});

test('the server is killed and started again', async ({ lesson }) => {
  const nora = await lesson.join('nora');
  const ola = await lesson.join('ola');
  const writing = Promise.all([nora.write(1, 200, 25), ola.write(1, 200, 25)]);
  for (let i = 0; i < 3; i++) {
    await sleep(500 + Math.random() * 500);
    await lesson.server.kill();
    await sleep(Math.random() * 1000);
    await lesson.server.up();
  }
  await writing;
  await lesson.verify();
  for (const { drops } of [nora, ola]) {
    expect(drops.length).toBeGreaterThan(0);
    for (const drop of drops) expect(drop?.code).toBe(LOST);
  }
});

test('the token ends in mid-class, several times', async ({ lesson }) => {
  const nora = await lesson.join('nora', { ttl: 3 });
  const ola = await lesson.join('ola');
  await Promise.all([nora.write(1, 110, 100), ola.write(1, 110, 100)]);
  await lesson.verify();
  expect(nora.drops.length).toBeGreaterThan(2);
  for (const drop of nora.drops)
    expect(drop).toEqual({ code: CLOSE_TOKEN_ENDED, reason: 'token expired' });
  // It gets a new token only when it hears that code. Had it offered an ended one, the server would
  // have refused the dial and there would be more dials than tokens. Count while it is connected:
  // its token keeps ending, and between a drop and the next dial it is one token short.
  const { drops } = nora;
  await expect
    .poll(() => [nora.room.isLive(), nora.tokens - drops.length, nora.dials - nora.tokens])
    .toEqual([true, 1, 0]);
  expect(ola.drops).toEqual([]);
});
