import {
  type Client,
  createClient,
  type Dialer,
  isSignInRefused,
  type TokenAnswer,
} from '@aether-rt/client';

import { sleep } from '../faultProxy.js';
import { mint } from '../roomLog.js';
import { expect, type Lesson, test } from './fixtures.js';

// createClient against the real server: where the token travels, and when it is replaced.

/** A client for `name`, and what became of its tokens. */
function clientFor(
  lesson: Lesson,
  name: string,
  { ttl = 3600, saysTtl = true, inHeader = true, refreshes = true } = {},
) {
  const seen = { asked: 0, signedOut: false };
  const make = (port: number): Client => {
    const client = createClient({
      url: `ws://127.0.0.1:${port}/v1/ws`,
      platform: { sendsHeaders: () => inHeader },
      getToken: async ({ roomId }): Promise<TokenAnswer> => {
        seen.asked++;
        if (seen.signedOut) return null;
        const token = await mint(lesson.server.port, roomId, name, ttl);
        return saysTtl ? { token, expiresInSeconds: ttl } : token;
      },
    });
    if (refreshes) return client;
    const dialer = (roomId: string): Dialer => {
      const dial = client.dialer(roomId);
      return (context) => ({ ...dial(context), tokens: undefined });
    };
    return { ...client, dialer };
  };
  return { seen, make };
}

test('a new token takes over on the open connection, again and again', async ({ lesson }) => {
  const { seen, make } = clientFor(lesson, 'nora', { ttl: 10 });
  const nora = await lesson.join('nora', { client: make });
  await nora.write(1, 250, 100);
  await lesson.verify();
  expect(seen.asked).toBeGreaterThanOrEqual(3); // 25 seconds, and each serves for 8.5 at most
  expect(nora.drops).toEqual([]);
  expect(nora.net.accepted).toBe(1);
});

for (const inHeader of [true, false])
  test(`no new token comes, and the old one ends in mid-class; it travels in the ${inHeader ? 'header' : 'address'}`, async ({
    lesson,
  }) => {
    const { seen, make } = clientFor(lesson, 'nora', { ttl: 3, inHeader, refreshes: false });
    const nora = await lesson.join('nora', { client: make });
    const ola = await lesson.join('ola');
    await Promise.all([nora.write(1, 80, 100), ola.write(1, 80, 100)]);
    await lesson.verify();
    expect(nora.drops.length).toBeGreaterThan(1);
    // Polled, because a token can be on its way that its dial still waits for.
    await expect
      .poll(() => nora.net.accepted - seen.asked, 'one dial for each token, and none was refused')
      .toBe(0);
    expect(ola.drops).toEqual([]);
  });

test('a token that ended while the network was gone is replaced', async ({ lesson }) => {
  const { seen, make } = clientFor(lesson, 'nora', { ttl: 2, saysTtl: false });
  const nora = await lesson.join('nora', { client: make });
  nora.net.set('blackhole');
  await nora.write(1, 10);
  await sleep(3000);
  // All that the client learns now is that a dial failed: its token was refused in the handshake.
  nora.net.cut();
  nora.net.set('pass');
  await lesson.verify();
  expect(seen.asked).toBeGreaterThan(1);
});

test('signed out in mid-class: the room closes, and nothing is tried again', async ({ lesson }) => {
  const { seen, make } = clientFor(lesson, 'nora', { ttl: 2 });
  const nora = await lesson.join('nora', { client: make });
  await nora.write(1, 5);
  await lesson.verify();
  seen.signedOut = true;
  await expect.poll(() => nora.room.status()).toBe('closed');
  expect(isSignInRefused(nora.room.closeError())).toBe(true);
  const { asked } = seen;
  await sleep(2000);
  expect(seen.asked).toBe(asked);
});
