import { effectiveSlide, type Event } from '@aether-rt/protocol';

import { sleep } from '../faultProxy.js';
import { event, expect, note, OS, type Phone, slideSet, type Steps, test } from './fixtures.js';

// The sample app on React Native, in the Android emulator or the iOS simulator, against the real server.
// The flows are in examples/phone/flows.

// A simulator on GitHub's Macs is slow, above all in its first minutes.
test.beforeEach(() => test.setTimeout(OS === 'ios' ? 900_000 : 300_000));

/** Everyone's first step: the phone is in, and this is how it got there. */
const joined = (phone: Phone) => async (): Promise<void> => {
  const { headers, path } = phone.connection();
  expect(headers.authorization, 'the token came in the header').toBe('Bearer <token>');
  expect(path, 'and not in the address').toBe('/v1/ws');
  note(`Origin: ${headers.origin ?? 'none'}, Host: ${headers.host}`);
  if (headers.origin !== undefined)
    expect(headers.origin, 'the origin is the server’s own').toBe(`http://${headers.host}`);
  await expect.poll(() => phone.here).toBe(true);
};
const lookAtTheLog = (phone: Phone, count: number) => async (): Promise<{ position: number }> => {
  const log = await phone.verify(count);
  return { position: log.length + 1 };
};
const slides = (log: Event[]): number[] =>
  log.flatMap(({ body }) => (body?.kind.case === 'slideSet' ? [body.kind.value.slideIndex] : []));

test('a class: join, slides, a raised hand, who is here, and leaving', async ({ phone }) => {
  const { room } = phone.ola;
  const slide = (): number | undefined => effectiveSlide(room.getClassroom())?.slideIndex;
  await phone.run('class', {
    joined: joined(phone),
    'ola-turns-to-slide-6': async () => {
      await expect.poll(slide).toBe(1);
      await room.commit(slideSet(5));
    },
    'ola-lowers-the-hand': async () => {
      await expect.poll(() => room.getClassroom().raisedHands).toEqual(['sam']);
      await room.commit(
        event({ case: 'handRaise', value: { participantId: 'sam', raised: false } }),
      );
    },
    'look-at-the-log': lookAtTheLog(phone, 50),
    left: async () => {
      await expect.poll(() => phone.here, 'Ola hears that Sam left').toBe(false);
      await expect.poll(() => phone.connection().closedAt).toBeDefined();
    },
  });
  expect(phone.net.handshakes).toHaveLength(1);
});

test('the background: a moment, and longer than 30 seconds', async ({ phone }) => {
  let since = 0;
  await phone.run('background', {
    joined: joined(phone),
    'a-moment': () => sleep(5000),
    'same-connection': async () => {
      await sleep(4000); // it asks the server, and would replace a dead connection after 3 seconds
      expect(phone.net.handshakes).toHaveLength(1);
      expect(phone.connection().closedAt).toBeUndefined();
    },
    away: async () => {
      since = Date.now();
      const writing = phone.ola.write(1, 38, 1000);
      await sleep(25_000);
      expect(phone.connection().closedAt, 'still there after 25 seconds').toBeUndefined();
      await phone.ola.room.commit(slideSet(8));
      await writing;
      const { closedAt } = phone.connection();
      if (closedAt === undefined) {
        note(
          'it was still connected after 38 seconds: the system stopped the app before it could hang up',
        );
        expect(OS, 'only iOS stops the whole app').toBe('ios');
        return;
      }
      note(`it hung up after ${((closedAt - since) / 1000).toFixed(1)} s in the background`);
      // Counted from when the flow says so, a second or two after the app went.
      expect(closedAt - since).toBeGreaterThan(26_000);
      expect(closedAt - since).toBeLessThan(34_000);
      expect(phone.here, 'and said goodbye').toBe(false);
      expect(phone.net.handshakes, 'and did not come back by itself').toHaveLength(1);
    },
    returning: () => Promise.resolve(void (since = Date.now())),
    back: async () => {
      expect(phone.net.handshakes).toHaveLength(2);
      note(`it dialled ${phone.connection().openedAt - since} ms after it was asked back`);
      await expect.poll(() => phone.here).toBe(true);
    },
    quiet: async () => {
      since = Date.now();
      await sleep(50_000);
      const { closedAt } = phone.connection();
      note(
        `in a silent room: ${closedAt ? `hung up after ${closedAt - since} ms` : 'still connected after 50 s'}`,
      );
    },
    'look-at-the-log': lookAtTheLog(phone, 100),
  });
});

test('the background while class audio plays', async ({ phone }) => {
  await phone.run('audio', {
    joined: joined(phone),
    away: async () => {
      await phone.ola.write(1, 38, 1000);
      await phone.ola.room.commit(slideSet(8));
      expect(phone.connection().closedAt).toBeUndefined();
      expect(phone.here).toBe(true);
    },
    'same-connection': async () => {
      await sleep(4000);
      expect(phone.net.handshakes).toHaveLength(1);
      expect(phone.connection().closedAt).toBeUndefined();
      await phone.verify(50);
    },
  });
});

test('the network: cut, refused, silent', async ({ phone }) => {
  const steps: Steps = {
    joined: joined(phone),
    'cut-again-and-again': async () => {
      for (let i = 0; i < 4; i++) {
        await sleep(400 + Math.random() * 600);
        phone.net.cut();
      }
    },
    refuse: () => Promise.resolve(phone.net.set('refuse')),
    silence: () => Promise.resolve(phone.net.set('blackhole')),
    'network-is-back': async () => {
      const seen = phone.net.handshakes.length;
      phone.net.cut();
      phone.net.set('pass');
      const start = Date.now();
      await expect
        .poll(() => phone.net.handshakes.length, { intervals: [20] })
        .toBeGreaterThan(seen);
      const waited = Date.now() - start;
      note(`it dialled ${waited} ms after the network was back`);
      // 2 seconds at most between tries. The token comes first, and the emulator is slow.
      expect(waited).toBeLessThan(3500);
    },
    'look-at-the-log': async () => {
      const log = await phone.verify(150);
      expect(slides(log), 'five slides offline, and only the last one reaches the class').toEqual([
        5,
      ]);
      return { position: log.length + 1 };
    },
  };
  await phone.run('network', steps);
  expect(phone.net.handshakes.length).toBeGreaterThan(5);
});

test('tokens that end in mid-class', async ({ phone }) => {
  await phone.run(
    'token',
    {
      joined: joined(phone),
      'token-ended-often': async () => {
        await phone.verify(150);
        note(`${phone.net.handshakes.length} connections with tokens of 4 seconds`);
        expect(phone.net.handshakes.length).toBeGreaterThan(2);
        for (const { headers } of phone.net.handshakes)
          expect(headers.authorization).toBe('Bearer <token>');
      },
      'look-at-the-log': lookAtTheLog(phone, 200),
    },
    4,
  );
});
