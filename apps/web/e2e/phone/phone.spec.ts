import { effectiveSlide, type Event } from '@aether-rt/protocol';

import { sleep } from '../faultProxy.js';
import { event, expect, note, OS, type Phone, slideSet, test } from './fixtures.js';

// The sample app on React Native, in the Android emulator or the iOS simulator, against the real server.
// The flows are in examples/phone/flows.

// A simulator on GitHub's Macs is slow, above all in its first minutes.
test.beforeEach(() => test.setTimeout(OS === 'ios' ? 1_200_000 : 300_000));

/** Everyone's first step: the phone is in, and this is how it got there. */
const joined = (phone: Phone) => async (): Promise<void> => {
  const { headers } = phone.connection(); // `run` checks those of every connection at the end
  note(`Origin: ${headers.origin ?? 'none'}, Host: ${headers.host}`);
  await expect.poll(() => phone.here).toBe(true);
};
const lookAtTheLog = (phone: Phone, count: number) => async (): Promise<{ position: number }> => {
  const log = await phone.verify(count);
  return { position: log.length + 1 };
};
const slides = (log: Event[]): number[] =>
  log.flatMap(({ body }) => (body?.kind.case === 'slideSet' ? [body.kind.value.slideIndex] : []));
const hands = (log: Event[]): boolean[] =>
  log.flatMap(({ body }) => (body?.kind.case === 'handRaise' ? [body.kind.value.raised] : []));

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
    'look-at-the-log': async () => {
      const log = await phone.verify(50);
      expect(slides(log), 'one turned by each').toEqual([1, 5]);
      expect(hands(log), 'raised by Sam, lowered by Ola').toEqual([true, false]);
      return { position: log.length + 1 };
    },
    left: async () => {
      await expect.poll(() => phone.here, 'Ola hears that Sam left').toBe(false);
      await expect.poll(() => phone.connection().closedAt).toBeDefined();
    },
  });
  expect(phone.net.handshakes).toHaveLength(1);
});

/**
 * Whether the machine took so long to bring the app back, since it was `asked` to, that how many connections
 * there were says nothing. It was away for longer than the test meant, and may have hung up, or the server may
 * have given up on it, more than once.
 */
const wasSlow = (phone: Phone, asked: number): boolean => {
  const took = Date.now() - asked;
  if (took < 20_000) return false;
  const { length } = phone.net.handshakes;
  note(`it took ${Math.round(took / 1000)} s to bring the app back, on connection ${length}`);
  return true;
};

/**
 * Back on screen, the phone is still on its `nth` connection. iOS stops an app that plays no audio as soon
 * as it leaves the screen, and may take its connection away: there, one new one will do.
 */
const backOnConnection = async (
  phone: Phone,
  nth: number,
  { asked, stays }: { asked: number; stays: boolean },
): Promise<void> => {
  const slow = wasSlow(phone, asked);
  await sleep(4000); // it asks the server, and would replace a dead connection after 3 seconds
  if (!slow || stays) expect(phone.goodbyes, 'the app itself did not hang up').toBe(0);
  const { handshakes } = phone.net;
  const taken = OS === 'ios' && handshakes.length === nth + 1;
  if (taken) note('iOS had taken the connection away; the app was back on a new one by itself');
  else if (!slow) expect(handshakes).toHaveLength(nth);
  expect(phone.connection().closedAt).toBeUndefined();
};

test('the background: a moment, and longer than 30 seconds', async ({ phone }) => {
  let since = 0;
  let before = 0;
  let goodbyes = 0;
  await phone.run('background', {
    joined: joined(phone),
    'a-moment': async () => {
      await sleep(5000);
      since = Date.now();
    },
    'same-connection': () => backOnConnection(phone, 1, { asked: since, stays: false }),
    away: async () => {
      since = Date.now();
      before = phone.net.handshakes.length;
      goodbyes = phone.goodbyes;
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
      // That was its last connection, so it did not come back by itself. But iOS can hold an app still for
      // longer than the server waits for a sign of life (40 seconds). Then it finds its connection gone when
      // it may run again, and if that is before it is time to hang up, it makes one more.
      const { handshakes } = phone.net;
      if (OS === 'ios' && handshakes.length === before + 1)
        note('the server had given up on it, and it came back once before it hung up');
      else expect(handshakes, 'on the connection that it had all along').toHaveLength(before);
      expect(phone.goodbyes, 'it hung up once').toBe(goodbyes + 1);
      before = handshakes.length;
    },
    returning: () => Promise.resolve(void (since = Date.now())),
    back: async () => {
      const { length } = phone.net.handshakes;
      if (wasSlow(phone, since)) expect(length, 'a new connection').toBeGreaterThan(before);
      else expect(length, 'one new connection').toBe(before + 1);
      note(`it dialled ${phone.connection().openedAt - since} ms after it was asked back`);
      await expect.poll(() => phone.here).toBe(true);
    },
    'look-at-the-log': lookAtTheLog(phone, 100),
  });
});

test('the background, told to stay, as an app does while class audio plays', async ({ phone }) => {
  let asked = 0;
  await phone.run('audio', {
    joined: joined(phone),
    away: async () => {
      await phone.ola.write(1, 38, 1000);
      await phone.ola.room.commit(slideSet(8));
      expect(phone.connection().closedAt, 'it did not hang up').toBeUndefined();
      expect(phone.here).toBe(true);
      asked = Date.now();
    },
    'same-connection': () => backOnConnection(phone, 1, { asked, stays: true }),
    'look-at-the-log': lookAtTheLog(phone, 50),
  });
});

test('the network: cut, refused, silent', async ({ phone }) => {
  let cutting: Promise<void> | undefined;
  await phone.run('network', {
    joined: joined(phone),
    // It has to be waiting before the button is pressed: Maestro returns from a tap only when the screen
    // is at rest again, and by then all is written.
    'cut-while-writing': () => {
      cutting = phone.cutWhileWriting(2, 50);
      cutting.catch(() => undefined); // the next step tells
      return Promise.resolve();
    },
    'was-cut': async () => cutting,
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
      // At most 2 seconds between tries, and the token comes first on a slow machine. The unit tests hold
      // the limit exactly; this only sees that nothing else is in the way on a phone.
      expect(waited).toBeLessThan(3500);
    },
    'look-at-the-log': async () => {
      const log = await phone.verify(150);
      expect(slides(log), 'five slides offline, and only the last one reaches the class').toEqual([
        5,
      ]);
      expect(hands(log)).toEqual([true]);
      return { position: log.length + 1 };
    },
  });
  // Joined, cut twice, refused, silent.
  expect(phone.net.handshakes.length).toBeGreaterThanOrEqual(5);
});

test('the token is replaced in mid-class', async ({ phone }) => {
  await phone.run(
    'token',
    {
      joined: joined(phone),
      'tokens-came-and-went': async () => {
        await phone.verify(150);
        const since = Date.now() - phone.connection().openedAt;
        note(`on one connection for ${Math.round(since / 1000)} seconds, with tokens of 15`);
        expect(since, 'longer than its first token lasted').toBeGreaterThan(16_000);
        expect(phone.connection().closedAt).toBeUndefined();
        expect(phone.net.handshakes, 'and never another one').toHaveLength(1);
      },
      'look-at-the-log': lookAtTheLog(phone, 200),
    },
    15,
  );
  expect(phone.net.handshakes).toHaveLength(1);
});
