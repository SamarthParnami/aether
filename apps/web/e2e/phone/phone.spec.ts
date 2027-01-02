import { effectiveSlide, type Event } from '@aether-rt/protocol';

import { sleep, wasGivenUp } from '../faultProxy.js';
import { event, expect, note, OS, type Phone, slideSet, test } from './fixtures.js';

// The sample app on React Native, in the Android emulator or the iOS simulator, against the real server.
// The flows are in examples/phone/flows.

// A simulator on GitHub's Macs is slow, above all in its first minutes.
test.beforeEach(() => test.setTimeout(OS === 'ios' ? 1_200_000 : 300_000));

/**
 * Everyone's first step: the phone is in, and this is how it got there. With one dial, unless that took too long:
 * after 10 seconds, the token included, the SDK tries again, and on a busy machine it has had to.
 */
const joined = (phone: Phone) => async (): Promise<void> => {
  const { handshakes, firstAt = 0 } = phone.net;
  phone.entered = handshakes.length;
  const again = handshakes.slice(1).map(({ openedAt }) => openedAt - firstAt);
  if (again.length > 0) note(`it dialled again, ${again.join(' and ')} ms after it had begun`);
  expect(again.length, 'the dials after the first').toBeLessThanOrEqual(2);
  // The proxy may see the beginning late, so not quite 10 seconds.
  for (const ms of again) expect(ms, 'the first dial got its time').toBeGreaterThan(5000);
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
  expect(phone.net.handshakes, 'and never another one').toHaveLength(phone.entered);
});

/**
 * The way back on screen. Until the phone has brought the app back, the time is the machine's, and a busy one
 * has taken 43 seconds. From then on it is the SDK's.
 */
class Return {
  private asked = 0;
  private there = 0;

  constructor(private readonly phone: Phone) {}

  ask(): void {
    this.asked = Date.now();
  }

  /** The step right after `launchApp`. */
  readonly returned = (): Promise<void> => Promise.resolve(void (this.there = Date.now()));

  /**
   * Once it is live. Says whether the machine was slow: then the app was away for longer than the test meant.
   * The server may have given up on it, and it may have hung up, so there can be one more connection.
   */
  wasSlow(): boolean {
    const took = this.there - this.asked;
    const dialled = this.phone.connection().openedAt - this.there;
    note(
      dialled < -took
        ? `the app was back after ${took} ms, on the connection that it had`
        : `the app was back after ${took} ms, and dialled ${dialled} ms after that`,
    );
    expect(dialled, 'it connects at once when it is back, in ms').toBeLessThan(10_000);
    return took > 20_000;
  }
}

/**
 * Back on screen, the phone is still on its `nth` connection. iOS stops an app that plays no audio as soon
 * as it leaves the screen, and may take its connection away: there, one new one will do. After a longer time
 * away the server may have given up on it, and on a busy machine the first dial can run out of time.
 */
const backOnConnection = async (
  phone: Phone,
  nth: number,
  { back, stays }: { back: Return; stays: boolean },
): Promise<void> => {
  const slow = back.wasSlow();
  await sleep(4000); // it asks the server, and would replace a dead connection after 3 seconds
  if (!slow || stays) expect(phone.goodbyes, 'the app itself did not hang up').toBe(0);
  const { length } = phone.net.handshakes;
  const most = slow || (OS === 'ios' && stays) ? nth + 2 : OS === 'ios' ? nth + 1 : nth;
  expect(length, 'the connections so far').toBeLessThanOrEqual(most);
  if (length > nth) note('its connection was gone; the app was back on a new one by itself');
  expect(phone.connection().closedAt).toBeUndefined();
};

test('the background: a moment, and longer than 30 seconds', async ({ phone }) => {
  const back = new Return(phone);
  let before = 0;
  let atReturn = 0; // more than before if the server had given up on it, and it dialled
  await phone.run('background', {
    joined: joined(phone),
    'a-moment': async () => {
      await sleep(5000);
      back.ask();
    },
    returned: back.returned,
    'same-connection': () => backOnConnection(phone, phone.entered, { back, stays: false }),
    away: async () => {
      const since = Date.now();
      before = phone.net.handshakes.length;
      const goodbyes = phone.goodbyes;
      const had = phone.connection();
      const writing = phone.ola.write(1, 38, 1000);
      await sleep(25_000);
      if (!wasGivenUp(had))
        expect(phone.connection().closedAt, 'still there after 25 seconds').toBeUndefined();
      await phone.ola.room.commit(slideSet(8));
      await writing;
      const { closedAt } = phone.connection();
      if (closedAt === undefined) {
        note(
          'it was still connected after 38 seconds: the system stopped the app before it could hang up',
        );
        expect(OS, 'only iOS stops the whole app').toBe('ios');
        expect(phone.goodbyes, 'nor did it hang up and come back').toBe(goodbyes);
        return;
      }
      if (wasGivenUp(had)) {
        // iOS stops it, or gives it hardly any time on a busy machine: then it does not answer the server.
        const silent = (((had.droppedAt ?? 0) - had.heardAt) / 1000).toFixed(1);
        note(`the server heard nothing of it for ${silent} s and gave up on it`);
        expect(OS, 'only iOS keeps an app from answering').toBe('ios');
        return; // there is a goodbye only if it had dialled again, and was in, by the time it hung up
      }
      note(`it hung up after ${((closedAt - since) / 1000).toFixed(1)} s in the background`);
      // Counted from when the flow says so, a second or two after the app went.
      expect(closedAt - since).toBeGreaterThan(26_000);
      expect(closedAt - since).toBeLessThan(34_000);
      expect(phone.here, 'and said goodbye').toBe(false);
      // That was its last connection, so it did not come back by itself. But iOS may take the connection away
      // from an app in the background. If it may run again before it is time to hang up, it makes one more.
      const { handshakes } = phone.net;
      if (OS === 'ios' && handshakes.length === before + 1)
        note('its connection was gone, and it came back once before it hung up');
      else expect(handshakes, 'on the connection that it had all along').toHaveLength(before);
      expect(phone.goodbyes, 'it hung up once').toBe(goodbyes + 1);
      before = handshakes.length;
    },
    returning: () => {
      atReturn = phone.net.handshakes.length;
      back.ask();
      return Promise.resolve();
    },
    back: async () => {
      const most = back.wasSlow() ? atReturn + 2 : atReturn + 1;
      const { length } = phone.net.handshakes;
      // One when the server had given up on it, and one more if a busy machine lets that run out of time.
      expect(atReturn - before, 'dials while away').toBeLessThanOrEqual(OS === 'ios' ? 2 : 0);
      expect(length, 'a new connection').toBeGreaterThan(before);
      expect(length, 'and only one').toBeLessThanOrEqual(most);
      await expect.poll(() => phone.here).toBe(true);
    },
    'look-at-the-log': lookAtTheLog(phone, 100),
  });
});

test('the background, told to stay, as an app does while class audio plays', async ({ phone }) => {
  const back = new Return(phone);
  await phone.run('audio', {
    joined: joined(phone),
    away: async () => {
      await phone.ola.write(1, 38, 1000);
      await phone.ola.room.commit(slideSet(8));
      if (wasGivenUp(phone.connection()))
        expect(OS, 'only iOS keeps an app from answering').toBe('ios');
      else expect(phone.connection().closedAt, 'it did not hang up').toBeUndefined();
      expect(phone.here, 'nor say goodbye').toBe(true);
      back.ask();
    },
    returned: back.returned,
    'same-connection': () => backOnConnection(phone, phone.entered, { back, stays: true }),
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
    refuse: async () => {
      const { accepted } = phone.net;
      phone.net.set('refuse');
      await expect
        .poll(() => phone.net.accepted, { message: 'it notices, and tries again', timeout: 10_000 })
        .toBeGreaterThan(accepted);
    },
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
  // Cut twice, refused, silent.
  expect(phone.net.handshakes.length).toBeGreaterThanOrEqual(phone.entered + 4);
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
        expect(phone.net.handshakes, 'and never another one').toHaveLength(phone.entered);
      },
      'look-at-the-log': lookAtTheLog(phone, 200),
    },
    15,
  );
  expect(phone.net.handshakes, 'and never another one').toHaveLength(phone.entered);
});
