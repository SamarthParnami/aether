import { sleep } from './faultProxy.js';
import { type Client, expect, numbers, test, upTo } from './fixtures.js';

// Everything at once, at random. A failure prints its seed; AETHER_E2E_SEED=… plays the same faults
// again (their timing against the network still varies). AETHER_E2E_CHAOS_S=… goes on for longer.
const HAND = /^(Raise|Lower) hand$/;
const NEXT = /^Next$/;
const PREVIOUS = /^Previous$/;
const SECONDS = Number(process.env.AETHER_E2E_CHAOS_S ?? 30);

test('a class where everything goes wrong at random', async ({ lesson }) => {
  const seed = Number(process.env.AETHER_E2E_SEED ?? Date.now() % 1e9);
  console.log(`seed ${seed}`);
  test.setTimeout(SECONDS * 1000 + 240_000);
  const random = mulberry32(seed);
  const pick = <T>(from: readonly T[]): T => from[Math.floor(random() * from.length)] as T;

  const tara = await lesson.join('Tara', 'tutor');
  const writers = [tara, await lesson.join('Ada', 'admin')];
  const students: Client[] = [];
  for (const name of ['Sam', 'Mia', 'Leo']) students.push(await lesson.join(name, 'student'));
  const everyone = [...writers, ...students];
  await lesson.verify();

  const written = new Map(writers.map((w) => [w, 0]));
  const reloads = new Map(students.map((s) => [s, 0]));
  const heal = new Map<Client, number>(); // when a broken network comes back
  const break_ = (c: Client, fault: () => void): void => {
    fault();
    heal.set(c, Date.now() + 500 + random() * 6000);
  };
  const steps: string[] = [];
  let ready = 0;
  const missed: string[] = [];
  // A button that waits for its last write, or a page that is still joining, is no failure. How often
  // that happens is up to the seed, so ask only that a button which could be pressed took the press.
  const press = async (c: Client, name: RegExp): Promise<void> => {
    const button = c.page.getByRole('button', { name });
    const works = await button.isEnabled({ timeout: 100 }).catch(() => false);
    if (works) ready++;
    await button.click({ timeout: works ? 5000 : 1000 }).catch(() => {
      if (works) missed.push(`${c.name}, ${name}`);
    });
  };
  const faults: Record<string, () => Promise<void> | void> = {
    cut: () => pick(everyone).net.cut(),
    silence: () => {
      const c = pick(everyone);
      break_(c, () => c.net.set('blackhole'));
    },
    refuse: () => {
      const c = pick(everyone);
      break_(c, () => c.net.set('refuse'));
    },
    deaf: () => {
      const c = pick(everyone);
      break_(c, () => c.net.set('deaf'));
    },
    kill: async () => {
      await lesson.server.kill();
      await sleep(random() * 1500);
      await lesson.server.up();
    },
    write: async () => {
      const w = pick(writers);
      const from = (written.get(w) ?? 0) + 1;
      written.set(w, from + 9);
      await w.write(from, from + 9); // at once: spaced out, two bursts would mix
    },
    hand: () => press(pick(students), HAND),
    slide: () => press(pick(writers.slice(0, 1)), pick([NEXT, PREVIOUS])),
    reload: async () => {
      const s = pick(students);
      // Whoever reloads with an unsaved write is warned, and loses it. That is another test.
      if ((await s.page.getByTestId('saving').count()) > 0) return;
      s.net.set('pass');
      heal.delete(s);
      reloads.set(s, (reloads.get(s) ?? 0) + 1);
      await s.page.reload();
    },
  };
  const often = ['write', 'write', 'write', 'hand', 'hand', 'slide', 'cut'];
  const names = [...often, ...Object.keys(faults)];

  try {
    for (const end = Date.now() + SECONDS * 1000; Date.now() < end; await sleep(random() * 500)) {
      for (const [c, at] of heal) if (Date.now() > at && heal.delete(c)) c.net.set('pass');
      const name = pick(names);
      steps.push(name);
      await faults[name]?.();
    }
    for (const c of everyone) c.net.set('pass');
    await lesson.verify({ reloads, timeout: 100_000 });
    expect(ready, 'some buttons could be pressed').toBeGreaterThan(0);
    expect(missed, 'and each of those worked').toEqual([]);

    // And everyone can still write, and hear of it.
    for (const s of students) await s.page.getByRole('button', { name: HAND }).click();
    const next = tara.page.getByRole('button', { name: NEXT });
    const previous = tara.page.getByRole('button', { name: PREVIOUS });
    // On the last slide only Previous can be pressed, on the first only Next; after either, both can.
    const both = (await next.isEnabled()) ? [next, previous] : [previous, next];
    for (const button of both) await button.click({ timeout: 15_000 });
    for (const w of writers) {
      const n = (written.get(w) ?? 0) + 1;
      written.set(w, n);
      await w.write(n, n);
    }
    const log = await lesson.verify({ reloads, timeout: 60_000 });
    for (const w of writers) {
      expect(numbers(log, await w.clientId()), `${w.name}'s writes`).toEqual(
        upTo(written.get(w) ?? 0),
      );
      expect(await w.failed()).toEqual([]);
    }
  } catch (e) {
    throw new Error(`seed ${seed}: ${steps.join(' ')}`, { cause: e });
  }
});

/** A small seeded random generator. */
function mulberry32(a: number): () => number {
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
