import { sleep } from './faultProxy.js';
import { expect, test } from './fixtures.js';

// Minutes long, so only on request: AETHER_E2E_PRESENCE=1
for (const { presence, gone } of [
  { presence: 30, gone: 100 },
  { presence: 60, gone: 190 },
])
  test(`announcing every ${presence}s: someone who vanishes is gone after ${gone}s`, async ({
    lesson,
  }) => {
    test.skip(!process.env.AETHER_E2E_PRESENCE, 'takes minutes');
    test.setTimeout(500_000);
    const tara = await lesson.join('Tara', 'tutor', { presence });
    await lesson.join('Ada', 'admin', { presence });
    const sam = await lesson.join('Sam', 'student', { presence });
    const people = tara.page.getByTestId('people');
    await expect(people).toContainText('Sam');
    await sleep(presence * 1500); // past the greetings, so he is judged by an ordinary beat

    sam.net.set('blackhole'); // no goodbye, and the server does not notice for a while either
    const lost = Date.now();
    await expect(people).not.toContainText('Sam', { timeout: (gone + 30) * 1000 });
    const after = (Date.now() - lost) / 1000;
    console.log(`every ${presence}s: gone after ${after.toFixed(0)}s`);
    // His last word came up to 1.2 intervals before we cut him off; the check runs every 5s.
    expect(after).toBeGreaterThan(gone - presence * 1.2 - 2);
    expect(after).toBeLessThan(gone + 8);
    await expect(people).toContainText('Ada');

    sam.net.set('pass');
    await expect(people, 'and back').toContainText('Sam', { timeout: 90_000 });
    await lesson.verify({ timeout: 40_000 });
  });
