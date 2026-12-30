import { sleep } from './faultProxy.js';
import { expect, numbers, test, upTo } from './fixtures.js';

const OFFLINE_MS = Number(process.env.AETHER_E2E_OFFLINE_S ?? 40) * 1000;

test('a long time offline, then back: both sides wrote meanwhile', async ({ lesson }) => {
  test.setTimeout(OFFLINE_MS + 90_000);
  const tara = await lesson.join('Tara', 'tutor');
  const ada = await lesson.join('Ada', 'admin');
  const sam = await lesson.join('Sam', 'student');
  const wes = await lesson.join('Wes', 'student'); // only watches, so only silence can tell him
  await lesson.verify();

  // The wifi dies silently: nothing tells the browser. AETHER_E2E_OFFLINE_S=600 makes it long.
  tara.net.set('blackhole');
  wes.net.set('blackhole');
  sam.net.set('refuse');
  await tara.write(1, 20);
  await ada.write(1, 200, 20);
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  await expect(sam.page.getByTestId('saving')).toBeVisible();
  await sleep(OFFLINE_MS);
  expect(await tara.status()).toBe('reconnecting');
  expect(await sam.status()).toBe('reconnecting');
  expect(await tara.results()).toEqual(upTo(20).map(() => 'pending'));

  tara.net.set('pass');
  wes.net.set('pass');
  sam.net.set('pass');
  const log = await lesson.verify({ timeout: 60_000 }); // quiet links are checked every 30s
  expect(numbers(log, await tara.clientId())).toEqual(upTo(20));
  expect(numbers(log, await ada.clientId())).toEqual(upTo(200));
  expect(await tara.results()).toEqual(upTo(20).map(() => 'ok'));
  await expect(ada.page.getByTestId('hands')).toContainText('Sam');
});

test('very slow and lossy internet', async ({ lesson }) => {
  test.setTimeout(240_000);
  const tara = await lesson.join('Tara', 'tutor');
  const ada = await lesson.join('Ada', 'admin');
  await lesson.verify();
  const bad = {
    latencyMs: [150, 600] as [number, number],
    bytesPerSecond: 20_000,
    stallChance: 0.08,
    stallMs: 4000,
  };
  tara.net.shape(bad);
  ada.net.shape(bad);

  await tara.write(1, 20, 300);
  await ada.write(1, 20, 300);
  for (let i = 0; i < 6; i++) {
    await sleep(2500);
    (i % 2 ? tara : ada).net.cut(); // and it drops altogether now and then
  }
  const log = await lesson.verify({ timeout: 120_000 });
  expect(numbers(log, await tara.clientId())).toEqual(upTo(20));
  expect(numbers(log, await ada.clientId())).toEqual(upTo(20));
});

test('the tutor drops out and returns; the class goes on', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await lesson.verify();
  await tara.page.getByRole('button', { name: 'Next' }).click();
  await expect(sam.page.getByTestId('slide')).toHaveAttribute('data-index', '1');
  await tara.page.locator('[data-id=sam]').getByRole('button', { name: 'Mute' }).click();
  await expect(sam.page.getByTestId('my-mic')).toHaveText('You’re muted');

  await lesson.crash(tara);
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  await lesson.verify(); // the slide and the mute outlive the tutor

  const back = await lesson.join('Tara', 'tutor');
  await expect(back.page.getByTestId('slide')).toHaveAttribute('data-index', '1');
  await expect(back.page.getByTestId('hands')).toContainText('Sam');
  await back.page.getByTestId('hands').getByRole('button', { name: 'Lower' }).click();
  await back.page.getByRole('button', { name: 'Next' }).click();
  await expect(sam.page.getByRole('button', { name: 'Raise hand' })).toBeVisible();
  await expect(sam.page.getByTestId('slide')).toHaveAttribute('data-index', '2');
  await lesson.verify();
});
