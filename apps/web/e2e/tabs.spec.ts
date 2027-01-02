import { sleep } from './faultProxy.js';
import { expect, numbers, test, upTo } from './fixtures.js';

test('a page reload in mid-class', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await tara.write(1, 100, 30);
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  await expect(sam.page.getByRole('button', { name: 'Lower hand' })).toBeVisible();
  await sam.page.reload();
  await expect(sam.page.getByRole('button', { name: 'Lower hand' })).toBeVisible(); // no sign-in again
  const log = await lesson.verify({ reloads: new Map([[sam, 1]]) });
  expect(numbers(log, await tara.clientId())).toEqual(upTo(100));
});

test('a reload warns while a write is not saved yet', async ({ lesson }) => {
  const sam = await lesson.join('Sam', 'student');
  await lesson.verify();
  sam.net.set('refuse');
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  await expect(sam.page.getByTestId('saving')).toBeVisible();
  const asked = sam.page.waitForEvent('dialog');
  sam.page.once('dialog', (d) => void d.dismiss());
  void sam.page.reload().catch(() => undefined);
  expect((await asked).type()).toBe('beforeunload');
  sam.net.set('pass');
  const log = await lesson.verify(); // they stayed, and nothing was lost
  expect(log).toHaveLength(1);
});

test('the same person in two tabs', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const one = await lesson.join('Sam', 'student');
  const two = await lesson.join('Sam', 'student', { tabOf: one });
  await expect(tara.page.getByRole('heading', { name: 'In class (2)' })).toBeVisible();
  await lesson.verify();
  expect(await one.clientId()).not.toBe(await two.clientId());

  await one.page.getByRole('button', { name: 'Raise hand' }).click();
  await two.page.getByRole('button', { name: 'Lower hand' }).click(); // the other tab knows
  await one.page.getByRole('button', { name: 'Raise hand' }).click();
  await two.page.getByRole('button', { name: 'Lower hand' }).click();
  await expect(one.page.getByRole('button', { name: 'Raise hand' })).toBeVisible();
  const log = await lesson.verify();
  expect(log).toHaveLength(4);

  await sleep(3500); // everyone has greeted the newcomers, so nobody speaks up again for a while
  await two.page.getByRole('button', { name: 'Leave' }).click();
  lesson.clients.splice(lesson.clients.indexOf(two), 1);
  await sleep(1000);
  await expect(tara.page.getByRole('heading', { name: 'In class (2)' })).toBeVisible({
    timeout: 1000,
  });
  await lesson.verify();

  await one.page.getByRole('button', { name: 'Leave' }).click();
  lesson.clients.splice(lesson.clients.indexOf(one), 1);
  await expect(tara.page.getByRole('heading', { name: 'In class (1)' })).toBeVisible();
});
