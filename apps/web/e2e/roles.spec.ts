import { type Client, expect, test } from './fixtures.js';

const slideOf = (c: Client) => expect(c.page.getByTestId('slide'));
const person = (c: Client, id: string) => c.page.locator(`[data-testid=people] [data-id=${id}]`);

test('an admin holds a slide and a mute; both outlive a crash and a reload', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  const ada = await lesson.join('Ada', 'admin');
  const everyone = [tara, sam, ada];
  await tara.page.getByRole('button', { name: 'Next' }).click();
  for (const c of everyone) await slideOf(c).toHaveAttribute('data-index', '1');

  const hold = ada.page.getByRole('combobox');
  await hold.selectOption('4');
  await person(ada, 'sam').getByRole('button').click();
  for (const c of everyone) {
    await slideOf(c).toHaveAttribute('data-index', '4');
    await expect(c.page.getByText('Held by an admin')).toBeVisible();
    await expect(person(c, 'sam')).toHaveAttribute('data-muted', 'true');
  }
  await expect(person(tara, 'sam').getByRole('button')).toBeDisabled();
  await tara.page.getByRole('button', { name: 'Next' }).click(); // moves only her own place
  await expect(tara.page.getByText('Your slide (3) shows')).toBeVisible();

  await lesson.server.kill();
  await lesson.server.up();
  await sam.page.reload(); // he comes back to a snapshot, the others to what they had
  const reloads = new Map([[sam, 1]]);
  await lesson.verify({ reloads });
  for (const c of everyone) {
    await slideOf(c).toHaveAttribute('data-index', '4');
    await expect(person(c, 'sam')).toHaveAttribute('data-muted', 'true');
  }

  await hold.selectOption('');
  await person(ada, 'sam').getByRole('button').click();
  for (const c of everyone) {
    await slideOf(c).toHaveAttribute('data-index', '2');
    await expect(person(c, 'sam')).toHaveAttribute('data-muted', 'false');
  }
  expect(await lesson.verify({ reloads })).toHaveLength(6);
});

test('a tutor lowers a hand, and their pointer shows on every screen', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  await tara.page.getByRole('button', { name: 'Lower Sam’s hand' }).click();
  await expect(sam.page.getByRole('button', { name: 'Raise hand' })).toBeVisible();

  const point = async (x: number): Promise<void> => {
    const box = await tara.page.getByTestId('slide').boundingBox();
    if (!box) throw new Error('no slide');
    await tara.page.mouse.move(box.x + box.width * x, box.y + box.height / 2);
  };
  const pointer = sam.page.getByTestId('pointer');
  const left = () => pointer.evaluate((e) => Math.round(parseFloat(e.style.left)));
  await point(0.25);
  await expect(pointer).toHaveText('Tara');
  await expect.poll(left).toBe(25);
  await point(0.75);
  await expect.poll(left).toBe(75);
  await tara.page.mouse.move(0, 0);
  await expect(pointer).toHaveCount(0);

  expect(await lesson.verify()).toHaveLength(2); // a pointer is never written to the log
});
