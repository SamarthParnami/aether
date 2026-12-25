import { expect, test } from './fixtures.js';

test('a teacher can page through the slides with the keyboard alone', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await lesson.verify();
  tara.net.shape({ latencyMs: [50, 80], bytesPerSecond: 1e6, stallChance: 0, stallMs: 0 });
  await tara.page.getByRole('button', { name: 'Next' }).focus();
  for (let slide = 1; slide <= 3; slide++) {
    await tara.page.keyboard.press('Enter');
    await expect(sam.page.getByTestId('slide')).toHaveAttribute('data-index', String(slide));
    await expect(tara.page.getByRole('button', { name: 'Next' })).toBeEnabled();
  }
  await lesson.verify();
});
