import { type Client, expect, test } from './fixtures.js';

// Whoever loses the connection before they have seen a single event starts over from a snapshot. It
// may already hold their write, and then no event will ever confirm it.
test.use({ brandNew: true });

async function pageTwice(tara: Client, sam: Client, lose?: () => Promise<void>): Promise<void> {
  const next = tara.page.getByRole('button', { name: 'Next' });
  tara.net.set('deaf');
  await next.click();
  await expect(sam.page.getByTestId('slide')).toHaveAttribute('data-index', '1');
  await expect(tara.root()).toHaveAttribute('data-seq', '0'); // she has not heard of it
  await expect(tara.page.getByTestId('saving')).toBeVisible();

  await lose?.();
  tara.net.set('pass');
  tara.net.cut();
  await expect(tara.page.getByTestId('saving')).toHaveCount(0);
  await next.click();
  for (const { page, root, loadCount } of [tara, sam]) {
    await expect(page.getByTestId('slide')).toHaveAttribute('data-index', '2');
    await expect(root()).toHaveAttribute('data-seq', '2'); // two writes, neither repeated
    await expect(page.getByTestId('saving')).toHaveCount(0);
    await expect(page.getByRole('alert')).toHaveCount(0);
    expect(await loadCount()).toBe(1);
  }
}

test('the connection drops before the first write is confirmed', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await expect(sam.root()).toHaveAttribute('data-status', 'live');
  await pageTwice(tara, sam);
});

test('the server is killed before the first write is confirmed', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await expect(sam.root()).toHaveAttribute('data-status', 'live');
  await pageTwice(tara, sam, async () => {
    await lesson.server.kill();
    await lesson.server.up();
  });
});
