import { sleep } from './faultProxy.js';
import { expect, numbers, test, upTo } from './fixtures.js';

test('the server is killed during writes, again and again', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const ada = await lesson.join('Ada', 'admin');
  const sam = await lesson.join('Sam', 'student');
  await lesson.verify();

  await tara.write(1, 300, 25);
  await ada.write(1, 300, 25);
  for (let i = 0; i < 4; i++) {
    await sleep(700 + Math.random() * 600);
    await lesson.server.kill();
    if (i === 1) await sam.page.getByRole('button', { name: 'Raise hand' }).click();
    await sleep(Math.random() * 1500);
    await lesson.server.up();
  }
  const log = await lesson.verify({ timeout: 45_000 });
  expect(numbers(log, await tara.clientId())).toEqual(upTo(300));
  expect(numbers(log, await ada.clientId())).toEqual(upTo(300));
  expect(await tara.results()).toEqual(upTo(300).map(() => 'ok'));
  await expect(tara.page.getByTestId('hands')).toContainText('Sam');
});

test('the token is replaced in mid-class, several times, on the same connection', async ({
  lesson,
}) => {
  const tara = await lesson.join('Tara', 'tutor', { ttl: 12 });
  const sam = await lesson.join('Sam', 'student');
  await lesson.verify();
  let sockets = 0;
  let tokens = 0;
  tara.page.on('websocket', () => sockets++);
  tara.page.on('request', (r) => void (r.url().endsWith('/v1/dev/mint') && tokens++));
  await tara.write(1, 160, 100);
  await sleep(38_000); // three lives of a token, and the writes go on through the first
  expect(tokens, 'each new one comes before the old one ends').toBeGreaterThanOrEqual(3);
  expect(sockets, 'nobody was dropped').toBe(0);
  expect(await tara.results()).toEqual(upTo(160).map(() => 'ok'));
  const log = await lesson.verify();
  expect(numbers(log, await tara.clientId())).toEqual(upTo(160));
  expect(await sam.status()).toBe('live');
});

test('many people join at once, and again after a crash', async ({ lesson }) => {
  test.setTimeout(180_000);
  const count = Number(process.env.AETHER_E2E_CROWD ?? 25);
  const tara = await lesson.join('Tara', 'tutor');
  await tara.write(1, 60, 100);
  const students = await Promise.all(upTo(count).map((n) => lesson.join(`S${n}`, 'student')));
  const everyone = async (): Promise<void> => {
    for (const c of lesson.clients)
      await expect(c.page.getByRole('heading', { name: `In class (${count + 1})` })).toBeVisible();
  };
  await everyone();
  await Promise.all(
    students.map((s) => s.page.getByRole('button', { name: 'Raise hand' }).click()),
  );
  const log = await lesson.verify({ timeout: 30_000 });
  expect(numbers(log, await tara.clientId())).toEqual(upTo(60));

  await lesson.server.kill();
  await lesson.server.up();
  await lesson.verify({ timeout: 30_000 });
  await everyone();
});

test('someone tries what they have no permission for', async ({ lesson }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const sam = await lesson.join('Sam', 'student');
  await tara.page.getByRole('button', { name: 'Next' }).click();
  await expect(sam.page.getByTestId('slide')).toHaveAttribute('data-index', '1');
  const attempt = (page: typeof sam.page, kind: unknown): Promise<string> =>
    page.evaluate(
      (k) =>
        (window as unknown as { aether: { commit: (e: unknown) => Promise<void> } }).aether
          .commit({ kind: k })
          .then(
            () => 'allowed',
            (e: Error) => e.message,
          ),
      kind,
    );

  // The page offers a student no such buttons, so go around it.
  for (const kind of [
    { case: 'slideSet', value: { deckId: 'x', slideIndex: 5 } },
    { case: 'muteSet', value: { participantId: 'tara', muted: true } },
    { case: 'handRaise', value: { participantId: 'tara', raised: true } },
    { case: 'adminOverride', value: { action: { case: 'slide', value: { slideIndex: 5 } } } },
  ])
    expect(await attempt(sam.page, kind), kind.case).toContain('PERMISSION_DENIED');
  expect(
    await attempt(tara.page, {
      case: 'adminOverride',
      value: { action: { case: 'slide', value: { slideIndex: 5 } } },
    }),
  ).toContain('PERMISSION_DENIED');

  // A refusal blocks nothing after it.
  await sam.page.getByRole('button', { name: 'Raise hand' }).click();
  const log = await lesson.verify({ refused: true });
  expect(log.map((e) => e.body?.kind.case)).toEqual(['slideSet', 'handRaise']);
});

test('someone opens a class they are not in', async ({ lesson, browser }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const page = await browser.newPage();
  await page.route('**/v1/dev/mint', (route) =>
    route.continue({
      postData: JSON.stringify({ ...(route.request().postDataJSON() as object), rooms: ['else'] }),
    }),
  );
  await page.goto(`http://127.0.0.1:${tara.net.port}/?room=${lesson.room}&name=Eve&role=tutor`);
  await page.getByRole('button', { name: 'Join' }).click();
  await expect(page.getByText('Your account has no access to it.')).toBeVisible();
  await page.close();
  await lesson.verify();
});

test('a class name with spaces opens the same class for everyone', async ({ lesson, browser }) => {
  const tara = await lesson.join('Tara', 'tutor');
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${tara.net.port}/`);
  await page.getByLabel('Your name').fill('Sam');
  await page.getByLabel('Class', { exact: true }).fill(` ${lesson.room.replaceAll('-', ' ')} `);
  await page.getByRole('button', { name: 'Join' }).click();
  await expect(page.locator('[data-status]')).toHaveAttribute('data-status', 'live');
  await expect(tara.page.getByRole('heading', { name: 'In class (2)' })).toBeVisible();
  await page.close();
  await lesson.verify();
});
