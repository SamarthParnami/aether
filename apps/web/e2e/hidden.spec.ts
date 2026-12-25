import { chromium } from '@playwright/test';

import { sleep } from './faultProxy.js';
import { Client, COUNT_LOADS, expect, numbers, test, upTo } from './fixtures.js';
import { PlainChrome } from './plainChrome.js';

// Chrome slows the timers of a hidden tab to one a second, and after five minutes to one a minute.
// AETHER_E2E_HIDDEN_S=420 reaches the second stage. Two minutes is longer than anyone may be silent
// (100 s) before the others take him for gone.
const HIDDEN_MS = Number(process.env.AETHER_E2E_HIDDEN_S ?? 120) * 1000;

test('a hidden tab follows the class, through a server crash too', async ({ lesson }) => {
  test.setTimeout(HIDDEN_MS + 180_000);
  const tara = await lesson.join('Tara', 'tutor');
  const { net, url } = await lesson.invite('Sam', 'student');
  const chrome = await PlainChrome.start();
  try {
    const tab = await chrome.open(url, COUNT_LOADS);
    const read = <T>(js: string): Promise<T> => chrome.eval<T>(tab, js);
    const seq = (): Promise<string> =>
      read("document.querySelector('[data-seq]')?.getAttribute('data-seq') ?? ''");
    const JOIN = "[...document.querySelectorAll('button')].find((b) => b.textContent === 'Join')";
    await expect.poll(() => read<boolean>(`!!${JOIN}`)).toBe(true);
    await read(`${JOIN}.click()`);
    const people = tara.page.getByTestId('people');
    await expect(people).toContainText('Sam');

    await read(`window.gaps = []; window.last = Date.now();
      setInterval(() => { gaps.push(Date.now() - last); last = Date.now(); }, 100); 0`);
    await chrome.show(await chrome.open('about:blank'));
    await expect.poll(() => read('document.visibilityState')).toBe('hidden');

    await tara.write(1, 50, HIDDEN_MS / 50);
    for (const until = Date.now() + HIDDEN_MS; Date.now() < until; await sleep(1000))
      await expect(people, 'Sam is never taken for gone').toContainText('Sam', { timeout: 100 });
    await expect.poll(seq, 'he is up to date, still hidden').toBe('51');

    // Nothing but his own slowed-down timers can bring him back now.
    await lesson.server.kill();
    await lesson.server.up();
    await tara.write(51, 60);
    await expect.poll(seq, { timeout: 150_000 }).toBe('61');
    expect(await read('document.visibilityState')).toBe('hidden');
    const slowest = Math.max(...(await read<number[]>('gaps')));
    expect(slowest, 'the timers really were slow').toBeGreaterThan(
      HIDDEN_MS > 330_000 ? 50_000 : 800,
    );

    await chrome.show(tab);
    const browser = await chromium.connectOverCDP(chrome.endpoint);
    const page = browser
      .contexts()[0]
      ?.pages()
      .find((p) => p.url() === url);
    if (!page) throw new Error('lost the tab');
    lesson.clients.push(new Client('Sam', 'student', page, net));
    const log = await lesson.verify();
    expect(numbers(log, await tara.clientId())).toEqual(upTo(60));
  } finally {
    await chrome.stop();
  }
});
