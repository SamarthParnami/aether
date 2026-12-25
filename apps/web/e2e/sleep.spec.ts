import { chromium } from '@playwright/test';

import { sleep } from './faultProxy.js';
import { expect, numbers, test, upTo } from './fixtures.js';

test('the laptop sleeps and wakes up', async ({ lesson, playwright, browserName }) => {
  test.skip(browserName === 'webkit', 'on macOS its pages run outside the process group we stop');
  const ada = await lesson.join('Ada', 'admin');
  // A browser of its own, stopped as a whole: no timer runs and no byte is read, as in a real sleep.
  const laptop = await playwright[browserName].launchServer();
  const pid = laptop.process().pid ?? 0;
  try {
    const browser = await playwright[browserName].connect(laptop.wsEndpoint());
    const tara = await lesson.join('Tara', 'tutor', { browser });
    await lesson.verify();
    const longestStop = await tara.watchTimers();
    await tara.write(1, 5);
    await expect.poll(() => tara.results()).toEqual(upTo(5).map(() => 'ok'));
    await tara.write(6, 60, 20);
    await sleep(300);

    process.kill(-pid, 'SIGSTOP');
    tara.net.set('blackhole');
    await ada.write(1, 100, 20);
    await sleep(20_000);
    tara.net.set('pass');
    process.kill(-pid, 'SIGCONT');

    const log = await lesson.verify({ timeout: 40_000 });
    expect(numbers(log, await tara.clientId())).toEqual(upTo(60));
    expect(numbers(log, await ada.clientId())).toEqual(upTo(100));
    expect(await longestStop(), 'the laptop really was asleep').toBeGreaterThan(18_000);
  } finally {
    process.kill(-pid, 'SIGCONT');
    await laptop.kill();
  }
});

test('a tab in the background, frozen by the browser', async ({ lesson, browserName }) => {
  test.skip(browserName !== 'chromium', 'only Chromium tells which process runs the page');
  const tara = await lesson.join('Tara', 'tutor');
  // An automated Chrome never freezes a page itself. Stopping only the page's process comes to the
  // same: the browser and its network go on, but no timer or message handler of the page runs.
  const server = await chromium.launchServer();
  let pages: number[] = [];
  const signal = (name: 'SIGSTOP' | 'SIGCONT'): void => pages.forEach((p) => process.kill(p, name));
  try {
    const browser = await chromium.connect(server.wsEndpoint());
    const sam = await lesson.join('Sam', 'student', { browser });
    await lesson.verify();
    const longestStop = await sam.watchTimers();
    const cdp = await browser.newBrowserCDPSession();
    const { processInfo } = await cdp.send('SystemInfo.getProcessInfo');
    pages = processInfo.filter((p) => p.type === 'renderer').map((p) => p.id);

    signal('SIGSTOP');
    await tara.write(1, 100, 20);
    await sleep(3000);
    sam.net.cut(); // the browser may drop a frozen tab's connection, so it misses the rest
    await tara.write(101, 200, 20);
    await sleep(7000);
    signal('SIGCONT');

    const log = await lesson.verify();
    expect(numbers(log, await tara.clientId())).toEqual(upTo(200));
    expect(await longestStop(), 'the tab really was frozen').toBeGreaterThan(8000);
  } finally {
    signal('SIGCONT');
    await server.kill();
  }
});
