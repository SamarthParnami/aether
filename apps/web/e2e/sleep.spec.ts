import { execFileSync } from 'node:child_process';

import type { Page } from '@playwright/test';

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

/** CPU seconds used so far by each page process of Playwright's browsers. */
function pageProcesses(): Map<number, number> {
  const ps = execFileSync('ps', ['-axww', '-o', 'pid=,time=,command='], { encoding: 'utf8' });
  const used = new Map<number, number>();
  for (const line of ps.split('\n')) {
    const [, pid, time, command] = /^\s*(\d+)\s+([\d:.-]+)\s+(.*)$/.exec(line) ?? [];
    if (!command?.includes('ms-playwright') || !PAGE_PROCESS.test(command)) continue;
    used.set(
      Number(pid),
      (time ?? '').split(/[-:]/).reduce((sum, part) => sum * 60 + Number(part), 0),
    );
  }
  return used;
}
const PAGE_PROCESS = /--type=renderer|WebContent|WebKitWebProcess|-contentproc|\/browser -profile/;

/** The process that runs `page`: the one that gets busy when the page does. */
async function processOf(page: Page): Promise<number> {
  for (let tries = 0; tries < 10; tries++) {
    const before = pageProcesses();
    await page.evaluate(() => {
      for (const end = Date.now() + 3000; Date.now() < end; );
    });
    const busy = [...pageProcesses()].filter(([pid, s]) => s - (before.get(pid) ?? 0) >= 1.9);
    if (busy.length === 1 && busy[0]) return busy[0][0];
    await sleep(Math.random() * 5000); // another test was looking for its own page just then
  }
  throw new Error('no single busy page process');
}

test('a tab in the background, frozen by the browser', async ({
  lesson,
  playwright,
  browserName,
}) => {
  const tara = await lesson.join('Tara', 'tutor');
  // An automated browser never freezes a page itself. Stopping only the page's process comes to the
  // same: the browser and its network go on, but no timer or message handler of the page runs.
  const browser = await playwright[browserName].launch(); // or others share the process
  let pid = 0;
  try {
    const sam = await lesson.join('Sam', 'student', { browser });
    await lesson.verify();
    pid = await processOf(sam.page);
    const longestStop = await sam.watchTimers();

    process.kill(pid, 'SIGSTOP');
    await tara.write(1, 100, 20);
    await sleep(3000);
    sam.net.cut(); // the browser may drop a frozen tab's connection, so it misses the rest
    await tara.write(101, 200, 20);
    await sleep(7000);
    process.kill(pid, 'SIGCONT');

    const log = await lesson.verify();
    expect(numbers(log, await tara.clientId())).toEqual(upTo(200));
    expect(await longestStop(), 'the tab really was frozen').toBeGreaterThan(8000);
  } finally {
    if (pid) process.kill(pid, 'SIGCONT');
    await browser.close();
  }
});
