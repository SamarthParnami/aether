import { execFileSync } from 'node:child_process';

import type { Page } from '@playwright/test';

import { sleep } from './faultProxy.js';
import { expect, numbers, test, upTo } from './fixtures.js';

test('the laptop sleeps and wakes up', async ({ lesson, playwright, browserName }) => {
  test.setTimeout(150_000);
  test.skip(browserName === 'webkit', 'on macOS its pages run outside the process group we stop');
  const ada = await lesson.join('Ada', 'admin');
  // A browser of its own, stopped as a whole: no timer runs and no byte is read, as in a real sleep.
  const laptop = await playwright[browserName].launchServer();
  const pid = laptop.process().pid ?? 0;
  try {
    const browser = await playwright[browserName].connect(laptop.wsEndpoint());
    const tara = await lesson.join('Tara', 'tutor', { browser });
    // He has nothing to save, so only the silence can tell him that his connection is dead.
    const wes = await lesson.join('Wes', 'student', { browser });
    await lesson.verify();
    const longestStop = await tara.watchTimers();
    await tara.write(1, 5);
    await expect.poll(() => tara.results()).toEqual(upTo(5).map(() => 'ok'));
    await tara.write(6, 60, 20);
    await sleep(300);

    process.kill(-pid, 'SIGSTOP');
    for (const { net } of [tara, wes]) net.set('blackhole');
    await ada.write(1, 100, 20);
    await sleep(20_000);
    for (const { net } of [tara, wes]) net.set('pass');
    process.kill(-pid, 'SIGCONT');

    const log = await lesson.verify({ timeout: 60_000 });
    expect(numbers(log, await tara.clientId())).toEqual(upTo(60));
    expect(numbers(log, await ada.clientId())).toEqual(upTo(100));
    expect(await longestStop(), 'the laptop really was asleep').toBeGreaterThan(18_000);
  } finally {
    wake(-pid);
    await laptop.kill();
  }
});

function wake(pid: number): void {
  try {
    process.kill(pid, 'SIGCONT');
  } catch {
    // It has ended.
  }
}

interface Process {
  parent: number;
  /** CPU seconds used so far. */
  used: number;
  command: string;
}

function processes(): Map<number, Process> {
  const ps = execFileSync('ps', ['-axww', '-o', 'pid=,ppid=,time=,command='], { encoding: 'utf8' });
  const all = new Map<number, Process>();
  for (const line of ps.split('\n')) {
    const [, pid, parent, time = '', command = ''] =
      /^\s*(\d+)\s+(\d+)\s+([\d:.-]+)\s+(.*)$/.exec(line) ?? [];
    const used = time.split(/[-:]/).reduce((sum, part) => sum * 60 + Number(part), 0);
    if (pid) all.set(Number(pid), { parent: Number(parent), used, command });
  }
  return all;
}

const PAGE_PROCESS =
  /--type=renderer|WebContent|W(PE|ebKit)WebProcess|-contentproc|\/browser -profile/;

/**
 * The page processes of the browser `root`. On macOS WebKit's belong to the system, so there it is
 * every one that is not in `older`, the processes from before this browser started.
 */
function pagesOf(root: number, older: ReadonlySet<number>): Map<number, number> {
  const all = processes();
  const ours = (pid: number): boolean => {
    if (pid === root) return true;
    const parent = all.get(pid)?.parent ?? 0;
    return parent > 1 && ours(parent);
  };
  const pages = [...all].filter(
    ([pid, { parent, command }]) =>
      !older.has(pid) &&
      PAGE_PROCESS.test(command) &&
      (ours(pid) ||
        (process.platform === 'darwin' &&
          parent === 1 &&
          /ms-playwright.*WebContent/.test(command))),
  );
  return new Map(pages.map(([pid, { used }]) => [pid, used]));
}

/** The process that runs `page`: the one that gets busy when the page does, twice in a row. */
async function processOf(page: Page, root: number, older: ReadonlySet<number>): Promise<number> {
  let found = 0;
  for (let tries = 0; tries < 12; tries++) {
    const before = pagesOf(root, older);
    await page.evaluate(() => {
      for (const end = Date.now() + 3000; Date.now() < end; );
    });
    const busy = [...pagesOf(root, older)].filter(([p, s]) => s - (before.get(p) ?? 0) >= 1.9);
    const only = busy.length === 1 ? (busy[0]?.[0] ?? 0) : 0;
    if (only && only === found) return only;
    found = only;
    if (!only) await sleep(Math.random() * 5000); // another test may be doing the same
  }
  throw new Error('no single busy page process');
}

test('a tab in the background, frozen by the browser', async ({
  lesson,
  playwright,
  browserName,
}) => {
  test.setTimeout(150_000);
  const tara = await lesson.join('Tara', 'tutor');
  // An automated browser never freezes a page itself. Stopping only the page's process comes to the
  // same: the browser and its network go on, but no timer or message handler of the page runs.
  const older = new Set(processes().keys());
  const own = await playwright[browserName].launchServer(); // or others share the process
  let pid = 0;
  try {
    const browser = await playwright[browserName].connect(own.wsEndpoint());
    const sam = await lesson.join('Sam', 'student', { browser });
    await lesson.verify();
    pid = await processOf(sam.page, own.process().pid ?? 0, older);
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
    if (pid) wake(pid);
    await own.kill();
  }
});
