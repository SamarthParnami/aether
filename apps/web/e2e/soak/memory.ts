import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const run = promisify(execFile);
const UNIT: Record<string, number> = { B: 1 / 1048576, K: 1 / 1024, M: 1, G: 1024 };

/**
 * MB held by each process and all its descendants, as Activity Monitor counts it: resident memory,
 * plus what macOS compressed. (Plain resident size falls when the machine is short of memory.)
 */
export async function footprints(roots: Record<string, number>): Promise<Record<string, number>> {
  const { stdout } = await run('top', ['-l', '1', '-stats', 'pid,ppid,mem'], {
    maxBuffer: 1 << 24,
  });
  const rows = [...stdout.matchAll(/^(\d+)\s+(\d+)\s+(\d+)([BKMG])/gm)].map(
    ([, pid, ppid, n, unit]) => ({
      pid: Number(pid),
      ppid: Number(ppid),
      mb: Number(n) * (UNIT[unit ?? 'M'] ?? 1),
    }),
  );
  const result: Record<string, number> = {};
  for (const [name, root] of Object.entries(roots)) {
    const tree = new Set([root]);
    const grow = (): void => {
      for (let before = 0; before !== tree.size; ) {
        before = tree.size;
        for (const r of rows) if (tree.has(r.ppid)) tree.add(r.pid);
      }
    };
    grow();
    if (name === 'webkit') {
      for (const pid of [...tree]) for (const page of await xpcServices(pid)) tree.add(page);
      grow();
    }
    result[name] = Math.round(rows.reduce((sum, r) => sum + (tree.has(r.pid) ? r.mb : 0), 0));
  }
  return result;
}

/** WebKit's pages are children of launchd, which knows whom they work for. */
async function xpcServices(pid: number): Promise<number[]> {
  const { stdout } = await run('launchctl', ['print', `pid/${pid}`]).catch(() => ({ stdout: '' }));
  return [...stdout.matchAll(/^\s+([1-9]\d*)\s+\S+\s+com\.apple\.WebKit/gm)].map((m) =>
    Number(m[1]),
  );
}
