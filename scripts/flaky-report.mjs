// Summarise repeated `go test -json` runs into a flakiness report (scripts/flaky.sh, flaky.yml).
//
//   node scripts/flaky-report.mjs <run.jsonl>... [--count N] [--md <out.md>]
//
// A test is FLAKY when the same test both passed and failed across the repeated runs, and FAILING
// when it never passed. Either is a bug: this repo never retries a test to get green. The report
// prints each package's -shuffle seed so the exact test order can be replayed locally.
//
// Exit code: 1 if any test or package failed, else 0.
import { readFileSync, writeFileSync } from 'node:fs';

const args = process.argv.slice(2);
let mdOut = '';
let count = '20';
const inputs = [];
for (let i = 0; i < args.length; i++) {
  if (args[i] === '--md') mdOut = args[++i] ?? '';
  else if (args[i] === '--count') count = args[++i] ?? count;
  else inputs.push(args[i]);
}
if (inputs.length === 0) {
  console.error('usage: flaky-report.mjs <run.jsonl>... [--md out.md]');
  process.exit(2);
}

const MAX_BUFFERED = 5000; // per test run; rendered as head + tail by clip()

/** First 40 and last 20 lines: a panic or timeout header is at the top, the cause often at the end. */
const clip = (buf) => {
  const text = buf.join('').trimEnd().split('\n');
  if (text.length <= 60) return text.join('\n');
  return [...text.slice(0, 40), `… ${text.length - 60} lines elided …`, ...text.slice(-20)].join(
    '\n',
  );
};

/** @type {Map<string, {pkg: string, test: string, pass: number, fail: number, running: boolean, buf: string[], firstFailure: string}>} */
const tests = new Map();
/** @type {Map<string, {fail: boolean, seeds: Set<string>, output: string[]}>} */
const pkgs = new Map();

const pkgOf = (name) => {
  let p = pkgs.get(name);
  if (!p) pkgs.set(name, (p = { fail: false, seeds: new Set(), output: [] }));
  return p;
};

for (const file of inputs) {
  for (const line of readFileSync(file, 'utf8').split('\n')) {
    if (!line.startsWith('{')) continue; // build errors etc. are printed as plain text
    let ev;
    try {
      ev = JSON.parse(line);
    } catch {
      continue;
    }
    if (!ev.Package) continue;
    const p = pkgOf(ev.Package);
    const key = `${ev.Package}\t${ev.Test ?? ''}`;
    let t = ev.Test ? tests.get(key) : undefined;
    if (ev.Test && !t) {
      t = { pkg: ev.Package, test: ev.Test, pass: 0, fail: 0, running: false, buf: [] };
      t.firstFailure = '';
      tests.set(key, t);
    }
    if (ev.Action === 'output' && t) {
      t.buf.push(ev.Output ?? '');
      if (t.buf.length > MAX_BUFFERED) t.buf.shift();
    }
    if (ev.Action === 'output' && !ev.Test) {
      const m = /-test\.shuffle (\d+)/.exec(ev.Output ?? '');
      if (m) p.seeds.add(m[1]);
      // Keep the tail of package-level output: a panic or timeout shows up here, not on a test.
      p.output.push(ev.Output ?? '');
      if (p.output.length > MAX_BUFFERED) p.output.shift();
    }
    if (ev.Action === 'run' && t) t.running = true;
    if (ev.Action === 'skip' && t) {
      t.running = false;
      t.buf = [];
    }
    if (ev.Action !== 'pass' && ev.Action !== 'fail') continue;
    if (!ev.Test) {
      if (ev.Action === 'fail') p.fail = true;
      continue;
    }
    t[ev.Action]++;
    t.running = false;
    if (ev.Action === 'fail' && !t.firstFailure) t.firstFailure = clip(t.buf);
    t.buf = [];
  }
}

const bad = [...tests.values()].filter((t) => t.fail > 0);
// Only report the deepest failing name: a failing subtest fails its parent too.
const leaves = bad.filter(
  (t) => !bad.some((o) => o !== t && o.pkg === t.pkg && o.test.startsWith(t.test + '/')),
);
const failedPkgs = [...pkgs].filter(([, p]) => p.fail);

const lines = [];
lines.push('## Flaky-test report', '');
lines.push(
  `${pkgs.size} package(s), ${tests.size} test(s) observed; ` +
    `${leaves.filter((t) => t.pass > 0).length} flaky, ` +
    `${leaves.filter((t) => t.pass === 0).length} always failing, ` +
    `${failedPkgs.length} package(s) failed.`,
  '',
);
if (leaves.length > 0) {
  lines.push('| verdict | package | test | passed | failed |', '|---|---|---|---|---|');
  for (const t of leaves) {
    const verdict = t.pass > 0 ? 'FLAKY' : 'FAILING';
    lines.push(`| ${verdict} | \`${t.pkg}\` | \`${t.test}\` | ${t.pass} | ${t.fail} |`);
  }
  lines.push('');
}
if (failedPkgs.length > 0) {
  lines.push('### Replay', '');
  lines.push(
    'The exact run (same -count and -shuffle seed gives the same test order), then a focused one:',
    '',
    '```sh',
  );
  for (const [name, p] of failedPkgs) {
    const mod = name.includes('/test/chaos') ? 'test/chaos' : 'go';
    const rel = name.replace(/^github\.com\/[^/]+\/aether\/(test\/chaos|go)/, '.') || '.';
    const top = [...new Set(leaves.filter((t) => t.pkg === name).map((t) => t.test.split('/')[0]))];
    for (const seed of p.seeds.size > 0 ? p.seeds : ['on']) {
      lines.push(`(cd ${mod} && go test -race -count=${count} -shuffle=${seed} ${rel})`);
    }
    if (top.length > 0) {
      lines.push(`(cd ${mod} && go test -race -count=${count} -run '^(${top.join('|')})$' ${rel})`);
    }
  }
  lines.push('```', '');
  for (const t of leaves) {
    lines.push(`### \`${t.test}\` — first failure`, '', '```', t.firstFailure, '```', '');
  }
  // A test still running when its binary died is the culprit of a -timeout or a panic. It has no
  // fail event (test2json only sees the binary exit), so it is listed here, not in the table.
  const unfinished = [...tests.values()].filter(
    (t) => t.running && failedPkgs.some(([n]) => n === t.pkg),
  );
  const unfinishedLeaves = unfinished.filter(
    (t) => !unfinished.some((o) => o !== t && o.pkg === t.pkg && o.test.startsWith(t.test + '/')),
  );
  for (const t of unfinishedLeaves) {
    lines.push(`### \`${t.test}\` never finished (timeout, panic or exit) — last output`, '');
    lines.push('```', clip(t.buf), '```', '');
  }
  const silent = failedPkgs.filter(
    ([name]) => !leaves.some((t) => t.pkg === name) && !unfinished.some((t) => t.pkg === name),
  );
  for (const [name, p] of silent) {
    // No failing test: the binary died (panic, -timeout, race report outside a test, build error).
    lines.push(`### \`${name}\` failed outside any test — last output`, '', '```');
    lines.push(clip(p.output), '```', '');
  }
}
if (leaves.length === 0 && failedPkgs.length === 0) lines.push('No failures. ✅', '');

const md = lines.join('\n');
console.log(md);
if (mdOut) writeFileSync(mdOut, md + '\n');
process.exit(leaves.length > 0 || failedPkgs.length > 0 ? 1 : 0);
