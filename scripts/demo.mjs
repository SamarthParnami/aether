// `yarn demo`      the demo classroom: a real server and the web app, until Ctrl-C
// `yarn e2e [...]` the browser tests; arguments go to Playwright
// `yarn soak ...`  the same class for hours, with faults (see apps/web/README.md)
//
// Needs Go, Buf and Node. Everything runs on this machine and stays on loopback.
import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, readdirSync, statSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const server = `${root}.dev/aether-e2e`;
const generated = `${root}.dev/generated`; // when buf last ran here

function run(cmd, args, options = {}) {
  const { status, error } = spawnSync(cmd, args, { cwd: root, stdio: 'inherit', ...options });
  if (error) throw new Error(`could not run ${cmd}: ${error.message}`);
  if (status !== 0) process.exit(status ?? 1);
}

/** Generating needs the internet, so only do it when the code is missing or older than its source. */
function stale() {
  const times = (dir) =>
    readdirSync(`${root}${dir}`, { recursive: true, withFileTypes: true })
      .filter((f) => f.isFile())
      .map((f) => statSync(`${f.parentPath}/${f.name}`).mtimeMs);
  try {
    const source = Math.max(statSync(`${root}buf.gen.yaml`).mtimeMs, ...times('proto'));
    // The newest file counts, because buf leaves alone those that come out the same; if all do, only
    // our own mark tells that it ran.
    const ran = statSync(generated, { throwIfNoEntry: false })?.mtimeMs ?? 0;
    return ['go/gen', 'packages/protocol/src/gen'].some((dir) => {
      const made = times(dir);
      return made.length === 0 || Math.max(ran, ...made) < source;
    });
  } catch {
    return true; // never generated
  }
}

function build() {
  mkdirSync(`${root}.dev`, { recursive: true });
  if (stale()) {
    run('buf', ['generate']);
    writeFileSync(generated, '');
  }
  run('go', ['build', '-o', server, './cmd/aether-e2e'], { cwd: `${root}go` });
}

/** `wanted` if it is free, else any free port. */
async function port(wanted) {
  for (const candidate of [wanted, 0]) {
    const probe = createServer();
    const got = await new Promise((resolve) => {
      probe.once('error', () => resolve(undefined));
      probe.listen(candidate, '127.0.0.1', () => resolve(probe.address().port));
    });
    if (got === undefined) continue;
    await new Promise((done) => probe.close(done));
    return got;
  }
  throw new Error('no free port');
}

async function demo() {
  build();
  const api = await port(8080);
  const web = await port(5173);
  const children = new Set();
  let stopping = false;
  const stop = (code) => {
    stopping = true;
    for (const c of children) c.kill();
    process.exitCode = code;
  };
  process.on('SIGINT', () => stop(0));
  process.on('SIGTERM', () => stop(0));

  const start = (cmd, args, options, onExit) => {
    const child = spawn(cmd, args, {
      cwd: root,
      stdio: ['ignore', 'ignore', 'inherit'],
      ...options,
    });
    children.add(child);
    child.on('exit', () => {
      children.delete(child);
      if (!stopping) onExit();
    });
    return child;
  };
  // Started again whenever it dies, as a cluster would do, so killing it shows the recovery.
  const serve = () => {
    const { pid } = start(
      server,
      ['-addr', `127.0.0.1:${api}`, '-data', `${root}.dev/demo`],
      {},
      () => setTimeout(() => stopping || serve(), 2000),
    );
    console.log(
      `\nServer running. To crash it in mid-class:  kill -9 ${pid}\nTo freeze it, and wake it again:           kill -STOP ${pid};  kill -CONT ${pid}`,
    );
  };
  serve();
  start(
    'yarn',
    ['exec', 'vite', '--host', '127.0.0.1', '--port', String(web), '--strictPort'],
    { cwd: `${root}apps/web`, env: { ...process.env, AETHER_SERVER: `http://127.0.0.1:${api}` } },
    () => stop(1),
  );
  const link = (name, role) => `http://127.0.0.1:${web}/?room=demo&name=${name}&role=${role}`;
  console.log(`
Open each of these in a tab of its own, and press Join:
  Teacher  ${link('Tara', 'tutor')}
  Student  ${link('Sam', 'student')}
  Admin    ${link('Ada', 'admin')}

The class is kept in .dev/demo; delete that folder to start over. Ctrl-C stops everything.`);
}

function e2e(args) {
  build();
  run('yarn', ['workspace', '@aether/web', 'build']);
  run('yarn', ['workspace', '@aether/web', 'playwright', 'test', ...args], {
    env: { ...process.env, AETHER_SERVER_BIN: process.env.AETHER_SERVER_BIN ?? server },
  });
}

async function soak() {
  if (!process.env.AETHER_SERVER_BIN) build();
  run('yarn', ['workspace', '@aether/web', 'build']);
  process.env.AETHER_SERVER_BIN ??= server;
  await import('../apps/web/e2e/soak/run.mjs');
}

const [mode, ...args] = process.argv.slice(2);
if (mode === 'e2e') e2e(args);
else if (mode === 'soak') await soak();
else await demo();
