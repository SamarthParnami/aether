// `yarn phone install`      puts the packed SDK packages into the sample app, and makes its
//                           native projects. With AETHER_SDK_VERSION, the packages of that
//                           release, from npm
// `yarn phone test <os>`    runs the phone tests against an emulator or simulator that is up
//                           and has the app; <os> is android or ios
//
// See examples/phone/README.md. Everything stays on this machine.
import { spawnSync } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const app = `${root}examples/phone`;
const PACKAGES = ['protocol', 'client', 'react', 'react-native'];

function run(cmd, args, options = {}) {
  const { status, error } = spawnSync(cmd, args, { cwd: root, stdio: 'inherit', ...options });
  if (error) throw new Error(`could not run ${cmd}: ${error.message}`);
  if (status !== 0) process.exit(status ?? 1);
}

function pack() {
  run('yarn', ['build']);
  rmSync(`${app}/packed`, { recursive: true, force: true });
  mkdirSync(`${app}/packed`);
  return PACKAGES.map((name) => {
    const file = `${app}/packed/${name}.tgz`;
    run('yarn', ['workspace', `@aether-rt/${name}`, 'pack', '--out', file]);
    return file;
  });
}

function released(version) {
  const specs = PACKAGES.map((name) => `@aether-rt/${name}@${version}`);
  // npm takes a moment to show a new version to everybody.
  const isThere = (spec) => spawnSync('npm', ['view', spec, 'version']).stdout.length > 0;
  for (let tries = 0; tries < 20 && !specs.every(isThere); tries++) spawnSync('sleep', ['10']);
  return specs;
}

/** Packed as they would be published, not linked: so this also proves that they install. */
function install() {
  const version = process.env.AETHER_SDK_VERSION;
  const packages = version ? released(version) : pack();
  run('npm', ['ci', '--no-audit', '--no-fund'], { cwd: app });
  // Not into the lockfile: they change with every commit.
  const quietly = ['--no-save', '--no-package-lock', '--no-audit', '--no-fund'];
  run('npm', ['install', ...quietly, ...packages], { cwd: app });
  run('node', ['native.mjs'], { cwd: app });
}

function test(os, args) {
  const server = `${root}.dev/aether-e2e`;
  if (!process.env.AETHER_SERVER_BIN)
    run('go', ['build', '-o', server, './cmd/aether-e2e'], { cwd: `${root}go` });
  run('yarn', ['workspace', '@aether/web', 'playwright', 'test', '--project=phone', ...args], {
    env: { AETHER_SERVER_BIN: server, ...process.env, AETHER_PHONE: os },
  });
}

const [what, ...args] = process.argv.slice(2);
if (what === 'install') install();
else if (what === 'test' && ['android', 'ios'].includes(args[0])) test(args[0], args.slice(1));
else throw new Error('usage: yarn phone install | test <android|ios> [playwright args]');
