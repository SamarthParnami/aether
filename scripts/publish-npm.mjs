// `node scripts/publish-npm.mjs` publishes the SDK's packages in the version that they have here, each as
// the very file that was packed. Only .github/workflows/release.yml runs it for real, but for the very
// first time (docs/sdk-release.md): it proves to npm which workflow it is, so nobody holds a password. A version that is out already is passed over, so a
// run that broke off can be started again.
//
// With --dry-run it does everything but the upload, and needs no account. Run `yarn build` first.
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

/** Each after those it needs, so that nobody can install half of a release. */
const PACKAGES = ['protocol', 'client', 'react', 'react-native', 'server'];

const root = fileURLToPath(new URL('..', import.meta.url));
const { values: options } = parseArgs({ options: { 'dry-run': { type: 'boolean' } } });

function run(cmd, args) {
  const { status, error } = spawnSync(cmd, args, { cwd: root, stdio: 'inherit' });
  if (error) throw error;
  if (status !== 0) process.exit(status ?? 1);
}

const isOut = (spec) =>
  spawnSync('npm', ['view', spec, 'version'], { cwd: root }).stdout.length > 0;

const dir = mkdtempSync(join(tmpdir(), 'aether-npm-'));
const packed = PACKAGES.map((name) => {
  const { version } = JSON.parse(readFileSync(`${root}packages/${name}/package.json`, 'utf8'));
  // On a tag, as in a release: a tag that says something else was not made by release-please.
  const { GITHUB_REF_TYPE, GITHUB_REF_NAME } = process.env;
  if (GITHUB_REF_TYPE === 'tag' && GITHUB_REF_NAME !== `sdk-v${version}`)
    throw new Error(`@aether-rt/${name} is ${version}, and the tag is ${GITHUB_REF_NAME}`);
  const file = join(dir, `aether-rt-${name}-${version}.tgz`);
  run('yarn', ['workspace', `@aether-rt/${name}`, 'pack', '--out', file]);
  return { spec: `@aether-rt/${name}@${version}`, file };
});

for (const { spec, file } of packed) {
  if (isOut(spec)) {
    console.log(`${spec} is out already`);
    continue;
  }
  run('npm', ['publish', file, '--access', 'public', ...(options['dry-run'] ? ['--dry-run'] : [])]);
}
