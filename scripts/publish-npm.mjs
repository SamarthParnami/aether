// `node scripts/publish-npm.mjs` packs the SDK's packages in the version that they have here, and publishes
// those very files. A version that is out already is passed over, so a run that broke off can be started
// again. By hand it is only for the very first time: see docs/sdk-release.md.
//
// --dry-run       everything but the upload; needs no account
// --pack <dir>    only pack them into this folder
// --packed <dir>  only publish what lies there
//
// .github/workflows/release.yml uses the last two: the job that npm trusts builds nothing. Run `yarn build`
// before you pack.
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

/** Each after those it needs, so that nobody can install half of a release. */
const NAMES = ['protocol', 'client', 'react', 'react-native', 'server'];

const root = fileURLToPath(new URL('..', import.meta.url));
const { values: options } = parseArgs({
  options: {
    'dry-run': { type: 'boolean' },
    pack: { type: 'string' },
    packed: { type: 'string' },
  },
});

function run(cmd, args) {
  const { status, error } = spawnSync(cmd, args, { cwd: root, stdio: 'inherit' });
  if (error) throw error;
  if (status !== 0) process.exit(status ?? 1);
}

const isOut = (spec) =>
  spawnSync('npm', ['view', spec, 'version'], { cwd: root }).stdout.length > 0;

const dir = resolve(options.pack ?? options.packed ?? mkdtempSync(join(tmpdir(), 'aether-npm-')));
mkdirSync(dir, { recursive: true });
const packages = NAMES.map((name) => {
  const { version } = JSON.parse(readFileSync(`${root}packages/${name}/package.json`, 'utf8'));
  // On a tag, as in a release: a tag that says something else was not made by release-please.
  const { GITHUB_REF_TYPE, GITHUB_REF_NAME } = process.env;
  if (GITHUB_REF_TYPE === 'tag' && GITHUB_REF_NAME !== `sdk-v${version}`)
    throw new Error(`@aether-rt/${name} is ${version}, and the tag is ${GITHUB_REF_NAME}`);
  const spec = `@aether-rt/${name}@${version}`;
  return { name, spec, file: join(dir, `aether-rt-${name}-${version}.tgz`) };
});

if (!options.packed)
  for (const { name, file } of packages)
    run('yarn', ['workspace', `@aether-rt/${name}`, 'pack', '--out', file]);

if (!options.pack)
  for (const { spec, file } of packages) {
    const publish = ['publish', file, '--access', 'public'];
    // Without asking whether it is out: between two releases it always is. (npm 11 would refuse that here.)
    if (options['dry-run']) run('npm', [...publish, '--dry-run']);
    else if (isOut(spec)) console.log(`${spec} is out already`);
    else run('npm', publish);
  }
