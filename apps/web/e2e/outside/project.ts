import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { sleep } from '../faultProxy.js';

const root = fileURLToPath(new URL('../../../../', import.meta.url));
const SDK = ['protocol', 'client', 'react', 'react-native', 'server'];

/** A page of docs whose examples are held to the packages. */
const PAGES = [
  'docs/sdk.md',
  ...['client', 'react', 'react-native', 'server'].map((name) => `packages/${name}/README.md`),
];

export interface Example {
  page: string;
  /** What the page calls it, `<!-- runs: main.tsx -->`, if a test runs it too. */
  runs: string | undefined;
  /** Its file in the project. */
  file: string;
  code: string;
}

/**
 * A project of somebody who uses the SDK: an empty folder outside this repo, with the packages installed
 * as npm would install them. They are packed from this checkout, or, with AETHER_SDK_VERSION, fetched
 * from the registry: that is how a release is tried after it is out.
 */
export class OutsideProject {
  private constructor(readonly dir: string) {}

  static async create(): Promise<OutsideProject> {
    const project = new OutsideProject(await mkdtemp(join(tmpdir(), 'aether-outside-')));
    await project.write('package.json', JSON.stringify({ private: true, type: 'module' }));
    const others = ['react@19', 'react-dom@19', 'express@5', 'typescript@5', 'vite@8'];
    const types = ['@types/react@19', '@types/react-dom@19', '@types/express@5', '@types/node@22'];
    // react-native itself is a peer that only a phone needs; the phone tests have the real one.
    // Linked: each package finds only what it names itself, not what some other one happens to bring.
    const flags = ['--no-audit', '--no-fund', '--legacy-peer-deps', '--install-strategy=linked'];
    await project.run('npm', 'install', ...flags, ...(await project.sdk()), ...others, ...types);
    return project;
  }

  private async sdk(): Promise<string[]> {
    const version = process.env.AETHER_SDK_VERSION;
    if (version) {
      const specs = SDK.map((name) => `@aether-rt/${name}@${version}`);
      for (const spec of specs) await this.untilOut(spec);
      return specs;
    }
    await run(root, 'yarn', 'build');
    return Promise.all(
      SDK.map(async (name) => {
        const file = join(this.dir, `${name}.tgz`);
        await run(root, 'yarn', 'workspace', `@aether-rt/${name}`, 'pack', '--out', file);
        return file;
      }),
    );
  }

  /** npm takes a moment to show a new version to everybody. */
  private async untilOut(spec: string): Promise<void> {
    for (let i = 0; i < 20; i++) {
      const version = await this.run('npm', 'view', spec, 'version').catch(() => '');
      if (version.trim()) return;
      await sleep(10_000);
    }
    throw new Error(`${spec} is not on npm`);
  }

  /** What npm unpacked of a package. */
  async installed(name: string): Promise<{ files: string[]; manifest: Record<string, unknown> }> {
    const dir = join(this.dir, 'node_modules/@aether-rt', name);
    const all = await readdir(dir, { recursive: true, withFileTypes: true });
    return {
      files: all
        .filter((f) => f.isFile())
        .map((f) => join(f.parentPath, f.name).slice(dir.length + 1))
        .filter((f) => !f.startsWith('node_modules')),
      manifest: JSON.parse(await readFile(join(dir, 'package.json'), 'utf8')) as Record<
        string,
        unknown
      >,
    };
  }

  /** Puts every example of the docs into a file of its own, as it is. */
  async addExamples(): Promise<Example[]> {
    const examples = (await Promise.all(PAGES.map(examplesOf))).flat();
    for (const { file, code } of examples) await this.write(file, code);
    return examples;
  }

  async write(file: string, content: string): Promise<void> {
    const path = join(this.dir, file);
    await mkdir(join(path, '..'), { recursive: true });
    await writeFile(path, content);
  }

  /** Runs a command in the project, and fails with everything that it said. */
  run(cmd: string, ...args: string[]): Promise<string> {
    return run(this.dir, cmd, ...args);
  }

  remove(): Promise<void> {
    return rm(this.dir, { recursive: true });
  }
}

async function examplesOf(page: string): Promise<Example[]> {
  const text = await readFile(join(root, page), 'utf8');
  const found = text.matchAll(/(?:<!-- runs: (\S+) -->\n\n)?```(tsx?)\n(.*?)```\n/gs);
  return [...found].map(([, runs, type = 'ts', code = ''], i) => ({
    page,
    runs,
    file: `examples/${page.replace(/\W+/g, '-')}-${i + 1}.${type}`,
    // Without an import or an export it would be a script, and its names global.
    code: /^(import|export) /m.test(code) ? code : `export {};\n${code}`,
  }));
}

async function run(cwd: string, cmd: string, ...args: string[]): Promise<string> {
  try {
    const { stdout } = await promisify(execFile)(cmd, args, { cwd, maxBuffer: 1 << 26 });
    return stdout;
  } catch (err) {
    const { stdout = '', stderr = '' } = err as { stdout?: string; stderr?: string };
    throw new Error(`${cmd} ${args.join(' ')}\n${stdout}${stderr}`, { cause: err });
  }
}
