import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { readdir, readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { join } from 'node:path';

import { type Browser, expect, type Page, test } from '@playwright/test';

import { freePort } from '../aetherServer.js';
import { AetherNode } from '../node/aetherNode.js';
import { type Example, OutsideProject } from './project.js';
import { APP_WORLD_JS, REACT_NATIVE_TYPES, WORLD_JS, WORLD_TYPES } from './world.js';

// The packages as somebody else gets them, and the docs as somebody else reads them.

test.describe.configure({ mode: 'serial' });

let project: OutsideProject;
let examples: Example[];

test.beforeAll(async () => {
  test.setTimeout(300_000); // npm fetches a few packages
  project = await OutsideProject.create();
  examples = await project.addExamples();
});
test.afterAll(() => project.remove());

/** What a test started. It is stopped, last one first, however the test ends. */
const running: (() => Promise<void>)[] = [];
test.afterEach(async () => {
  while (running.length > 0) await running.pop()?.();
});

const tsconfig = (options: object, include: string[]): string =>
  JSON.stringify({
    compilerOptions: { strict: true, noEmit: true, target: 'ES2022', ...options },
    include,
  });

test('each package has what it needs, and nothing else', async () => {
  const versions = new Set<unknown>();
  for (const name of ['protocol', 'client', 'react', 'react-native', 'server']) {
    const { files, manifest } = await project.installed(name);
    versions.add(manifest.version);
    expect(files, name).toEqual(
      expect.arrayContaining(['package.json', 'README.md', 'LICENSE', 'dist/esm/index.d.ts']),
    );
    const extra = files.filter(
      (f) =>
        !['package.json', 'README.md', 'LICENSE'].includes(f) &&
        !/^dist\/(esm|cjs)\/(package\.json|.+(?<!\.test)(\.d\.ts|\.js))$/.test(f),
    );
    expect(extra, `${name} has nothing else in it`).toEqual([]);
    expect(manifest).toMatchObject({
      license: 'MIT',
      repository: { directory: expect.any(String) },
    });
    expect(JSON.stringify(manifest), `${name} names real versions`).not.toContain('workspace:');
  }
  expect([...versions], 'all have the same version').toHaveLength(1);
});

test('import and require find each package and its types, as Node resolves them', async () => {
  const use = `
    import { createClient, Room } from '@aether-rt/client';
    import { RoomStatus_Status } from '@aether-rt/protocol';
    import { useSlide } from '@aether-rt/react';
    import { Aether, AetherError } from '@aether-rt/server';
    const client = createClient({ url: 'wss://rt.example.com', getToken: () => null });
    const room: Room = new Room({ client, roomId: 'a' });
    let error: string | undefined;
    try { new Aether({ url: 'https://rt.example.com', secret: 'wrong' }); }
    catch (err) { if (err instanceof AetherError) error = err.code; }
    console.log([room.status(), RoomStatus_Status.LIVE, typeof useSlide, error].join(' '));
  `;
  await project.write('modules/use.mts', use);
  await project.write('modules/use.cts', use);
  const options = { module: 'nodenext', moduleResolution: 'nodenext', noEmit: false };
  await project.write('modules/tsconfig.json', tsconfig(options, ['.']));
  await project.run('npx', 'tsc', '-p', 'modules');
  // This one also refuses types of the wrong kind, such as those of `import` for a `require`.
  const strict = { module: 'node16', moduleResolution: 'node16' };
  await project.write('modules/tsconfig.json', tsconfig(strict, ['use.mts', 'use.cts']));
  await project.run('npx', 'tsc', '-p', 'modules');
  for (const file of ['modules/use.mjs', 'modules/use.cjs'])
    expect(await project.run('node', file)).toBe('idle 1 function INVALID_OPTIONS\n');
});

test('every example in the docs compiles', async () => {
  expect(examples.length).toBeGreaterThanOrEqual(8);
  await project.write('examples/world.d.ts', WORLD_TYPES);
  await project.write('examples/react-native.d.ts', REACT_NATIVE_TYPES);
  const options = {
    module: 'esnext',
    moduleResolution: 'bundler',
    jsx: 'react-jsx',
    skipLibCheck: true, // the real react-native is not here
    lib: ['ES2022', 'DOM', 'DOM.Iterable'],
  };
  await project.write('examples/tsconfig.json', tsconfig(options, ['.']));
  await project.run('npx', 'tsc', '-p', 'examples');
});

test('the first page of the docs works as it says', async ({ browser }) => {
  test.setTimeout(120_000);
  const node = await AetherNode.start();
  let nodeIsGone: Promise<void> | undefined;
  const removeNode = (): Promise<void> => (nodeIsGone ??= node.remove());
  running.push(removeNode);
  const example = (name: string): string => {
    const found = examples.find((e) => e.runs === name);
    if (!found) throw new Error(`no page has an example with "runs: ${name}"`);
    return found.code.replace('wss://rt.example.com', `ws://127.0.0.1:${node.port}`);
  };
  const { secret, entry } = await node.newSecret({
    backend: 'school',
    roles: ['student', 'tutor'],
    rooms: ['*'],
    maxTtlSeconds: 3600,
  });
  await node.setSecrets(entry);

  await project.write('backend/world.mjs', WORLD_JS);
  await project.write('backend/backend.ts', example('backend.ts'));
  await project.write(
    'web/index.html',
    '<div id="root"></div><script type="module" src="/main.tsx">',
  );
  await project.write('web/main.tsx', example('main.tsx'));
  await project.run('npx', 'vite', 'build', 'web', '--logLevel', 'error');
  const backend = await Backend.start(project, node.tokenPort, secret);
  running.push(() => backend.stop());
  const site = await serve(join(project.dir, 'web/dist'), backend.port);
  running.push(() => site.stop());

  const tara = await open(browser, site.url, 'Tara');
  const sam = await open(browser, site.url, 'Sam');
  for (const page of [tara, sam]) await expect(page.getByText('Connecting…')).toHaveCount(0);
  await tara.getByRole('button', { name: 'Next' }).click();
  await tara.getByRole('button', { name: 'Next' }).click();
  for (const page of [tara, sam]) await expect(page.getByRole('heading')).toHaveText('Slide 3');

  // A student may not, and the page shows why.
  await sam.getByRole('button', { name: 'Next' }).click();
  await expect(sam.getByText(/PERMISSION_DENIED/)).toBeVisible();
  await expect(tara.getByRole('heading')).toHaveText('Slide 3');

  // The example of the client's README, in Node: it says where the class is.
  await project.write('app/world.mjs', APP_WORLD_JS);
  await project.write('app/join.ts', example('join.ts'));
  const app = runExample(project, 'app', 'join.ts', {
    BACKEND: `http://127.0.0.1:${backend.port}`,
    USER: 'Nina',
  });
  running.push(() => Promise.resolve(void app.kill()));
  let said = '';
  app.stdout?.on('data', (chunk) => (said += String(chunk)));
  await expect.poll(() => said).toMatch(/^live$/m);
  await expect.poll(() => said).toMatch(/now .*slideIndex: 2/);

  // Somebody who is not in the class gets no token, and the page stops asking for one.
  const mallory = await open(browser, site.url, 'Mallory');
  await expect(mallory.getByText('You are not in this class.')).toBeVisible();
  let asked = 0;
  mallory.on('request', (r) => void (r.url().endsWith('/aether-token') && asked++));

  // Aether is gone: the page asks again and again, and the backend stays up and says "not now".
  await removeNode();
  const answer = await tara.waitForResponse((r) => r.url().endsWith('/aether-token'));
  expect(answer.status()).toBe(503);
  await tara.waitForResponse((r) => r.url().endsWith('/aether-token'));
  await expect(tara.getByText('Connecting…')).toBeVisible();
  expect(asked, 'Mallory’s page asked no more').toBe(0);
});

/** Runs an example in a process of its own, after the world.mjs that lies beside it. */
function runExample(
  project: OutsideProject,
  dir: string,
  file: string,
  env: Record<string, string>,
): ChildProcess {
  const flags = ['--experimental-strip-types', '--no-warnings', '--import', `./${dir}/world.mjs`];
  return spawn('node', [...flags, `${dir}/${file}`], {
    cwd: project.dir,
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { PATH: process.env.PATH, ...env },
  });
}

/** The backend of the docs, as a process of its own. */
class Backend {
  private constructor(
    readonly port: number,
    private readonly child: ChildProcess,
  ) {}

  static async start(project: OutsideProject, tokenPort: number, secret: string): Promise<Backend> {
    const port = await freePort();
    const child = runExample(project, 'backend', 'backend.ts', {
      PORT: String(port),
      AETHER_URL: `http://127.0.0.1:${tokenPort}`,
      AETHER_SECRET: secret,
    });
    await expect
      .poll(() =>
        fetch(`http://127.0.0.1:${port}/`).then(
          () => true,
          () => false,
        ),
      )
      .toBe(true);
    return new Backend(port, child);
  }

  async stop(): Promise<void> {
    this.child.kill();
    await once(this.child, 'exit');
  }
}

/** Serves the built page, and hands /aether-token on to the backend, as a web server in front would. */
async function serve(dir: string, backendPort: number) {
  const files = new Map<string, Buffer>();
  for (const entry of await readdir(dir, { recursive: true, withFileTypes: true })) {
    const path = join(entry.parentPath, entry.name);
    if (entry.isFile()) files.set(path.slice(dir.length), await readFile(path));
  }
  const server = createServer((req, res) => {
    const { url = '/', method, headers } = req;
    if (url === '/aether-token')
      return void req.pipe(
        request({ host: '127.0.0.1', port: backendPort, path: url, method, headers }, (answer) => {
          res.writeHead(answer.statusCode ?? 500, answer.headers);
          answer.pipe(res);
        }).on('error', () => res.destroy()), // the backend stops at the end, whoever asks
      );
    const file = files.get(url === '/' ? '/index.html' : url);
    if (!file) return void res.writeHead(404).end();
    const type = url.endsWith('.js') ? 'text/javascript' : 'text/html';
    res.writeHead(200, { 'Content-Type': type }).end(file);
  });
  await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
  const { port } = server.address() as { port: number };
  return {
    url: `http://127.0.0.1:${port}/`,
    stop: async () => {
      server.closeAllConnections();
      await new Promise((done) => server.close(done));
    },
  };
}

async function open(browser: Browser, url: string, user: string): Promise<Page> {
  const context = await browser.newContext();
  await context.addCookies([{ name: 'user', value: user, url }]);
  const page = await context.newPage();
  await page.goto(url);
  return page;
}
