import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { sleep } from './faultProxy.js';

/** The real server, as a process that can be killed and started again on the same data. */
export class AetherServer {
  private child: ChildProcess | undefined;

  private constructor(
    readonly port: number,
    private readonly dataDir: string,
  ) {}

  static async start(): Promise<AetherServer> {
    const server = new AetherServer(await freePort(), await mkdtemp(join(tmpdir(), 'aether-e2e-')));
    await server.up();
    return server;
  }

  async up(): Promise<void> {
    const bin = process.env.AETHER_SERVER_BIN;
    if (!bin) throw new Error('set AETHER_SERVER_BIN to the server binary');
    this.child = spawn(bin, ['-addr', `127.0.0.1:${this.port}`, '-data', this.dataDir], {
      stdio: ['ignore', 'ignore', process.env.AETHER_SERVER_LOG ? 'inherit' : 'ignore'],
    });
    for (let i = 0; i < 200; i++) {
      const ok = await fetch(`http://127.0.0.1:${this.port}/healthz`).then(
        (r) => r.ok,
        () => false,
      );
      if (ok) return;
      await sleep(25);
    }
    throw new Error('the server did not come up');
  }

  /** kill -9: no goodbye, no flush. */
  async kill(): Promise<void> {
    const { child } = this;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    child.kill('SIGKILL');
    await once(child, 'exit');
  }

  /** Stop it for good. */
  async remove(): Promise<void> {
    await this.kill();
    await rm(this.dataDir, { recursive: true });
  }
}

export async function freePort(): Promise<number> {
  const s = createServer();
  await new Promise<void>((ok) => s.listen(0, '127.0.0.1', ok));
  const { port } = s.address() as { port: number };
  await new Promise((done) => s.close(done));
  return port;
}
