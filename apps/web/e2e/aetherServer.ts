import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { listen, sleep } from './faultProxy.js';

/** The real server, as a process that can be killed and started again on the same data. */
export class AetherServer {
  private child: ChildProcess | undefined;

  private constructor(
    readonly port: number,
    readonly dataDir: string,
  ) {}

  static async start(dataDir?: string): Promise<AetherServer> {
    const server = new AetherServer(
      await freePort(),
      dataDir ?? (await mkdtemp(join(tmpdir(), 'aether-e2e-'))),
    );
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

  /** Undefined while it is down. */
  get pid(): number | undefined {
    const { child } = this;
    return child?.exitCode === null && child.signalCode === null ? child.pid : undefined;
  }

  /** kill -9: no goodbye, no flush. */
  async kill(): Promise<void> {
    const { child } = this;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    child.kill('SIGKILL');
    await once(child, 'exit');
  }
}

export async function freePort(): Promise<number> {
  const s = createServer();
  const port = await listen(s);
  await new Promise((done) => s.close(done));
  return port;
}
