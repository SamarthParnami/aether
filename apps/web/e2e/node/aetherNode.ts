import { type ChildProcess, execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { freePort } from '../aetherServer.js';
import { sleep } from '../faultProxy.js';

/** An entry in the list of secrets: see docs/sign-in.md. */
export interface SecretEntry {
  id: string;
  backend: string;
  sha256: string;
  leaked?: boolean;
}

export interface SigningKey {
  kid: string;
  privateKey: string;
  signFrom: string;
}

export interface Limits {
  backend: string;
  roles: string[];
  rooms: string[];
  maxTtlSeconds: number;
}

/**
 * The real aether-node with AETHER_AUTH_MODE=secret, and whoever runs it: this makes the secrets and the
 * keys with the node's own commands, and edits its two files. Everything is gone when the test ends.
 */
export class AetherNode {
  private child: ChildProcess | undefined;
  private log = '';

  private constructor(
    /** Where apps connect. */
    readonly port: number,
    /** Where backends ask for tokens. */
    readonly tokenPort: number,
    private readonly dir: string,
  ) {}

  static async start(): Promise<AetherNode> {
    const dir = await mkdtemp(join(tmpdir(), 'aether-node-'));
    const node = new AetherNode(await freePort(), await freePort(), dir);
    try {
      await node.setSecrets();
      await node.setKeys(await node.newKey());
      await writeFile(join(dir, 'client-id'), randomBytes(32).toString('hex'), { mode: 0o600 });
      await node.up();
      return node;
    } catch (err) {
      await node.remove(); // nobody else has it yet
      throw err;
    }
  }

  private async up(): Promise<void> {
    this.child = spawn(binary(), [], {
      stdio: ['ignore', 'ignore', 'pipe'],
      env: {
        PATH: process.env.PATH,
        AETHER_NODE_ID: 'e2e',
        AETHER_ALLOWED_ORIGINS: 'http://127.0.0.1:*',
        AETHER_HTTP_ADDR: `127.0.0.1:${this.port}`,
        AETHER_TOKEN_ADDR: `127.0.0.1:${this.tokenPort}`,
        AETHER_RPC_ADDR: '127.0.0.1:0',
        AETHER_METRICS_ADDR: 'off',
        AETHER_ADMIN_ADDR: 'off',
        AETHER_AUTH_MODE: 'secret',
        AETHER_SECRETS_FILE: join(this.dir, 'secrets.json'),
        AETHER_SIGNING_KEYS_FILE: join(this.dir, 'keys.json'),
        AETHER_SIGN_IN_REFRESH: '100ms',
        AETHER_CLIENT_ID_SECRET_FILE: join(this.dir, 'client-id'),
      },
    });
    this.child.stderr?.on('data', (chunk) => {
      this.log += String(chunk);
      if (process.env.AETHER_SERVER_LOG) process.stderr.write(String(chunk));
    });
    for (let i = 0; i < 200; i++) {
      const ok = await fetch(`http://127.0.0.1:${this.port}/readyz`).then(
        (r) => r.ok,
        () => false,
      );
      if (ok) return;
      await sleep(25);
    }
    throw new Error(`aether-node did not come up:\n${this.log}`);
  }

  /** Makes a secret for a backend. Its entry still has to go into the list. */
  async newSecret(limits: Limits): Promise<{ secret: string; entry: SecretEntry }> {
    const out = await command(
      ...['new-secret', '-backend', limits.backend, '-roles', limits.roles.join()],
      ...['-rooms', limits.rooms.join(), '-max-ttl', `${limits.maxTtlSeconds}s`],
    );
    const secret = /aether_sk_\w+/.exec(out)?.[0];
    if (!secret) throw new Error('new-secret printed no secret');
    return { secret, entry: entryIn(out) as SecretEntry };
  }

  /** Makes a signing key. It signs from `signFrom` on, or at once if it is the only one. */
  async newKey(signFrom?: Date): Promise<SigningKey> {
    const key = entryIn(await command('new-signing-key')) as SigningKey;
    // Whole seconds, as the command prints them.
    return signFrom ? { ...key, signFrom: signFrom.toISOString().replace(/\.\d+Z$/, 'Z') } : key;
  }

  setSecrets(...secrets: SecretEntry[]): Promise<void> {
    return this.replace('secrets.json', { secrets });
  }

  setKeys(...keys: SigningKey[]): Promise<void> {
    return this.replace('keys.json', { keys });
  }

  /** In one step, as a mounted file changes. */
  private async replace(name: string, content: object): Promise<void> {
    const path = join(this.dir, name);
    await writeFile(`${path}.new`, JSON.stringify(content), { mode: 0o600 });
    await rename(`${path}.new`, path);
  }

  async remove(): Promise<void> {
    const { child } = this;
    if (child?.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await once(child, 'exit');
    }
    await rm(this.dir, { recursive: true });
  }
}

function binary(): string {
  const bin = process.env.AETHER_NODE_BIN;
  if (!bin) throw new Error('set AETHER_NODE_BIN to the aether-node binary');
  return bin;
}

async function command(...args: string[]): Promise<string> {
  return (await promisify(execFile)(binary(), args)).stdout;
}

/** The commands print the entry on a line of its own. */
function entryIn(out: string): unknown {
  const line = out.split('\n').find((l) => l.trim().startsWith('{'));
  if (!line) throw new Error('the command printed no entry');
  return JSON.parse(line);
}
