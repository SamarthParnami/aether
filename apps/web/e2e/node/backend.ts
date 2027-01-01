import { createServer, type Server } from 'node:http';

import { type Client, createClient, type TokenAnswer } from '@aether-rt/client';
import { Aether, AetherError, type Role, type Ttl } from '@aether-rt/server';

/**
 * A school's own backend, as small as they come: it knows its users, and trades its secret for their
 * tokens with @aether-rt/server.
 */
export class Backend {
  /** How often each user asked for a token. */
  readonly asked = new Map<string, number>();
  /** What its users were told when it had no token for them. */
  readonly failures: AetherError[] = [];
  private aether: Aether;

  private constructor(
    private readonly url: string,
    secret: string,
    private readonly server: Server,
    private readonly ttl: Ttl,
  ) {
    this.aether = new Aether({ url, secret });
  }

  static async start(tokenPort: number, secret: string, ttl: Ttl = '1h'): Promise<Backend> {
    const server = createServer((req, res) => {
      const answer = (status: number, body: unknown): void => {
        res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(body));
      };
      let text = '';
      req.on('data', (chunk) => (text += String(chunk)));
      req.on('end', () => {
        const { user, role, roomId } = JSON.parse(text) as SignIn;
        backend.signIn({ user, role, roomId }).then(
          (token) => answer(200, token),
          () => answer(503, {}),
        );
      });
    });
    const backend = new Backend(`http://127.0.0.1:${tokenPort}`, secret, server, ttl);
    await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
    return backend;
  }

  /** Somebody put another secret into its settings. */
  use(secret: string): void {
    this.aether = new Aether({ url: this.url, secret });
  }

  async signIn({ user, role, roomId }: SignIn): Promise<TokenAnswer> {
    this.asked.set(user, (this.asked.get(user) ?? 0) + 1);
    try {
      return await this.aether.tokens.create({
        participantId: user,
        name: user,
        role,
        rooms: [roomId],
        ttl: this.ttl,
      });
    } catch (err) {
      this.failures.push(err as AetherError);
      throw err;
    }
  }

  /** The app of one user, which asks this backend for its tokens. */
  app(user: string, role: Role = 'tutor'): (port: number) => Client {
    const { port: backend } = this.server.address() as { port: number };
    return (port) =>
      createClient({
        url: `ws://127.0.0.1:${port}/v1/ws`,
        getToken: async ({ roomId }) => {
          const res = await fetch(`http://127.0.0.1:${backend}/aether-token`, {
            method: 'POST',
            body: JSON.stringify({ user, role, roomId }),
            signal: AbortSignal.timeout(8_000),
          });
          if (!res.ok) throw new Error(`the backend answered ${res.status}`);
          return (await res.json()) as TokenAnswer;
        },
      });
  }

  async stop(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise((done) => this.server.close(done));
  }
}

interface SignIn {
  user: string;
  role: Role;
  roomId: string;
}
