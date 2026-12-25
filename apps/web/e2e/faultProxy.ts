import { connect, createServer, type Server, type Socket } from 'node:net';

export type Mode =
  /** Forward everything. */
  | 'pass'
  /** Bytes go nowhere and nothing is closed: wifi that is gone but not reported as gone. */
  | 'blackhole'
  /** The server hears us, but its answers are lost. */
  | 'deaf'
  /** Hang up on everyone, and on every new connection. */
  | 'refuse';

export interface Link {
  /** Delay before each chunk, in ms, each way. */
  latencyMs: [min: number, max: number];
  bytesPerSecond: number;
  /** Chance per chunk of a long pause: what a lost packet looks like above TCP. */
  stallChance: number;
  stallMs: number;
}

/**
 * One client's internet connection: a TCP proxy in front of the page and the WebSocket, which can be
 * made to fail in the ways real networks do. TCP hides loss, so loss appears as pauses.
 */
export class FaultProxy {
  /** Every connection ever accepted, so a test can count reconnects. */
  accepted = 0;
  private mode: Mode = 'pass';
  private link: Link | undefined;
  private readonly pairs = new Set<[Socket, Socket]>();

  private constructor(
    private readonly server: Server,
    readonly port: number,
  ) {}

  static async start(targetPort: number): Promise<FaultProxy> {
    const server = createServer({ allowHalfOpen: false });
    const proxy = new FaultProxy(server, await listen(server));
    server.on('connection', (client) => proxy.accept(client, targetPort));
    return proxy;
  }

  set(mode: Mode): void {
    this.mode = mode;
    if (mode === 'refuse') this.cut();
  }

  /** Shape the traffic from now on; undefined is a perfect link. */
  shape(link: Link | undefined): void {
    this.link = link;
  }

  /** Reset every open connection. New ones are still accepted. */
  cut(): void {
    for (const pair of this.pairs) for (const s of pair) s.resetAndDestroy();
  }

  async stop(): Promise<void> {
    this.set('refuse');
    await new Promise((done) => this.server.close(done));
  }

  private accept(client: Socket, targetPort: number): void {
    this.accepted++;
    if (this.mode === 'refuse') return void client.resetAndDestroy();
    const target = connect(targetPort, '127.0.0.1');
    const pair: [Socket, Socket] = [client, target];
    this.pairs.add(pair);
    for (const [from, to] of [pair, [target, client] as const]) {
      from.setNoDelay(true);
      from.on('error', () => undefined);
      from.on('close', () => {
        if (to.destroyed) this.pairs.delete(pair);
      });
      void this.pump(from, to, from === target);
    }
  }

  /** Bytes first, then the hang-up: a close must not overtake data that is still on its way. */
  private async pump(from: Socket, to: Socket, answers: boolean): Promise<void> {
    try {
      for await (const chunk of from as AsyncIterable<Buffer>) {
        // Bytes sent into a blackhole are lost for good, and TCP cannot carry on past a hole. Nor does
        // anyone say so once the network is back: such a connection stays silent until its owner gives up.
        if (this.mode === 'blackhole' || (this.mode === 'deaf' && answers)) {
          for await (const lost of from as AsyncIterable<Buffer>) void lost;
          return;
        }
        if (this.link) await sleep(delayOf(this.link, chunk.length));
        if (!to.destroyed) to.write(chunk);
      }
      to.end();
    } catch {
      to.destroy();
    }
  }
}

function delayOf(link: Link, bytes: number): number {
  const [min, max] = link.latencyMs;
  const stall = Math.random() < link.stallChance ? link.stallMs : 0;
  return min + Math.random() * (max - min) + (bytes / link.bytesPerSecond) * 1000 + stall;
}

// Playwright's workers count up side by side, so each has a hundred ports of its own.
const firstPort = Number(process.env.AETHER_E2E_PORT ?? 0);
let nextPort = firstPort && firstPort + 100 * Number(process.env.TEST_PARALLEL_INDEX ?? 0);

/** Listen on a free loopback port: any, or the next one from AETHER_E2E_PORT on. */
export async function listen(server: Server): Promise<number> {
  for (;;) {
    const ok = await new Promise<boolean>((done, fail) => {
      const onError = (e: NodeJS.ErrnoException): void =>
        e.code === 'EADDRINUSE' ? done(false) : fail(e);
      server.once('error', onError);
      server.listen(nextPort && nextPort++, '127.0.0.1', () => {
        server.off('error', onError);
        done(true);
      });
    });
    if (ok) return (server.address() as { port: number }).port;
  }
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
