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

/** A WebSocket that someone opened through the proxy. */
export interface Handshake {
  /** Lower-case names. A token is not kept: `Bearer <token>` stands for one of the right form. */
  headers: Record<string, string>;
  /** The path and query, likewise without the token. */
  path: string;
  openedAt: number;
  /** When the client was last heard, until the server let go. */
  heardAt: number;
  /** When the server let go of it, if the client had not done so before. */
  droppedAt: number | undefined;
  /** When the client had let go of it, too. One that stands still does not, until it may run again. */
  closedAt: number | undefined;
}

/**
 * Whether the server gave up on a client that it no longer heard. If the client hangs up, the server lets go
 * right after the client's last word.
 */
export const wasGivenUp = ({ heardAt, droppedAt }: Handshake): boolean =>
  droppedAt !== undefined && droppedAt - heardAt > 5000;

/** What both directions of one connection know. */
interface Seen {
  handshake: Handshake | undefined;
}

/** Of a WebSocket's request, if that is what these bytes start with. */
function readHandshake(chunk: Buffer): Handshake | undefined {
  const [head = ''] = chunk.toString('latin1').split('\r\n\r\n', 1);
  const [request = '', ...lines] = head.split('\r\n');
  const path = /^GET (\S+) HTTP\/1\.1$/.exec(request)?.[1];
  if (!path) return undefined;
  const headers = Object.fromEntries(
    lines.map((line) => {
      const at = line.indexOf(':');
      return [line.slice(0, at).toLowerCase(), line.slice(at + 1).trim()];
    }),
  );
  if (headers.upgrade?.toLowerCase() !== 'websocket') return undefined;
  const JWT = /[\w-]+\.[\w-]+\.[\w-]+$/;
  if (headers.authorization) headers.authorization = headers.authorization.replace(JWT, '<token>');
  return {
    headers,
    path: path.replace(JWT, '<token>'),
    openedAt: Date.now(),
    heardAt: Date.now(),
    droppedAt: undefined,
    closedAt: undefined,
  };
}

/**
 * One client's internet connection: a TCP proxy in front of the page and the WebSocket, which can be
 * made to fail in the ways real networks do. TCP hides loss, so loss appears as pauses.
 */
export class FaultProxy {
  /** Every connection ever accepted, so a test can count reconnects. */
  accepted = 0;
  /** When the first of them came. */
  firstAt: number | undefined;
  /** Every WebSocket ever asked for, whether the server let it in or not. */
  readonly handshakes: Handshake[] = [];
  private mode: Mode = 'pass';
  private link: Link | undefined;
  private readonly pairs = new Set<[Socket, Socket]>();

  private constructor(
    private readonly server: Server,
    readonly port: number,
  ) {}

  static async start(targetPort: number): Promise<FaultProxy> {
    const server = createServer({ allowHalfOpen: false });
    await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
    const proxy = new FaultProxy(server, (server.address() as { port: number }).port);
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
    this.firstAt ??= Date.now();
    if (this.mode === 'refuse') return void client.resetAndDestroy();
    const target = connect(targetPort, '127.0.0.1');
    const pair: [Socket, Socket] = [client, target];
    const seen: Seen = { handshake: undefined };
    this.pairs.add(pair);
    for (const [from, to] of [pair, [target, client] as const]) {
      from.setNoDelay(true);
      from.on('error', () => undefined);
      from.on('close', () => {
        if (to.destroyed) this.pairs.delete(pair);
      });
      void this.pump(from, to, from === target, seen);
    }
  }

  /** Bytes first, then the hang-up: a close must not overtake data that is still on its way. */
  private async pump(from: Socket, to: Socket, answers: boolean, seen: Seen): Promise<void> {
    const dropped = () => {
      if (seen.handshake && !to.readableEnded && !to.destroyed)
        seen.handshake.droppedAt ??= Date.now();
    };
    // A reset has no `end`. By its `close` the client is gone too, through the `catch` below.
    if (answers) for (const end of ['end', 'error']) from.once(end, dropped);
    try {
      for await (const chunk of from as AsyncIterable<Buffer>) {
        // Not only in the first bytes: a phone may use the connection of an earlier request again.
        if (!answers && !seen.handshake && (seen.handshake = readHandshake(chunk))) {
          const mine = seen.handshake;
          this.handshakes.push(mine);
          from.once('close', () => (mine.closedAt = Date.now()));
        }
        if (!answers && seen.handshake && !seen.handshake.droppedAt)
          seen.handshake.heardAt = Date.now();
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

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
