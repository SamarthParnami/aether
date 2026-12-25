import { SignInRefusedError, type Transport, type TransportHandlers } from '@aether/client';
import {
  type ClassroomState,
  classroomToRoomState,
  type ClientMessage,
  ClientMessageSchema,
  emptyClassroom,
  type EphemeralBody,
  type EventBody,
  foldClassroom,
  NackReason,
  type ServerMessage,
  ServerMessageSchema,
} from '@aether/protocol';
import { create, fromBinary, type MessageInitShape, toBinary } from '@bufbuild/protobuf';

type Reply = MessageInitShape<typeof ServerMessageSchema>['body'];

interface LogEntry {
  origin: string;
  originSeq: bigint;
  body: EventBody;
}

/**
 * A room server in memory: a log, per-client dedup, resume from a cursor, snapshots for fresh joins,
 * and fan-out as the ack. Enough to run the hooks against real recovery without a network. The
 * browser tests run against the real Go server; this one is for unit tests.
 */
export class FakeServer {
  readonly rooms = new Map<string, LogEntry[]>();
  readonly sockets: FakeSocket[] = [];
  /** Return a reason to refuse a commit. */
  refuse: ((body: EventBody, clientId: string) => NackReason | undefined) | undefined;
  /** An Error code to answer every Join with. */
  refuseJoin: string | undefined;
  /** While false, commits are swallowed: neither stored nor answered. */
  commits = true;
  /** While false, dials fail. */
  up = true;
  /** What `Joined` tells clients about presence; 0 is an older server that says nothing. */
  /** 0 is a server from before the interval: it refuses a presence message that carries one. */
  presenceIntervalSeconds = 30;
  longestPresenceInterval = 120;
  /** While true, every sign-in is refused for good. */
  refuseSignIn = false;

  dial = (): Transport => {
    const s = new FakeSocket(this);
    this.sockets.push(s);
    return s;
  };

  /** Sockets that are open now. */
  open(): FakeSocket[] {
    return this.sockets.filter((s) => s.isOpen);
  }
  /** Drop every connection; the log survives. */
  dropAll(): void {
    for (const s of this.open()) s.drop();
  }
  log(roomId: string): LogEntry[] {
    let log = this.rooms.get(roomId);
    if (!log) this.rooms.set(roomId, (log = []));
    return log;
  }
  /** Append as someone else and fan out. */
  append(roomId: string, body: EventBody, origin = 'server', originSeq = 0n): void {
    const log = this.log(roomId);
    log.push({ origin, originSeq, body });
    for (const s of this.open()) if (s.roomId === roomId) s.sendEvent(log.length);
  }
  ephemeral(roomId: string, originClientId: string, body: EphemeralBody): void {
    for (const s of this.open())
      if (s.roomId === roomId)
        s.push({ case: 'ephemeral', value: { roomId, originClientId, body } });
  }
}

export class FakeSocket implements Transport {
  isOpen = false;
  roomId: string | undefined;
  clientId = '';
  readonly received: ClientMessage[] = [];
  private handlers: TransportHandlers | undefined;

  constructor(private readonly server: FakeServer) {}

  open(handlers: TransportHandlers): Promise<void> {
    if (!this.server.up) return Promise.reject(new Error('server is down'));
    if (this.server.refuseSignIn) return Promise.reject(new SignInRefusedError());
    this.handlers = handlers;
    this.isOpen = true;
    return Promise.resolve();
  }
  close(): void {
    this.isOpen = false;
  }
  drop(): void {
    this.isOpen = false;
    this.handlers?.onClose();
  }
  send(data: Uint8Array): void {
    if (!this.isOpen) return;
    const m = fromBinary(ClientMessageSchema, data);
    this.received.push(m);
    queueMicrotask(() => this.handle(m)); // even if closed by then: a real socket flushes first
  }
  push(body: Reply): void {
    if (!this.isOpen) return;
    const m: ServerMessage = create(ServerMessageSchema, body ? { body } : {});
    this.handlers?.onMessage(toBinary(ServerMessageSchema, m));
  }
  sendEvent(roomSeq: number): void {
    const roomId = this.roomId ?? '';
    const e = this.server.log(roomId)[roomSeq - 1];
    if (!e) throw new Error(`no event ${roomSeq}`);
    this.push({
      case: 'event',
      value: {
        roomSeq: BigInt(roomSeq),
        originClientId: e.origin,
        originClientSeq: e.originSeq,
        body: e.body,
      },
    });
  }

  private handle({ body }: ClientMessage): void {
    switch (body.case) {
      case 'ping':
        this.push({ case: 'pong', value: { id: body.value.id } });
        break;
      case 'join': {
        const { roomId, fromSeq, sessionNonce } = body.value;
        if (this.server.refuseJoin) {
          this.push({ case: 'error', value: { code: this.server.refuseJoin, message: 'no' } });
          break;
        }
        const log = this.server.log(roomId);
        this.roomId = roomId;
        this.clientId = `c-${sessionNonce}`;
        const currentSeq = BigInt(log.length);
        const { presenceIntervalSeconds } = this.server;
        const base = { roomId, clientId: this.clientId, currentSeq, presenceIntervalSeconds };
        if (fromSeq > 0n) {
          this.push({ case: 'joined', value: base });
          for (let seq = Number(fromSeq) + 1; seq <= log.length; seq++) this.sendEvent(seq);
          break;
        }
        let classroom: ClassroomState = emptyClassroom();
        const entries: Record<string, Uint8Array> = {};
        for (const e of log) {
          classroom = foldClassroom(classroom, e.body);
          if (e.body.kind.case === 'kvSet')
            entries[e.body.kind.value.key] = e.body.kind.value.value;
        }
        const state = { ...classroomToRoomState(classroom), entries };
        const lastClientSeq = log
          .filter((e) => e.origin === this.clientId)
          .reduce((max, e) => (e.originSeq > max ? e.originSeq : max), 0n);
        const snapshot = { roomSeq: currentSeq, state };
        this.push({ case: 'joined', value: { ...base, snapshot, lastClientSeq } });
        break;
      }
      case 'commit': {
        const { roomId, clientSeq, body: event } = body.value;
        if (!event || !this.server.commits) break;
        const reason = this.server.refuse?.(event, this.clientId);
        if (reason !== undefined) {
          this.push({ case: 'nack', value: { roomId, clientSeq, reason } });
          break;
        }
        const seen = this.server
          .log(roomId)
          .some((e) => e.origin === this.clientId && e.originSeq >= clientSeq);
        if (!seen) this.server.append(roomId, event, this.clientId, clientSeq);
        break;
      }
      case 'broadcast': {
        const { roomId, body: signal } = body.value;
        if (!signal) break;
        const seconds = signal.kind.case === 'presence' ? signal.kind.value.intervalSeconds : 0;
        const { presenceIntervalSeconds: usual, longestPresenceInterval: longest } = this.server;
        if (seconds > (usual && longest)) {
          const reason = usual ? NackReason.INVALID : NackReason.PERMISSION_DENIED;
          this.push({ case: 'nack', value: { roomId, clientSeq: 0n, reason } });
        } else this.server.ephemeral(roomId, this.clientId, signal);
        break;
      }
      default:
        break;
    }
  }
}
