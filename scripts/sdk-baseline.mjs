// `yarn baseline` prints the numbers of docs/sdk-baseline.md: how big the SDK is, how long it takes
// over one message, and how much memory each reconnect leaves behind. It measures the built packages
// in Node, with a WebSocket that is only an object, so no network and no server is in the numbers.
import { gzipSync } from 'node:zlib';

import { CLOSE_TOKEN_ENDED, Room, webSocketTransport } from '@aether-rt/client';
import { ClientMessageSchema, ServerMessageSchema } from '@aether-rt/protocol';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { rolldown } from 'rolldown';

if (!globalThis.gc) throw new Error('run it with node --expose-gc');

// ===== size =====

/** Everything these packages export, minified and compressed, in kB. React is left out. */
async function gzipKB(...packages) {
  const code = packages.map((p) => `export * from '${p}';`).join('\n');
  const entry = {
    name: 'entry',
    resolveId: (id) => (id === 'entry' ? id : null),
    load: (id) => (id === 'entry' ? code : null),
  };
  const bundle = await rolldown({
    input: 'entry',
    plugins: [entry],
    external: [/^react(\/|$)/],
    logLevel: 'silent', // it warns about every 'use client'
  });
  const { output } = await bundle.generate({ format: 'es', minify: true });
  await bundle.close();
  return gzipSync(output.map((chunk) => chunk.code).join('')).length / 1000;
}

// ===== a server that is a function call away =====

const frame = (body) =>
  toBinary(ServerMessageSchema, create(ServerMessageSchema, { body })).slice().buffer;

/** The newest socket only: an old one must be free to go. */
let socket;
class FakeSocket {
  constructor() {
    socket = this;
    queueMicrotask(() => this.onopen?.());
  }
  send(data) {
    const { body } = fromBinary(ClientMessageSchema, data);
    if (body.case !== 'join') return;
    const value = { roomId: 'r', clientId: 'me', currentSeq: body.value.fromSeq };
    if (body.value.fromSeq === 0n) value.snapshot = { roomSeq: 0n };
    queueMicrotask(() => this.onmessage({ data: frame({ case: 'joined', value }) }));
  }
  close() {}
}

async function join() {
  const dial = () => webSocketTransport('ws://x', { WebSocketCtor: FakeSocket });
  const room = new Room({ roomId: 'r', dial, reconnectDelayMs: () => 0 });
  room.subscribe(() => undefined);
  room.subscribeEphemeral(() => undefined);
  await room.connect();
  return room;
}

// ===== time per message =====

const MESSAGES = 10_000;
const median = (xs) => xs.toSorted((a, b) => a - b)[Math.floor(xs.length / 2)];

/**
 * Microseconds from the socket's event to the last listener, the median of several runs. `applied` of
 * the messages must have changed the room.
 */
async function microseconds(message, applied) {
  const runs = [];
  for (let run = 0; run < 9; run++) {
    const room = await join();
    const frames = Array.from({ length: MESSAGES }, (_, i) => ({ data: frame(message(i)) }));
    const start = performance.now();
    for (const f of frames) socket.onmessage(f);
    runs.push(((performance.now() - start) * 1000) / MESSAGES);
    if (room.currentSeq() !== BigInt(applied)) throw new Error(`applied ${room.currentSeq()}`);
    room.close();
  }
  return median(runs.slice(2)); // the first two warm up
}
const value = new Uint8Array(100).fill(120);
const kvSet = (i) => ({
  case: 'event',
  value: {
    roomSeq: BigInt(i + 1),
    originClientId: 'someone',
    originClientSeq: BigInt(i + 1),
    body: { kind: { case: 'kvSet', value: { key: `key-${i % 100}`, value } } },
  },
});
const pointer = (i) => ({
  case: 'ephemeral',
  value: {
    roomId: 'r',
    originClientId: 'someone',
    body: {
      kind: {
        case: 'cursor',
        value: { participantId: 'someone', x: (i % 100) / 100, y: 0.5, slideIndex: 3 },
      },
    },
  },
});

// ===== memory per reconnect =====

async function heapBytes() {
  for (let i = 0; i < 4; i++) {
    await new Promise((r) => setTimeout(r, 20));
    globalThis.gc();
  }
  return process.memoryUsage().heapUsed;
}

const RECONNECTS = 2000;

/** Bytes kept per reconnect of one Room that lives on, for each half of the run. */
async function bytesPerReconnect() {
  const room = await join();
  const reconnect = async (times) => {
    for (let i = 0; i < times; i++) {
      const live = new Promise((done) => {
        const stop = room.subscribeConnection(() => {
          if (room.status() !== 'live') return;
          stop();
          done();
        });
      });
      socket.onclose({ code: i % 2 ? 1006 : CLOSE_TOKEN_ENDED, reason: '' });
      await live;
    }
  };
  await reconnect(1000); // compiled code and caches settle
  const heap = [await heapBytes()];
  for (let half = 0; half < 2; half++) {
    await reconnect(RECONNECTS);
    heap.push(await heapBytes());
  }
  room.close();
  return [heap[1] - heap[0], heap[2] - heap[1]].map((grown) => grown / RECONNECTS);
}

const core = await gzipKB('@aether-rt/client');
const both = await gzipKB('@aether-rt/client', '@aether-rt/react');
const kept = await bytesPerReconnect();
const rows = [
  ['Core (`client`, with `protocol` and the Protobuf runtime)', `${core.toFixed(1)} kB`],
  ['Core and hooks, without React', `${both.toFixed(1)} kB`],
  ['One durable event (100-byte value)', `${(await microseconds(kvSet, MESSAGES)).toFixed(1)} µs`],
  ['One pointer signal', `${(await microseconds(pointer, 0)).toFixed(1)} µs`],
  [
    `Kept per reconnect, two runs of ${RECONNECTS}`,
    `${kept.map((b) => b.toFixed(0)).join(' and ')} bytes`,
  ],
];
for (const [what, result] of rows) console.log(`| ${what} | ${result} |`);
