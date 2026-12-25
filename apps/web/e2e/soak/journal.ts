import { open, readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';

import { type Event, EventSchema } from '@aether/protocol';
import { fromBinary } from '@bufbuild/protobuf';

const HEADER = 12;
const FIXED = 17; // kind (1), epoch (8), seq (8)
const EVENT = 2;

/**
 * Follows a room's log in the server's own file (go/cmd/aether-e2e/filelog.go), so that neither the
 * SDK nor the server has a say, and the server does no work for it.
 */
export class Journal {
  private offset = 0;

  private constructor(readonly path: string) {}

  static async of(dataDir: string, room: string): Promise<Journal> {
    const name = `${base32(room)}.log`;
    if (!(await readdir(dataDir)).includes(name)) throw new Error(`no ${name} in ${dataDir}`);
    return new Journal(join(dataDir, name));
  }

  size = async (): Promise<number> => (await stat(this.path)).size;

  /** The events since the last call. A record that is still being written waits for the next one. */
  async read(): Promise<Event[]> {
    const file = await open(this.path);
    try {
      const { size } = await file.stat();
      const bytes = Buffer.alloc(Math.max(0, size - this.offset));
      const { bytesRead } = await file.read(bytes, 0, bytes.length, this.offset);
      const events: Event[] = [];
      let at = 0;
      while (at + HEADER <= bytesRead) {
        const end = at + HEADER + bytes.readUInt32LE(at + 4);
        if (end > bytesRead) break;
        if (bytes[at + HEADER] === EVENT)
          events.push(fromBinary(EventSchema, bytes.subarray(at + HEADER + FIXED, end)));
        at = end;
      }
      this.offset += at;
      return events;
    } finally {
      await file.close();
    }
  }
}

function base32(text: string): string {
  const bits = [...Buffer.from(text)].map((b) => b.toString(2).padStart(8, '0')).join('');
  return (bits.match(/.{1,5}/g) ?? [])
    .map((five) => 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567'[parseInt(five.padEnd(5, '0'), 2)])
    .join('');
}
