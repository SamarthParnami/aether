/** How a value is stored in a room's key/value state. Keep a codec's identity stable (module scope). */
export interface Codec<T> {
  /** May throw; nothing is written then, and the hook reports the error. */
  encode(value: T): Uint8Array;
  /** May throw on bytes it does not understand; the hook then reports the error, not the value. */
  decode(bytes: Uint8Array): T;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** The default codec: any JSON value. */
export const jsonCodec: Codec<unknown> = {
  encode: (value) => {
    const json = JSON.stringify(value) as string | undefined;
    if (json === undefined) throw new TypeError('not a JSON value; use null to clear a key');
    return encoder.encode(json);
  },
  decode: (bytes) => JSON.parse(decoder.decode(bytes)) as unknown,
};
