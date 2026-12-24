/** How a value is stored in a room's key/value state. Keep a codec's identity stable (module scope). */
export interface Codec<T> {
  encode(value: T): Uint8Array;
  /** May throw on bytes it does not understand; the hook then reports the error, not the value. */
  decode(bytes: Uint8Array): T;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** The default codec: any JSON value. */
export const jsonCodec: Codec<unknown> = {
  encode: (value) => encoder.encode(JSON.stringify(value)),
  decode: (bytes) => JSON.parse(decoder.decode(bytes)) as unknown,
};
