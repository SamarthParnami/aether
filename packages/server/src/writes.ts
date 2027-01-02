import type { JsonObject } from '@bufbuild/protobuf';

import { invalid } from './error.js';

/** What a backend can write into a room, whether it is in there or not. */
export interface RoomWrites<Options extends unknown[]> {
  /** Turns the room to a slide. `slideIndex` counts from 0. */
  setSlide(slide: { deckId: string; slideIndex: number }, ...options: Options): Promise<void>;
  /** Mutes somebody, or lets them speak again. */
  setMuted(participantId: string, muted: boolean, ...options: Options): Promise<void>;
  /** Raises somebody's hand, or lowers it. */
  setHand(participantId: string, raised: boolean, ...options: Options): Promise<void>;
  /**
   * Takes somebody out of the room: their connections are closed, and the room refuses them from then
   * on, whatever token they have. Their app gets a `RemovedError`. Stop making tokens for them as well,
   * or they can still enter other rooms.
   */
  removeParticipant(participantId: string, ...options: Options): Promise<void>;
  /** Lets somebody back in who was removed. Their app has to open the room again. */
  readmitParticipant(participantId: string, ...options: Options): Promise<void>;
  /** Sets a value of your own, which everybody in the room can read. A text is stored as UTF-8. */
  setValue(key: string, value: string | Uint8Array, ...options: Options): Promise<void>;
}

/** All of them, through the one function that sends an `EventBody`, as Protobuf writes it in JSON. */
export function writes<Options extends unknown[]>(
  write: (event: JsonObject, ...options: Options) => Promise<void>,
): RoomWrites<Options> {
  return {
    setSlide: async (slide, ...options) => {
      const { deckId, slideIndex } = slide ?? {};
      // Aether takes a field that is not there for its zero value: the wrong slide, and no error.
      if (typeof deckId !== 'string') throw invalid('deckId must be a string');
      if (!isCount(slideIndex)) throw invalid('slideIndex must be a whole number from 0 up');
      await write({ slideSet: { deckId, slideIndex } }, ...options);
    },
    setMuted: async (participantId, muted, ...options) => {
      about(participantId, muted);
      await write({ muteSet: { participantId, muted } }, ...options);
    },
    setHand: async (participantId, raised, ...options) => {
      about(participantId, raised);
      await write({ handRaise: { participantId, raised } }, ...options);
    },
    removeParticipant: async (participantId, ...options) => {
      about(participantId, true);
      await write({ removalSet: { participantId, removed: true } }, ...options);
    },
    readmitParticipant: async (participantId, ...options) => {
      about(participantId, false);
      await write({ removalSet: { participantId, removed: false } }, ...options);
    },
    setValue: async (key, value, ...options) => {
      if (typeof key !== 'string' || key === '') throw invalid('key must be a text');
      if (typeof value !== 'string' && !(value instanceof Uint8Array))
        throw invalid('value must be a string or a Uint8Array');
      await write({ kvSet: { key, value: Buffer.from(value).toString('base64') } }, ...options);
    },
  };
}

const isCount = (n: unknown): n is number =>
  Number.isInteger(n) && (n as number) >= 0 && (n as number) <= 0xffff_ffff;

function about(participantId: string, value: boolean): void {
  if (typeof participantId !== 'string' || participantId === '')
    throw invalid('participantId is missing');
  if (typeof value !== 'boolean') throw invalid('it takes true or false');
}
