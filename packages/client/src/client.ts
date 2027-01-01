/**
 * Client — where the server is and how this app signs in, once per app. Every Room takes it in place
 * of a hand-made `dial`: `new Room({ client, roomId })`, or `<AetherProvider client={client}>` in React.
 */
import { watchConnectivity } from './browser.js';
import { NoTokenError, type Platform, platformWith, timeSince } from './platform.js';
import type { Room, RoomOptions } from './room.js';
import {
  CLOSE_TOKEN_ENDED,
  type Dialer,
  SignInRefusedError,
  type Transport,
  webSocketTransport,
} from './transport.js';

/** What {@link ClientOptions.getToken} may answer. `null` means that this user may not come in, or not any more. */
export type TokenAnswer =
  | string
  | {
      token: string;
      /** How long it lasts, counted from now. With it, a reconnect late in its life gets a new one. */
      expiresInSeconds?: number | undefined;
    }
  | null;

export interface ClientOptions {
  /** The server's WebSocket address, `wss://…/v1/ws`, without a token. */
  url: string;
  /**
   * Ask your backend for a token that lets this user into `roomId`. Called before the first connect,
   * and again when the one in hand no longer serves: for a reconnect, or while the class goes on, after
   * 70% to 85% of its life. The new one takes over on the open connection, so nobody is dropped. It has to
   * be for the same user. If it fails or throws then, the old one serves until it ends. `null` closes the room with a
   * {@link SignInRefusedError}, and nothing is tried again; so does throwing one. If it throws anything
   * else, the room keeps trying. Give the request a timeout of its own, below 10 seconds: by then the
   * room has given up on that dial and asks again.
   */
  getToken: (request: { roomId: string }) => TokenAnswer | Promise<TokenAnswer>;
  /** See {@link RoomOptions.platform}: here it counts for every Room of this client. */
  platform?: Partial<Platform>;
}

export interface Client {
  readonly platform: Platform;
  /** What its Rooms use unless they have a {@link RoomOptions.reconnectDelayMs} of their own. */
  readonly reconnectDelayMs?: RoomOptions['reconnectDelayMs'];
  /**
   * A Room calls this when it first connects, and what it returns once it is closed. In between, the
   * client has it check its connection whenever that may have changed.
   */
  attach(room: Room): () => void;
  /** A dialer for one Room. Each has a token of its own, so nobody joins on someone else's. */
  dialer(roomId: string): Dialer;
  /** Only if its Rooms share one connection: see {@link createSharedClient}. */
  readonly session?: Session;
}

/** To the server, all Rooms on one connection are one client. So they have these together. */
export interface Session {
  /** What the server derives the client_id from. */
  readonly nonce: string;
  /**
   * The number of the next write, in whatever Room. It lives and dies with the nonce: the server drops a
   * write whose number is not above the last one that it had from this client in that room, so a room that
   * is opened a second time must not start at 1 again.
   */
  nextSeq(): bigint;
}

interface Token {
  value: string;
  age: () => number;
  isFresh: () => boolean;
}

/**
 * Set up once, when the app starts; it connects to nothing by itself.
 *
 * A Room's token is used again for each reconnect during the first half of its life. It is dropped
 * when the server says that it ended, and when a dial that offered it fails: a refused token looks the
 * same as no network, in a browser as in Node, so the next attempt starts with a new one. It travels
 * in a header where the platform can send one, and in the address in a browser.
 */
export function createClient({ url, getToken, platform: own }: ClientOptions): Client {
  const platform = platformWith(own);

  const ask = async (roomId: string): Promise<Token> => {
    const age = timeSince(platform.now); // from before the call: the token is no younger than that
    const answer = await getToken({ roomId });
    if (answer == null) throw new SignInRefusedError('signed out');
    const { token, expiresInSeconds = Infinity } =
      typeof answer === 'string' ? { token: answer } : answer;
    if (typeof token !== 'string' || token === '')
      throw new NoTokenError('getToken gave no token: return a string, { token }, or null');
    return { value: token, age, isFresh: () => age() < (expiresInSeconds * 1000) / 2 };
  };

  const connect = (token: string, inHeader: boolean): Transport =>
    inHeader
      ? webSocketTransport(url, { headers: { Authorization: `Bearer ${token}` } })
      : webSocketTransport(
          `${url}${url.includes('?') ? '&' : '?'}access_token=${encodeURIComponent(token)}`,
        );

  return {
    platform,
    attach: (room) => watchConnectivity(room),
    dialer: (roomId) => {
      let token: Token | undefined;
      let offered: Token | undefined; // the last one that the server was shown
      const dropOffered = (): void => {
        if (token === offered) token = undefined;
      };
      return (context) => {
        // It stays in `lastClose` until a dial succeeds, so it can be about an older token than ours.
        if (context?.lastClose?.code === CLOSE_TOKEN_ENDED) dropOffered();
        let socket: Transport | undefined;
        let closed = false;
        return {
          open: async (handlers) => {
            // Kept even if this dial was given up meanwhile: a slow sign-in then serves the next one.
            if (!token?.isFresh()) token = await ask(roomId);
            if (closed) throw new Error('transport: closed before open');
            const mine = (offered = token);
            // The Room's own platform decides, if it has one: it opens the socket too.
            socket = connect(mine.value, (handlers.sendsHeaders ?? platform.sendsHeaders)());
            try {
              await socket.open(handlers);
            } catch (err) {
              if (token === mine) token = undefined;
              throw err;
            }
          },
          send: (data) => {
            if (!socket) throw new Error('transport: send before open');
            socket.send(data);
          },
          close: () => {
            closed = true;
            socket?.close();
          },
          tokens: {
            age: () => offered?.age() ?? 0,
            next: async () => {
              token = offered = await ask(roomId);
              return token.value;
            },
            refused: dropOffered,
          },
        };
      };
    },
  };
}
