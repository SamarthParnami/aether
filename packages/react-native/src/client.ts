import {
  backoff,
  type Client,
  type ClientOptions,
  createClient as createCoreClient,
  type Dialer,
  platformWith,
} from '@aether-rt/client';
import { Platform as ReactNative } from 'react-native';

import { Background, type BackgroundMode, phone } from './background.js';

export interface NativeClientOptions extends ClientOptions {
  background?: {
    /** Close the connection after this long in the background, in ms. Default 30000; Infinity never does. */
    closeAfterMs?: number;
  };
}

export interface NativeClient extends Client {
  /**
   * `stay` while class audio plays: the connection is kept in the background. `close`, the default,
   * lets go of it after `background.closeAfterMs`, counted from now if the app is there already.
   */
  setBackground(mode: BackgroundMode): void;
}

/** Longest wait between two tries. React Native does not say when the network is back. */
const ON_SCREEN_MS = 2000;
const IN_BACKGROUND_MS = 5000;

/**
 * `createClient` of `@aether-rt/client`, for an app that goes to the background and comes back.
 *
 * In a browser, through react-native-web, it is that very client, and `setBackground` does nothing.
 */
export function createClient({ background = {}, ...options }: NativeClientOptions): NativeClient {
  if (ReactNative.OS === 'web')
    return { ...createCoreClient(options), setBackground: () => undefined };

  const { closeAfterMs = 30_000 } = background;
  const platform = platformWith(options.platform, platformWith(phone));
  const rooms = new Background(platform, closeAfterMs);
  const own = options.platform?.onClosing;
  const client = createCoreClient({
    ...options,
    // With the default port written out, Origin and Host differ by it, and the server refuses that.
    url: options.url.replace(
      /^(wss:\/\/[^/?]+):443(?=[/?]|$)|^(ws:\/\/[^/?]+):80(?=[/?]|$)/,
      '$1$2',
    ),
    platform: { ...platform, ...(!own && { onClosing: (fn) => rooms.onClosing(fn) }) },
  });
  const [onScreen, inBackground] = [backoff(ON_SCREEN_MS), backoff(IN_BACKGROUND_MS)];

  return {
    ...client,
    reconnectDelayMs: (attempt) =>
      platform.inBackground() ? inBackground(attempt) : onScreen(attempt),
    attach: (room) => rooms.attach(room),
    dialer: (roomId): Dialer => {
      const dial = client.dialer(roomId);
      return (context) => {
        const transport = dial(context);
        return {
          ...transport,
          open: (handlers) =>
            transport.open({
              ...handlers,
              onMessage: (data) => {
                rooms.look(); // Android stops timers in the background, but messages still arrive
                handlers.onMessage(data);
              },
            }),
        };
      };
    },
    setBackground: (mode) => rooms.setMode(mode),
  };
}
