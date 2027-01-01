/**
 * Signals that the network may have changed under an open socket.
 *
 * None of these mean "disconnected"; they mean "worth checking now rather than at the next
 * keepalive". A laptop that slept wakes with a socket that looks open and is long dead, and a
 * background tab's timers are throttled, so without this the user can be looking at a stale room.
 */
import { defaultPlatform, pageLifecycle } from './platform.js';
import type { Room } from './room.js';

/**
 * Check the room's connection on every wake-up signal of its platform, or of `win` if that is given;
 * returns a function that stops doing so.
 */
export function watchConnectivity(
  room: Pick<Room, 'checkConnection'> & Partial<Pick<Room, 'platform'>>,
  win?: Window,
): () => void {
  const { onForeground } = win ? pageLifecycle(win) : (room.platform ?? defaultPlatform);
  return onForeground(() => room.checkConnection());
}
