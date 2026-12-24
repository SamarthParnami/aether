/**
 * Browser signals that the network may have changed under an open socket.
 *
 * None of these mean "disconnected"; they mean "worth checking now rather than at the next
 * keepalive". A laptop that slept wakes with a socket that looks open and is long dead, and a
 * background tab's timers are throttled, so without this the user can be looking at a stale room.
 */
import type { Room } from './room.js';

/** Check the room's connection on every wake-up signal; returns a function that stops doing so. */
export function watchConnectivity(
  room: Pick<Room, 'checkConnection'>,
  win: Window = window,
): () => void {
  const check = (): void => room.checkConnection();
  const onVisibility = (): void => {
    if (win.document.visibilityState === 'visible') check();
  };
  // `offline` too: it turns a silent loss into a prompt "reconnecting" on screen.
  const events = ['online', 'offline', 'pageshow'] as const;
  for (const e of events) win.addEventListener(e, check);
  win.document.addEventListener('visibilitychange', onVisibility);
  return () => {
    for (const e of events) win.removeEventListener(e, check);
    win.document.removeEventListener('visibilitychange', onVisibility);
  };
}
