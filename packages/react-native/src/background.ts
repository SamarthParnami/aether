import { type Platform, type Room, timeSince } from '@aether-rt/client';
import { AppState } from 'react-native';

/** What AppState can tell. `inactive` is iOS on its way in or out, or under the Control Center: on screen. */
export const phone = {
  inBackground: () => AppState.currentState === 'background',
  onBackground: (fn) => onState('background', fn),
  onForeground: (fn) => onState('active', fn),
} satisfies Partial<Platform>;

function onState(wanted: string, fn: () => void): () => void {
  const subscription = AppState.addEventListener('change', (state) => {
    if (state === wanted) fn();
  });
  return () => subscription.remove();
}

/** While in the background: `close` lets go of the connection after a while, `stay` keeps it. */
export type BackgroundMode = 'close' | 'stay';

/**
 * Closes the connections of its Rooms once the app has been out of sight for `closeAfterMs`, and
 * opens them again when it is back.
 *
 * A timer cannot do that alone. iOS stops the whole app after a few seconds, and React Native on
 * Android stops its timers (but not its events) as soon as the app is out of sight. So the time is
 * looked at whenever anything runs: the timer, a message, or the return.
 */
export class Background {
  private readonly rooms = new Set<Room>();
  private readonly look = (): void => {
    if (this.away && this.away() >= this.closeAfterMs) this.sleep();
  };
  private readonly goodbyes = new Set<() => void>();
  private stops: (() => void)[] = [];
  private mode: BackgroundMode = 'close';
  private away: (() => number) | undefined; // ms out of sight, while that counts
  private timer: ReturnType<typeof setTimeout> | undefined;
  private asleep = false;

  constructor(
    private readonly platform: Platform,
    private readonly closeAfterMs: number,
  ) {}

  /** For {@link Platform.onClosing}: `fn` runs just before the connections are closed. */
  onClosing(fn: () => void): () => void {
    const goodbye = (): void => fn(); // one of its own, so that the same `fn` can be passed twice
    this.goodbyes.add(goodbye);
    return () => void this.goodbyes.delete(goodbye);
  }

  attach(room: Room): () => void {
    if (this.rooms.size === 0)
      this.stops = [
        this.platform.onBackground(() => this.count()),
        this.platform.onForeground(() => this.wake()),
      ];
    this.rooms.add(room);
    // Android stops timers in the background, but messages still arrive.
    const deaf = [room.subscribe(this.look), room.subscribeEphemeral(this.look)];
    if (this.asleep) room.pause();
    else if (this.platform.inBackground()) this.count(); // started there, by a notification
    return () => {
      for (const stop of deaf) stop();
      this.rooms.delete(room);
      if (this.asleep) room.resume(); // it may go on with another client
      if (this.rooms.size > 0) return;
      for (const stop of this.stops) stop();
      this.stopCounting();
      this.asleep = false;
    };
  }

  setMode(mode: BackgroundMode): void {
    if (mode === this.mode) return;
    this.mode = mode;
    if (mode === 'close') {
      if (this.rooms.size > 0 && this.platform.inBackground()) this.count();
    } else {
      this.stopCounting();
      if (this.asleep) this.resume(); // the audio started in the background
    }
  }

  private count(): void {
    if (this.mode === 'stay' || this.away || this.asleep) return;
    this.away = timeSince(this.platform.now);
    // setTimeout fires at once for a delay that it cannot represent.
    if (this.closeAfterMs <= 0x7fffffff)
      this.timer = setTimeout(() => this.sleep(), this.closeAfterMs);
  }

  private stopCounting(): void {
    clearTimeout(this.timer);
    this.timer = this.away = undefined;
  }

  private sleep(): void {
    this.stopCounting();
    for (const goodbye of [...this.goodbyes])
      try {
        goodbye();
      } catch (err) {
        queueMicrotask(() => {
          throw err; // the app's own mistake: it surfaces, and the connection is closed all the same
        });
      }
    this.pause();
  }

  private wake(): void {
    // Nothing ran while it was time to close: the connection is as good as dead, so don't ask it.
    if (this.away && this.away() >= this.closeAfterMs) this.pause();
    this.stopCounting();
    if (this.asleep) this.resume();
    else for (const room of this.rooms) room.checkConnection();
  }

  private pause(): void {
    this.asleep = true;
    // Each Room tells the app, which may say `stay` there and then: so look again before each.
    for (const room of this.rooms) if (this.asleep) room.pause();
  }

  private resume(): void {
    this.asleep = false;
    for (const room of this.rooms) room.resume();
  }
}
