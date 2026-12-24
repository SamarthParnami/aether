import { describe, expect, it } from 'vitest';

import { dyteProvider } from './dyte.js';
import { liveKitProvider } from './livekit.js';
import { RedundantMedia, type RedundantMediaOptions } from './redundant.js';
import { flush, ManualClock } from './testing/clock.js';
import { type FakeClient, FakeDyteClient, FakeLiveKitRoom, VendorGates } from './testing/fakes.js';

const GRACE = 8000;
const TIMEOUT = 15000;
const RETRY = 1000;

/** The real adapters over fake vendors, so provider and controller races are tested together. */
function rig(overrides: Partial<RedundantMediaOptions> = {}) {
  const clock = new ManualClock();
  const gates = { livekit: new VendorGates(), dyte: new VendorGates() };
  const clients = { livekit: [] as FakeLiveKitRoom[], dyte: [] as FakeDyteClient[] };
  const errors: string[] = [];
  const media = new RedundantMedia({
    primary: liveKitProvider({
      createRoom: () => {
        const room = new FakeLiveKitRoom(gates.livekit);
        clients.livekit.push(room);
        return room;
      },
    }),
    standby: dyteProvider({
      createClient: (token) => {
        const client = new FakeDyteClient(gates.dyte, token);
        clients.dyte.push(client);
        return Promise.resolve(client);
      },
    }),
    credentials: (provider) => ({ url: 'wss://sfu.test', token: provider }),
    graceMs: GRACE,
    connectTimeoutMs: TIMEOUT,
    retryDelayMs: () => RETRY,
    onError: (e) => errors.push(e.message),
    schedule: clock.schedule,
    ...overrides,
  });
  const inRoom = (): string[] =>
    (['livekit', 'dyte'] as const).flatMap((name) =>
      (clients[name] as FakeClient[]).filter((c) => c.inRoom).map(() => name),
    );
  const last = (name: 'livekit' | 'dyte'): FakeClient => {
    const client = clients[name].at(-1);
    if (!client) throw new Error(`no ${name} client`);
    return client;
  };
  return { media, clock, gates, clients, errors, inRoom, last };
}

async function started(overrides?: Partial<RedundantMediaOptions>) {
  const r = rig(overrides);
  r.media.start();
  await flush();
  expect(r.media.getSnapshot().state).toBe('connected');
  return r;
}

describe('RedundantMedia: suggesting a failover', () => {
  it('starts on the primary only', async () => {
    const { media, inRoom, clock } = await started();
    expect(media.getSnapshot()).toMatchObject({ active: 'livekit', epoch: 0, state: 'connected' });
    expect(inRoom()).toEqual(['livekit']);
    expect(clock.pending).toBe(0);
  });

  it('suggests after the grace period, and does not move by itself', async () => {
    const { media, clock, last, clients } = await started();
    last('livekit').drop();
    await clock.advance(GRACE - 1);
    expect(media.getSnapshot()).toMatchObject({
      state: 'reconnecting',
      failoverSuggested: undefined,
    });
    await clock.advance(1);
    expect(media.getSnapshot().failoverSuggested).toEqual({ provider: 'dyte', epoch: 1 });
    await clock.advance(GRACE * 10);
    expect(media.getSnapshot().active).toBe('livekit');
    expect(clients.dyte).toHaveLength(0);
  });

  it('suggests nothing for a blip, and withdraws the suggestion on recovery', async () => {
    const { media, clock, last } = await started();
    last('livekit').drop();
    await clock.advance(GRACE - 1);
    last('livekit').recover();
    await clock.advance(GRACE);
    expect(media.getSnapshot().failoverSuggested).toBeUndefined();

    last('livekit').drop();
    await clock.advance(GRACE);
    expect(media.getSnapshot().failoverSuggested).toBeDefined();
    last('livekit').recover();
    await flush();
    expect(media.getSnapshot().failoverSuggested).toBeUndefined();
  });

  it('counts the grace period from the first failure, across retries', async () => {
    const { media, clock, gates, errors } = rig();
    gates.livekit.join.failWith(new Error('refused'));
    media.start();
    await clock.advance(GRACE);
    expect(media.getSnapshot()).toMatchObject({
      state: 'connecting',
      failoverSuggested: { provider: 'dyte', epoch: 1 },
    });
    expect(errors.length).toBeGreaterThan(2);
  });

  it('keeps retrying the active provider with fresh credentials', async () => {
    const asked: string[] = [];
    const { media, clock, last, clients } = await started({
      credentials: (p) => {
        asked.push(p);
        return Promise.resolve({ url: 'wss://sfu.test', token: p });
      },
    });
    last('livekit').end('failed');
    await clock.advance(RETRY - 1);
    expect(clients.livekit).toHaveLength(1);
    await clock.advance(1);
    expect(media.getSnapshot().state).toBe('connected');
    expect(asked).toEqual(['livekit', 'livekit']);
  });

  it('gives up on a hanging attempt and tries again', async () => {
    const { media, clock, gates, errors, inRoom, clients } = rig();
    gates.livekit.join.close();
    media.start();
    await clock.advance(TIMEOUT);
    expect(errors).toEqual(['media: livekit connect timed out']);
    await clock.advance(RETRY);
    expect(clients.livekit).toHaveLength(2);
    gates.livekit.join.open(); // both attempts now succeed; only the current one may stay
    await flush();
    expect(inRoom()).toEqual(['livekit']);
    expect(clients.livekit[0]?.inRoom).toBe(false);
  });

  it('does not reconnect or suggest once the user was removed', async () => {
    const { media, clock, last, clients } = await started();
    last('livekit').end('removed');
    await clock.advance(GRACE * 10);
    expect(media.getSnapshot()).toMatchObject({ state: 'removed', failoverSuggested: undefined });
    expect(media.setActive('dyte', 1)).toBe(true);
    await flush();
    expect(clients.livekit).toHaveLength(1);
    expect(clients.dyte).toHaveLength(0);

    media.start();
    await flush();
    expect(media.getSnapshot()).toMatchObject({ state: 'connected', active: 'dyte' });
  });

  it('survives failing credentials after a removal', async () => {
    let fail = false;
    const { media, clock, last } = await started({
      credentials: () => {
        if (fail) throw new Error('token service down');
        return { url: 'wss://sfu.test', token: 't' };
      },
    });
    last('livekit').end('removed');
    fail = true;
    media.start();
    await flush();
    expect(media.getSnapshot().state).toBe('connecting');
    fail = false;
    await clock.advance(RETRY);
    expect(media.getSnapshot().state).toBe('connected');
  });
});

describe('RedundantMedia: switching', () => {
  it('moves to the named provider and leaves the old one', async () => {
    const { media, inRoom, last } = await started();
    const old = last('livekit');
    expect(media.setActive('dyte', 1)).toBe(true);
    expect(media.getSnapshot()).toMatchObject({ active: 'dyte', epoch: 1, state: 'connecting' });
    await flush();
    expect(media.getSnapshot().state).toBe('connected');
    expect(inRoom()).toEqual(['dyte']);
    expect(old.listenerCount).toBe(0);
  });

  it('ignores stale and repeated epochs', async () => {
    const { media, inRoom, clients } = await started();
    media.setActive('dyte', 5);
    await flush();
    for (const epoch of [5, 4, 0, NaN]) expect(media.setActive('livekit', epoch)).toBe(false);
    await flush();
    expect(media.getSnapshot()).toMatchObject({ active: 'dyte', epoch: 5 });
    expect(inRoom()).toEqual(['dyte']);
    expect(clients.livekit).toHaveLength(1);
  });

  it('lets a room settle rival suggestions: the first one in the log wins', async () => {
    const { media, clock, last } = await started();
    last('livekit').drop();
    await clock.advance(GRACE);
    const s = media.getSnapshot().failoverSuggested;
    if (!s) throw new Error('expected a suggestion');
    expect(media.setActive(s.provider, s.epoch)).toBe(true);
    expect(media.setActive(s.provider, s.epoch)).toBe(false);
    await flush();
    expect(media.getSnapshot()).toMatchObject({ state: 'connected', failoverSuggested: undefined });
  });

  it('keeps the connection when a newer epoch names the same provider', async () => {
    const { media, clock, last, clients } = await started();
    media.setActive('livekit', 1);
    await flush();
    expect(clients.livekit).toHaveLength(1);

    last('livekit').drop();
    await clock.advance(GRACE);
    media.setActive('livekit', 2); // the room chose to stay: wait a full grace before asking again
    expect(media.getSnapshot().failoverSuggested).toBeUndefined();
    await clock.advance(GRACE);
    expect(media.getSnapshot().failoverSuggested).toEqual({ provider: 'dyte', epoch: 3 });
  });

  it('applies a choice made before start', async () => {
    const { media, inRoom } = rig();
    media.setActive('dyte', 3);
    expect(media.getSnapshot().state).toBe('idle');
    media.start();
    await flush();
    expect(inRoom()).toEqual(['dyte']);
  });

  it('rejects an unknown provider or two with the same name', () => {
    const { media } = rig();
    expect(() => media.setActive('zoom', 1)).toThrow('unknown provider');
    const provider = liveKitProvider({ createRoom: () => new FakeLiveKitRoom(new VendorGates()) });
    expect(() => rig({ primary: provider, standby: provider })).toThrow('different names');
  });

  it('is not held up by an old provider that never finishes leaving', async () => {
    const { media, gates } = await started();
    gates.livekit.leave.close();
    media.setActive('dyte', 1);
    await flush();
    expect(media.getSnapshot().state).toBe('connected');
  });

  it('reports an old provider that fails to leave', async () => {
    const { media, gates, errors } = await started();
    gates.livekit.leave.failWith(new Error('leave failed'));
    media.setActive('dyte', 1);
    await flush();
    expect(errors).toEqual(['leave failed']);
  });

  it('leaves no one behind when switched during a connect', async () => {
    const { media, gates, inRoom, errors } = rig();
    gates.livekit.join.close();
    media.start();
    await flush();
    media.setActive('dyte', 1);
    gates.livekit.join.open();
    await flush();
    expect(inRoom()).toEqual(['dyte']);
    expect(errors).toEqual([]);
  });

  it('ends on the last choice when switched during a switch', async () => {
    const { media, gates, inRoom, clients } = await started();
    gates.dyte.join.close();
    media.setActive('dyte', 1);
    await flush();
    media.setActive('livekit', 2);
    media.setActive('dyte', 3);
    media.setActive('livekit', 4);
    await flush();
    gates.dyte.join.open();
    await flush();
    expect(inRoom()).toEqual(['livekit']);
    expect(clients.livekit.at(-1)?.inRoom).toBe(true);
    expect(media.getSnapshot()).toMatchObject({ active: 'livekit', epoch: 4, state: 'connected' });
  });

  it('does not connect with credentials that arrive after a switch', async () => {
    let deliver = (): void => {};
    const { media, clients, inRoom } = rig({
      credentials: (p) =>
        p === 'dyte'
          ? { token: p }
          : new Promise((resolve) => (deliver = () => resolve({ url: 'wss://x', token: p }))),
    });
    media.start();
    media.setActive('dyte', 1);
    await flush();
    deliver();
    await flush();
    expect(clients.livekit).toHaveLength(0);
    expect(inRoom()).toEqual(['dyte']);
  });

  it('retries a failed switch target, and can suggest going back', async () => {
    const { media, clock, gates, inRoom } = await started();
    gates.dyte.join.failWith(new Error('dyte is down too'));
    media.setActive('dyte', 1);
    await clock.advance(GRACE);
    expect(media.getSnapshot().failoverSuggested).toEqual({ provider: 'livekit', epoch: 2 });
    gates.dyte.join.failWith(undefined);
    await clock.advance(RETRY);
    expect(inRoom()).toEqual(['dyte']);
    expect(media.getSnapshot().failoverSuggested).toBeUndefined();
  });
});

describe('RedundantMedia: what the user had on', () => {
  it('republishes on the new provider, once', async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    await media.publish('camera');
    await media.unpublish('camera');
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').sending).toEqual({ microphone: 1, camera: 0 });
    expect(last('dyte').calls.filter((c) => c === 'microphone:on')).toHaveLength(1);
    expect(media.getSnapshot().local).toEqual({ microphone: true, camera: false });
  });

  it('republishes after a full reconnect to the same provider', async () => {
    const { media, clock, last } = await started();
    await media.publish('camera');
    last('livekit').end('failed');
    expect(media.getSnapshot()).toMatchObject({
      intent: { camera: true },
      local: { camera: false },
    });
    await clock.advance(RETRY);
    expect(last('livekit').sending.camera).toBe(1);
  });

  it('applies on connect what was asked for before it', async () => {
    const { media, last } = rig();
    await media.publish('microphone');
    media.start();
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
  });

  it('applies on recovery what was asked for while down', async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    await media.unpublish('microphone');
    expect(last('livekit').sending.microphone).toBe(1);
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
  });

  it('sends once when publish is called twice', async () => {
    const { media, last } = await started();
    await Promise.all([media.publish('camera'), media.publish('camera')]);
    expect(last('livekit').sending.camera).toBe(1);
  });

  it('keeps the last word when off and on overlap', async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    await Promise.all([media.unpublish('microphone'), media.publish('microphone')]);
    expect(media.getSnapshot()).toMatchObject({
      intent: { microphone: true },
      local: { microphone: true },
    });
    expect(last('livekit').sending.microphone).toBe(1);
  });

  it('drops the intent when the user refuses, so a failover does not ask again', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.failWith(new Error('permission denied'));
    await expect(media.publish('camera')).rejects.toThrow('permission denied');
    expect(media.getSnapshot().intent.camera).toBe(false);
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').calls).not.toContain('camera:on');
  });

  it('keeps the intent when the switch interrupts a publish', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const publishing = media.publish('camera');
    await flush();
    media.setActive('dyte', 1);
    await publishing;
    await flush();
    expect(last('dyte').sending.camera).toBe(1);
    gates.livekit.publish.open();
    await flush();
    expect(last('livekit').sending.camera).toBe(0);
  });

  it('reports a republish that fails', async () => {
    const { media, gates, errors } = await started();
    await media.publish('camera');
    gates.dyte.publish.failWith(new Error('camera is busy'));
    media.setActive('dyte', 1);
    await flush();
    expect(errors).toEqual(['camera is busy']);
    expect(media.getSnapshot().intent.camera).toBe(false);
  });

  it("does not undo a host's mute on failover", async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').muteLocal('microphone');
    await flush();
    expect(media.getSnapshot().intent.microphone).toBe(false);
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').sending.microphone).toBe(0);
  });
});

describe('RedundantMedia: store and lifecycle', () => {
  it('keeps the snapshot stable, and notifies only on change', async () => {
    const { media, last } = await started();
    const before = media.getSnapshot();
    let notified = 0;
    const off = media.subscribe(() => notified++);
    last('livekit').recover();
    media.start();
    media.setActive('livekit', 0);
    await media.unpublish('camera');
    await flush();
    expect(media.getSnapshot()).toBe(before);
    expect(notified).toBe(0);

    await media.publish('camera');
    expect(notified).toBeGreaterThan(0);
    const seen = notified;
    off();
    await media.unpublish('camera');
    expect(notified).toBe(seen);
  });

  it('stop leaves the room, cancels every timer, and forgets the intent', async () => {
    const { media, clock, last, inRoom, clients } = await started();
    await media.publish('camera');
    last('livekit').drop();
    await flush();
    await media.stop();
    expect(media.getSnapshot()).toMatchObject({ state: 'idle', intent: { camera: false } });
    expect(inRoom()).toEqual([]);
    expect(clock.pending).toBe(0);
    await clock.advance(GRACE * 10);
    expect(clients.livekit).toHaveLength(1);
  });

  it('leaves no subscription on a provider it is not using', async () => {
    const primary = liveKitProvider({
      createRoom: () => new FakeLiveKitRoom(new VendorGates()),
    });
    const subscribe = primary.subscribe.bind(primary);
    let subscribed = 0;
    primary.subscribe = (fn) => {
      const off = subscribe(fn);
      subscribed++;
      return () => {
        subscribed--;
        off();
      };
    };
    const { media } = await started({ primary });
    expect(subscribed).toBe(1);
    media.setActive('dyte', 1);
    expect(subscribed).toBe(0);
    media.setActive('livekit', 2);
    expect(subscribed).toBe(1);
    await media.stop();
    expect(subscribed).toBe(0);
  });

  it('stop during a connect leaves no one behind', async () => {
    const { media, gates, inRoom, clock } = rig();
    gates.livekit.join.close();
    media.start();
    await flush();
    await media.stop();
    gates.livekit.join.open();
    await flush();
    expect(inRoom()).toEqual([]);
    expect(clock.pending).toBe(0);
  });
});
