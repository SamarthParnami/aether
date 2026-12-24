import { describe, expect, it } from 'vitest';

import { dyteProvider } from './dyte.js';
import { liveKitProvider } from './livekit.js';
import { RedundantMedia, type RedundantMediaOptions } from './redundant.js';
import { flush, ManualClock } from './testing/clock.js';
import { type FakeClient, FakeDyteClient, FakeLiveKitRoom, VendorGates } from './testing/fakes.js';

const GRACE = 8000;
const TIMEOUT = 15000;
const RETRY = 1000;
const RECOVERY = 60_000;
const STABLE = 30_000;

/** The real adapters over fake vendors, so provider and controller races are tested together. */
function rig(
  overrides: Partial<RedundantMediaOptions> = {},
  prepareDyte: (client: FakeDyteClient) => void = () => {},
) {
  const clock = new ManualClock();
  const gates = { livekit: new VendorGates(), dyte: new VendorGates() };
  const clients = { livekit: [] as FakeLiveKitRoom[], dyte: [] as FakeDyteClient[] };
  const errors: string[] = [];
  const media = new RedundantMedia({
    primary: liveKitProvider({
      schedule: clock.schedule,
      createRoom: () => {
        const room = new FakeLiveKitRoom(gates.livekit);
        clients.livekit.push(room);
        return room;
      },
    }),
    standby: dyteProvider({
      schedule: clock.schedule,
      createClient: (token) => {
        const client = new FakeDyteClient(gates.dyte, token);
        prepareDyte(client);
        clients.dyte.push(client);
        return Promise.resolve(client);
      },
    }),
    credentials: (provider) => ({ url: 'wss://sfu.test', token: provider }),
    graceMs: GRACE,
    connectTimeoutMs: TIMEOUT,
    reconnectTimeoutMs: RECOVERY,
    stableMs: STABLE,
    retryDelayMs: () => RETRY,
    random: () => 1,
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

type Started = Awaited<ReturnType<typeof started>>;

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

describe('RedundantMedia: retrying', () => {
  it('replaces a session that never recovers', async () => {
    const { media, clock, last, clients, errors } = await started();
    await media.publish('microphone');
    const old = last('livekit');
    old.drop();
    await clock.advance(RECOVERY - 1);
    expect(clients.livekit).toHaveLength(1);
    await clock.advance(1);
    expect(old.sending.microphone).toBe(0);
    expect(errors).toEqual(['media: livekit did not recover']);
    await clock.advance(RETRY);
    expect(clients.livekit).toHaveLength(2);
    expect(last('livekit').sending.microphone).toBe(1);
    expect(media.getSnapshot().state).toBe('connected');
  });

  it('retries at the normal pace when the vendor itself gives up recovering', async () => {
    const { media, clock, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    last('livekit').end('failed');
    await clock.advance(RETRY);
    expect(last('livekit').sending.microphone).toBe(1);
  });

  it('lets a user wait for the host without a timeout or a suggestion', async () => {
    const { media, clock, clients, last, errors } = rig({}, (c) => (c.waitingRoom = true));
    media.setActive('dyte', 1);
    media.start();
    await media.publish('microphone');
    await clock.advance(TIMEOUT * 20);
    expect(media.getSnapshot()).toMatchObject({ state: 'waiting', failoverSuggested: undefined });
    media.setActive('dyte', 2); // must not start the grace period either
    await clock.advance(GRACE);
    expect(media.getSnapshot().failoverSuggested).toBeUndefined();
    expect(clients.dyte).toHaveLength(1);
    expect(last('dyte').sending.microphone).toBe(0);
    clients.dyte[0]?.admit();
    await flush();
    expect(media.getSnapshot().state).toBe('connected');
    expect(last('dyte').sending.microphone).toBe(1);
    expect(errors).toEqual([]);
  });

  it('times out again if the network drops in the waiting room', async () => {
    const { media, clock, clients, last } = rig({}, (c) => (c.waitingRoom = true));
    media.setActive('dyte', 1);
    media.start();
    await media.publish('microphone');
    await flush();
    clients.dyte[0]?.leaveTemporarily();
    await clock.advance(TIMEOUT + RETRY);
    expect(clients.dyte).toHaveLength(2);
    clients.dyte[1]?.admit();
    await flush();
    expect(last('dyte').sending.microphone).toBe(1);
  });

  it('backs off further while connections are short, and starts over after a stable one', async () => {
    const attempts: number[] = [];
    const { media, clock, last } = await started({
      retryDelayMs: (n) => {
        attempts.push(n);
        return RETRY;
      },
    });
    await media.publish('camera');
    for (let i = 0; i < 3; i++) {
      last('livekit').end('failed');
      await clock.advance(RETRY);
      await clock.advance(STABLE - 1);
      expect(last('livekit').sending.camera).toBe(1);
    }
    expect(attempts).toEqual([0, 1, 2]);
    await clock.advance(1);
    last('livekit').end('failed');
    expect(attempts).toEqual([0, 1, 2, 0]);
  });

  it('spreads retries out with jitter', async () => {
    const { media, clock, last } = await started({ random: () => 0.5 });
    await media.publish('camera');
    last('livekit').end('failed');
    await clock.advance(RETRY * 0.75 - 1);
    expect(last('livekit').inRoom).toBe(false);
    await clock.advance(1);
    expect(last('livekit').sending.camera).toBe(1);
  });

  it('keeps retrying when onError throws', async () => {
    let fail = true;
    const { media, clock, last } = rig({
      credentials: (p) => {
        if (fail) throw new Error('token service down');
        return { url: 'wss://sfu.test', token: p };
      },
      onError: () => {
        throw new Error('bug in the app');
      },
    });
    await media.publish('microphone');
    media.start();
    await clock.advance(RETRY);
    fail = false;
    await clock.advance(RETRY);
    expect(last('livekit').sending.microphone).toBe(1);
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
    const { media, gates, last } = await started();
    await media.publish('microphone');
    await media.publish('camera');
    const old = last('livekit');
    gates.livekit.leave.close();
    media.setActive('dyte', 1);
    await flush();
    expect(media.getSnapshot().state).toBe('connected');
    expect(old.inRoom).toBe(true);
    expect(old.sending).toEqual({ microphone: 0, camera: 0 });
    expect(last('dyte').sending).toEqual({ microphone: 1, camera: 1 });
  });

  it('stop goes quiet at once even if the provider never finishes leaving', async () => {
    const { media, clock, gates, last } = await started();
    await media.publish('microphone');
    await media.publish('camera');
    gates.livekit.leave.close();
    const rejected = expect(media.stop()).rejects.toThrow('timed out: leave');
    await flush();
    expect(last('livekit').sending).toEqual({ microphone: 0, camera: 0 });
    await clock.advance(GRACE * 10);
    await rejected;
  });

  it('reports an old provider that fails to leave', async () => {
    const { media, clock, gates, errors, last } = await started();
    await media.publish('microphone');
    const old = last('livekit');
    gates.livekit.leave.failWith(new Error('leave failed'));
    media.setActive('dyte', 1);
    await flush();
    expect(old.sending.microphone).toBe(0);
    expect(last('dyte').sending.microphone).toBe(1);
    await clock.advance(GRACE);
    expect(errors).toEqual(['leave failed']);
    expect(old.calls.filter((c) => c === 'leave')).toHaveLength(3);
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

  it.each(['livekit', 'dyte'] as const)(
    '%s: while down, applies "off" at once and "on" only on recovery',
    async (name) => {
      const { media, last } = await started();
      media.setActive(name, 1);
      await flush();
      await media.publish('microphone');
      last(name).drop();
      await flush();
      await media.unpublish('microphone');
      expect(last(name).sending.microphone).toBe(0);
      await media.publish('camera');
      expect(last(name).sending.camera).toBe(0);
      last(name).recover();
      await flush();
      expect(last(name).sending).toEqual({ microphone: 0, camera: 1 });
    },
  );

  it('tries "off" again on recovery if it failed while down', async () => {
    const { media, clock, gates, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    gates.livekit.unpublish.failWith(new Error('busy'));
    const rejected = expect(media.unpublish('microphone')).rejects.toThrow('busy');
    await clock.advance(5000);
    await rejected;
    expect(last('livekit').sending.microphone).toBe(1);
    gates.livekit.unpublish.failWith(undefined);
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
  });

  it('stays off when the prompt is allowed after a drop and an "off"', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const publishing = media.publish('microphone');
    await flush();
    last('livekit').drop();
    await flush();
    await media.unpublish('microphone');
    last('livekit').recover();
    await flush();
    gates.livekit.publish.open();
    await publishing;
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
    expect(media.getSnapshot()).toMatchObject({
      intent: { microphone: false },
      local: { microphone: false },
    });
  });

  it('ends on, once, when the prompt outlasts a drop with an "off" and an "on"', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const publishing = media.publish('microphone');
    await flush();
    last('livekit').drop();
    await flush();
    await media.unpublish('microphone');
    await media.publish('microphone');
    last('livekit').recover();
    await flush();
    gates.livekit.publish.open();
    await publishing;
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
    expect(media.getSnapshot().intent.microphone).toBe(true);
  });

  it('keeps the newer publish when an older one is refused', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.failWith(new Error('permission denied'));
    const first = expect(media.publish('microphone')).rejects.toThrow('permission denied');
    const second = media.publish('microphone');
    await Promise.resolve().then(() => {}); // the first call has reached the vendor
    gates.livekit.publish.failWith(undefined);
    await Promise.all([first, second]);
    expect(last('livekit').sending.microphone).toBe(1);
    expect(media.getSnapshot().intent.microphone).toBe(true);
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').sending.microphone).toBe(1);
  });

  it("does not undo a host's mute made during a drop", async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    last('livekit').muteLocal('microphone');
    await flush();
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
    expect(media.getSnapshot().intent.microphone).toBe(false);
  });

  it("lets the user undo a host's mute made during a drop", async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    last('livekit').muteLocal('microphone');
    await flush();
    await media.publish('microphone');
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
  });

  it('a repeated "on" during a drop does not undo a later mute', async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    await media.publish('microphone'); // already on, so it changes nothing
    last('livekit').muteLocal('microphone');
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
  });

  it('drops the intent when the user refuses during a drop', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const refused = expect(media.publish('camera')).rejects.toThrow('permission denied');
    await flush();
    last('livekit').drop();
    await flush();
    gates.livekit.publish.failWith(new DOMException('permission denied', 'NotAllowedError'));
    gates.livekit.publish.open();
    await refused;
    expect(media.getSnapshot().intent.camera).toBe(false);
    gates.livekit.publish.failWith(undefined);
    last('livekit').recover();
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').sending.camera).toBe(0);
  });

  it('publishes again on recovery when the drop, not the user, failed the publish', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const publishing = media.publish('camera');
    await flush();
    last('livekit').drop();
    await flush();
    gates.livekit.publish.failWith(new Error('publish timed out'));
    gates.livekit.publish.open();
    await publishing;
    expect(last('livekit').sending.camera).toBe(0);
    gates.livekit.publish.failWith(undefined);
    last('livekit').recover();
    await flush();
    expect(last('livekit').sending.camera).toBe(1);
  });

  it('publishes again when a publish from before the drop fails after recovery', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const publishing = media.publish('camera');
    await flush();
    last('livekit').drop();
    await flush();
    last('livekit').recover();
    await flush();
    gates.livekit.publish.failWith(new Error('publish timed out'));
    gates.livekit.publish.open();
    await Promise.resolve(); // the first call has now failed
    gates.livekit.publish.failWith(undefined);
    await publishing;
    expect(last('livekit').sending.camera).toBe(1);
  });

  it.each([
    ['fails', (r: Started) => r.last('livekit').end('failed'), 'livekit'],
    ['never recovers', (r: Started) => r.clock.advance(RECOVERY), 'livekit'],
    ['is switched away from', (r: Started) => r.media.setActive('dyte', 1), 'dyte'],
  ] as const)("keeps a host's mute when the dropped session %s", async (_, end, next) => {
    const r = await started();
    await r.media.publish('microphone');
    await r.media.publish('camera');
    r.last('livekit').drop();
    await flush();
    r.last('livekit').muteLocal('microphone');
    await end(r);
    await r.clock.advance(RETRY);
    expect(r.media.getSnapshot()).toMatchObject({ state: 'connected', active: next });
    expect(r.last(next).sending).toEqual({ microphone: 0, camera: 1 });
  });

  it.each(['livekit', 'dyte'] as const)(
    "%s: keeps a host's mute in the next session",
    async (n) => {
      const { media, last } = await started();
      media.setActive(n, 1);
      await flush();
      await media.publish('microphone');
      last(n).drop();
      last(n).muteLocal('microphone');
      const other = n === 'dyte' ? 'livekit' : 'dyte';
      media.setActive(other, 2);
      await flush();
      expect(last(other).sending.microphone).toBe(0);
    },
  );

  it("keeps a host's mute that lands before publish resolves", async () => {
    const { media, gates, last } = await started();
    gates.livekit.published.close();
    const publishing = media.publish('microphone');
    await flush();
    last('livekit').muteLocal('microphone');
    gates.livekit.published.open();
    await publishing;
    expect(media.getSnapshot().intent.microphone).toBe(false);
    media.setActive('dyte', 1);
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
    expect(last('dyte').sending.microphone).toBe(0);
  });

  it('keeps a host\'s mute made after an abandoned "off"', async () => {
    const { media, clock, gates, last } = await started();
    await media.publish('microphone');
    gates.livekit.unpublish.close();
    void media.unpublish('microphone');
    const on = media.publish('microphone');
    await clock.advance(5000);
    await on;
    expect(last('livekit').sending.microphone).toBe(1);
    last('livekit').muteLocal('microphone');
    media.setActive('dyte', 1);
    await flush();
    expect(last('livekit').sending.microphone).toBe(0);
    expect(last('dyte').sending.microphone).toBe(0);
    expect(media.getSnapshot().intent.microphone).toBe(false);
  });

  it("does not take someone else's mute for ours", async () => {
    const { media, last } = await started();
    await media.publish('microphone');
    last('livekit').addRemote('asha');
    last('livekit').setRemoteTrack('asha', 'microphone', undefined);
    media.setActive('dyte', 1);
    await flush();
    expect(last('dyte').sending.microphone).toBe(1);
  });

  it('asks once when a permission prompt outlasts a drop and is then refused', async () => {
    const { media, gates, last } = await started();
    gates.livekit.publish.close();
    const refused = expect(media.publish('camera')).rejects.toThrow('permission denied');
    await flush();
    last('livekit').drop();
    await flush();
    last('livekit').recover();
    await flush();
    gates.livekit.publish.failWith(new DOMException('permission denied', 'NotAllowedError'));
    gates.livekit.publish.open();
    await refused;
    await flush();
    expect(last('livekit').calls.filter((c) => c === 'camera:on')).toHaveLength(1);
    expect(last('livekit').sending.camera).toBe(0);
    expect(media.getSnapshot().intent.camera).toBe(false);
  });

  it('does not take a full reconnect for a mute', async () => {
    const { media, clients, last } = await started();
    await media.publish('microphone');
    const room = clients.livekit[0];
    room?.drop();
    room?.unpublishForReconnect('microphone');
    await flush();
    room?.republish('microphone');
    room?.recover();
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
    expect(media.getSnapshot().intent.microphone).toBe(true);
  });

  it('stays off when a full reconnect republishes a source turned off meanwhile', async () => {
    const { media, clients } = await started();
    await media.publish('microphone');
    const room = clients.livekit[0];
    room?.drop();
    room?.unpublishForReconnect('microphone');
    await flush();
    await media.unpublish('microphone');
    expect(room?.calls.at(-1)).toBe('microphone:off');
    room?.republish('microphone');
    await flush();
    expect(media.getSnapshot().state).toBe('reconnecting');
    expect(room?.sending.microphone).toBe(0);
  });

  it.each(['switch', 'stop'])(
    'goes quiet on a %s in the middle of a full reconnect',
    async (how) => {
      const { media, clock, gates, clients } = await started();
      await media.publish('microphone');
      const room = clients.livekit[0];
      room?.drop();
      room?.unpublishForReconnect('microphone');
      await flush();
      gates.livekit.leave.close();
      if (how === 'stop') media.stop().catch(() => {});
      else media.setActive('dyte', 1);
      expect(room?.calls).toContain('microphone:off');
      await flush();
      room?.republish('microphone');
      await flush();
      expect(room?.sending.microphone).toBe(0);
      await clock.advance(RECOVERY); // we have given up on leaving, but not on staying quiet
      room?.republish('microphone');
      await flush();
      expect(room?.sending.microphone).toBe(0);
    },
  );

  it('ends on when an "off" from the drop lands after the user turned it on again', async () => {
    const { media, gates, last } = await started();
    await media.publish('microphone');
    last('livekit').drop();
    await flush();
    gates.livekit.unpublish.close();
    const off = media.unpublish('microphone');
    await media.publish('microphone');
    last('livekit').recover();
    await flush();
    gates.livekit.unpublish.open();
    await off;
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
    expect(media.getSnapshot()).toMatchObject({
      intent: { microphone: true },
      local: { microphone: true },
    });
  });

  it('tries an "off" that fails while online again', async () => {
    const { media, clock, gates, last } = await started();
    await media.publish('microphone');
    gates.livekit.unpublish.failWith(new Error('busy'));
    const off = media.unpublish('microphone');
    await flush();
    expect(last('livekit').sending.microphone).toBe(1);
    gates.livekit.unpublish.failWith(undefined);
    await clock.advance(1000);
    await off;
    expect(last('livekit').sending.microphone).toBe(0);
  });

  it.each(['stop', 'timeout'])('leaves no ghost in the waiting room after a %s', async (how) => {
    const { media, clock, gates, clients } = rig({}, (c) => (c.waitingRoom = true));
    gates.dyte.join.close();
    media.setActive('dyte', 1);
    media.start();
    await media.publish('microphone');
    await flush();
    if (how === 'stop') await media.stop();
    else await clock.advance(TIMEOUT);
    gates.dyte.join.open();
    await flush();
    clients.dyte[0]?.admit();
    await flush();
    expect(clients.dyte[0]?.inRoom).toBe(false);
    expect(clients.dyte[0]?.sending.microphone).toBe(0);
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
