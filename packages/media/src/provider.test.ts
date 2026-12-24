/** One contract, run against each adapter over its fake vendor client. */
import { describe, expect, it } from 'vitest';

import { dyteProvider } from './dyte.js';
import { liveKitProvider } from './livekit.js';
import { flush } from './testing/clock.js';
import {
  type FakeClient,
  FakeDyteClient,
  FakeLiveKitRoom,
  fakeTrack,
  VendorGates,
} from './testing/fakes.js';
import type { MediaEvent, MediaProvider } from './types.js';

const CREDENTIALS = { url: 'wss://sfu.test', token: 'token' };

interface Rig<C extends FakeClient = FakeClient> {
  provider: MediaProvider;
  clients: C[];
  gates: VendorGates;
}

function liveKitRig(): Rig<FakeLiveKitRoom> {
  const gates = new VendorGates();
  const clients: FakeLiveKitRoom[] = [];
  const provider = liveKitProvider({
    createRoom: () => {
      const room = new FakeLiveKitRoom(gates);
      clients.push(room);
      return room;
    },
  });
  return { provider, clients, gates };
}

function dyteRig(prepare: (client: FakeDyteClient) => void = () => {}): Rig<FakeDyteClient> {
  const gates = new VendorGates();
  const clients: FakeDyteClient[] = [];
  const provider = dyteProvider({
    createClient: (token) => {
      const client = new FakeDyteClient(gates, token);
      prepare(client);
      clients.push(client);
      return Promise.resolve(client);
    },
  });
  return { provider, clients, gates };
}

async function connected<C extends FakeClient>(rig: Rig<C>): Promise<Rig<C> & { client: C }> {
  await rig.provider.connect(CREDENTIALS);
  const client = rig.clients.at(-1);
  if (!client) throw new Error('no client was created');
  return { ...rig, client };
}

describe.each([
  ['livekit', liveKitRig],
  ['dyte', dyteRig as () => Rig],
])('%s provider contract', (name, rig: () => Rig) => {
  it('connects and disconnects, reporting each state', async () => {
    const { provider, clients } = rig();
    expect(provider.name).toBe(name);
    const states: string[] = [];
    provider.subscribe(() => states.push(provider.getSnapshot().state));

    await provider.connect(CREDENTIALS);
    expect(clients[0]?.inRoom).toBe(true);
    await provider.disconnect();

    expect(states).toEqual(['connecting', 'connected', 'disconnected']);
    expect(provider.getSnapshot().endReason).toBeUndefined();
    expect(clients[0]?.inRoom).toBe(false);
  });

  it('shares one session between overlapping connects', async () => {
    const { provider, clients } = rig();
    await Promise.all([provider.connect(CREDENTIALS), provider.connect(CREDENTIALS)]);
    await provider.connect(CREDENTIALS);
    expect(clients).toHaveLength(1);
  });

  it('rejects a refused connect, releases the client, and can connect again', async () => {
    const { provider, clients, gates } = rig();
    gates.join.failWith(new Error('refused'));
    await expect(provider.connect(CREDENTIALS)).rejects.toThrow('refused');
    expect(provider.getSnapshot()).toMatchObject({ state: 'disconnected', endReason: 'failed' });
    expect(clients[0]?.listenerCount).toBe(0);
    expect(clients[0]?.calls).toContain('leave');

    gates.join.failWith(undefined);
    await provider.connect(CREDENTIALS);
    expect(provider.getSnapshot()).toMatchObject({ state: 'connected', endReason: undefined });
  });

  it('disconnect forgets why the previous session ended', async () => {
    const { provider, client } = await connected(rig());
    client.end('removed');
    await provider.disconnect();
    expect(provider.getSnapshot().endReason).toBeUndefined();
  });

  it('does not stay in the room when the vendor joins after disconnect', async () => {
    const { provider, clients, gates } = rig();
    gates.join.close();
    const connecting = provider.connect(CREDENTIALS);
    await flush();
    const rejected = expect(connecting).rejects.toThrow('disconnected');
    await provider.disconnect();
    await rejected;

    gates.join.open();
    await flush();
    expect(clients).toHaveLength(1);
    expect(clients[0]?.inRoom).toBe(false);
    expect(provider.getSnapshot().state).toBe('disconnected');
  });

  it('creates no client if disconnected in the same turn', async () => {
    const { provider, clients } = rig();
    const connecting = provider.connect(CREDENTIALS);
    void provider.disconnect();
    await expect(connecting).rejects.toThrow('disconnected');
    await flush();
    expect(clients).toHaveLength(0);
  });

  it('keeps a new session untouched by the late end of an old one', async () => {
    const { provider, clients, gates } = rig();
    gates.join.close();
    const first = expect(provider.connect(CREDENTIALS)).rejects.toThrow();
    await flush();
    void provider.disconnect();
    const second = provider.connect(CREDENTIALS);
    await flush();
    gates.join.open();
    await first;
    await second;
    await flush();
    expect(clients.map((c) => c.inRoom)).toEqual([false, true]);
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it('is reusable at once even if the vendor never finishes leaving', async () => {
    const { provider, clients, gates } = await connected(rig());
    gates.leave.close();
    void provider.disconnect();
    await provider.connect(CREDENTIALS);
    expect(clients).toHaveLength(2);
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it('reports the vendor recovering by itself', async () => {
    const { provider, client } = await connected(rig());
    client.drop();
    await flush();
    expect(provider.getSnapshot().state).toBe('reconnecting');
    client.recover();
    await flush();
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it('stays connected when only signalling drops', async () => {
    const { provider, client } = await connected(rig());
    client.dropSignalling();
    await flush();
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it.each(['removed', 'failed'] as const)('reports a session that ended: %s', async (reason) => {
    const { provider, client } = await connected(rig());
    client.end(reason);
    expect(provider.getSnapshot()).toMatchObject({ state: 'disconnected', endReason: reason });
    expect(client.listenerCount).toBe(0);
  });

  it('removes every vendor listener on disconnect', async () => {
    const { provider, client } = await connected(rig());
    expect(client.listenerCount).toBeGreaterThan(0);
    await provider.disconnect();
    expect(client.listenerCount).toBe(0);
  });

  it('publishes and unpublishes each source', async () => {
    const { provider, client } = await connected(rig());
    await provider.publish('microphone');
    expect(provider.getSnapshot().local).toEqual({ microphone: true, camera: false });
    await provider.publish('camera');
    await provider.unpublish('microphone');
    expect(provider.getSnapshot().local).toEqual({ microphone: false, camera: true });
    expect(client.sending).toEqual({ microphone: 0, camera: 1 });
  });

  it('sends a source once however often publish is called', async () => {
    const { provider, client } = await connected(rig());
    await Promise.all([provider.publish('camera'), provider.publish('camera')]);
    await provider.publish('camera');
    expect(client.sending.camera).toBe(1);
  });

  it('applies overlapping publish and unpublish in order', async () => {
    const { provider, client, gates } = await connected(rig());
    gates.publish.close();
    const on = provider.publish('microphone');
    const off = provider.unpublish('microphone');
    await flush();
    gates.publish.open();
    await Promise.all([on, off]);
    expect(client.sending.microphone).toBe(0);
  });

  it('rejects publish when not connected or refused, and recovers from a refusal', async () => {
    const r = rig();
    await expect(r.provider.publish('camera')).rejects.toThrow('not connected');
    const { provider, gates } = await connected(r);
    gates.publish.failWith(new Error('permission denied'));
    await expect(provider.publish('camera')).rejects.toThrow('permission denied');
    gates.publish.failWith(undefined);
    await provider.publish('camera');
    expect(provider.getSnapshot().local.camera).toBe(true);
  });

  it('turns a device back off if it starts after disconnect', async () => {
    const { provider, client, gates } = await connected(rig());
    gates.publish.close();
    const publishing = expect(provider.publish('camera')).rejects.toThrow('disconnected');
    await flush();
    await provider.disconnect();
    await publishing;
    gates.publish.open();
    await flush();
    expect(client.sending.camera).toBe(0);
  });

  it('lists remote participants with only their live tracks', async () => {
    const { provider, client } = await connected(rig());
    const track = fakeTrack('t1');
    client.addRemote('asha', 'Asha');
    client.setRemoteTrack('asha', 'camera', track);
    await flush();
    expect(provider.getSnapshot().remoteParticipants).toMatchObject([
      { identity: 'asha', name: 'Asha', tracks: [{ source: 'camera', track }] },
    ]);
    client.setRemoteTrack('asha', 'camera', undefined);
    await flush();
    expect(provider.getSnapshot().remoteParticipants[0]?.tracks).toEqual([]);
    client.removeRemote('asha');
    await flush();
    expect(provider.getSnapshot().remoteParticipants).toEqual([]);
  });

  it('keeps the snapshot, and unchanged participants, referentially stable', async () => {
    const { provider, client } = await connected(rig());
    client.addRemote('asha');
    client.addRemote('ravi');
    client.setRemoteTrack('asha', 'microphone', fakeTrack('t1'));
    await flush();
    const before = provider.getSnapshot();
    let notified = 0;
    provider.subscribe(() => notified++);

    client.recover(); // a vendor event that changes nothing
    await flush();
    expect(provider.getSnapshot()).toBe(before);
    expect(notified).toBe(0);

    client.setRemoteTrack('ravi', 'microphone', fakeTrack('t2'));
    await flush();
    const after = provider.getSnapshot();
    expect(notified).toBe(1);
    expect(after.remoteParticipants).not.toBe(before.remoteParticipants);
    expect(after.remoteParticipants[0]).toBe(before.remoteParticipants[0]);
    expect(after.local).toBe(before.local);
    expect(before.remoteParticipants[1]?.tracks).toEqual([]); // the old snapshot was not edited
  });

  it('emits one event per change, in order', async () => {
    const { provider, clients } = rig();
    const events: MediaEvent[] = [];
    provider.on((e) => events.push(e));
    await provider.connect(CREDENTIALS);
    const client = clients[0];
    client?.addRemote('asha');
    client?.setRemoteTrack('asha', 'camera', fakeTrack('t1'));
    await flush();
    await provider.publish('microphone');
    client?.setRemoteTrack('asha', 'camera', fakeTrack('t2'));
    await flush();
    client?.removeRemote('asha');
    await flush();
    client?.end('failed');

    expect(events.map((e) => (e.type === 'state' ? e.state : e.type))).toEqual([
      'connecting',
      'connected',
      'participantJoined',
      'trackAdded',
      'localMedia',
      'trackRemoved',
      'trackAdded',
      'trackRemoved',
      'participantLeft',
      'disconnected',
      'localMedia',
    ]);
  });

  it('keeps events in order when a listener causes another change', async () => {
    const { provider } = await connected(rig());
    const states: string[] = [];
    provider.on((e) => {
      if (e.type === 'state' && e.state === 'disconnected') {
        provider.connect(CREDENTIALS).catch(() => {});
      }
    });
    provider.on((e) => e.type === 'state' && states.push(e.state));
    await provider.disconnect();
    await flush();
    expect(states).toEqual(['disconnected', 'connecting', 'connected']);
  });

  it('stops calling an unsubscribed listener, and only that one', async () => {
    const { provider, client } = await connected(rig());
    let calls = 0;
    const count = (): void => void calls++;
    const offFirst = provider.subscribe(count);
    provider.subscribe(count);
    const offEvent = provider.on(count);
    offFirst();
    offFirst();
    offEvent();
    client.drop();
    await flush();
    expect(calls).toBe(1);
  });
});

describe('livekit adapter', () => {
  it('passes the url and token through, and needs the url', async () => {
    const { client } = await connected(liveKitRig());
    expect(client.calls[0]).toBe('connect:wss://sfu.test:token');
    const { provider, clients } = liveKitRig();
    await expect(provider.connect({ token: 'token' })).rejects.toThrow('credentials.url');
    expect(provider.getSnapshot().state).toBe('disconnected');
    expect(clients).toHaveLength(0);
  });

  it('ignores sources it does not model, such as screen share', async () => {
    const { provider, client } = await connected(liveKitRig());
    client.addRemote('asha');
    client.setRemoteTrack('asha', 'screen_share', fakeTrack('s1'));
    await flush();
    expect(provider.getSnapshot().remoteParticipants[0]?.tracks).toEqual([]);
  });
});

describe('dyte adapter', () => {
  it('is connected only once admitted from the waiting room', async () => {
    const { provider, clients } = dyteRig((c) => (c.waitingRoom = true));
    const connecting = provider.connect(CREDENTIALS);
    await flush();
    expect(provider.getSnapshot().state).toBe('connecting');
    clients[0]?.admit();
    await connecting;
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it('rejects the connect when the waiting room turns us away', async () => {
    const { provider, clients } = dyteRig((c) => (c.waitingRoom = true));
    const rejected = expect(provider.connect(CREDENTIALS)).rejects.toThrow('ended the session');
    await flush();
    clients[0]?.end('removed');
    await rejected;
    expect(provider.getSnapshot().endReason).toBe('removed');
  });

  it('treats a temporary roomLeft as reconnecting until roomJoined', async () => {
    const { provider, client } = await connected(dyteRig());
    client.drop();
    client.leaveTemporarily();
    await flush();
    expect(provider.getSnapshot().state).toBe('reconnecting');
    client.admit();
    await flush();
    expect(provider.getSnapshot().state).toBe('connected');
  });

  it('separates the per-join id from the app identity', async () => {
    const { provider, client } = await connected(dyteRig());
    client.addRemote('asha');
    await flush();
    expect(provider.getSnapshot().remoteParticipants[0]).toMatchObject({
      id: 'peer-asha',
      identity: 'asha',
    });
  });
});
