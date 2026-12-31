import { EphemeralBodySchema, EventBodySchema } from '@aether-rt/protocol';
import { create as createMessage } from '@bufbuild/protobuf';
import { act, type ReactNode, StrictMode } from 'react';
import { create, type ReactTestRenderer } from 'react-test-renderer';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import {
  AetherProvider,
  createClient,
  type NativeClient,
  PresenceProvider,
  Role,
  RoomProvider,
  useConnection,
  useParticipants,
  useSlide,
} from './index.js';
import { PhoneServer } from './testing/phone.js';
import { AppState, listening, move } from './testing/react-native.js';

// The hooks through this package, on a phone that goes to the background and comes back.

let server: PhoneServer;
const trees: ReactTestRenderer[] = [];
beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  vi.stubGlobal('window', globalThis);
  vi.stubGlobal('navigator', { product: 'ReactNative' });
  vi.spyOn(console, 'error').mockImplementation(() => undefined); // react-test-renderer is deprecated
  AppState.currentState = 'active';
  server = new PhoneServer();
});
afterEach(async () => {
  for (const tree of trees.splice(0)) act(() => tree.unmount());
  await vi.advanceTimersByTimeAsync(0);
  expect(server.open()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
  expect(listening()).toBe(0);
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});
const settle = (ms = 0): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });

interface Screen {
  status: string;
  people: string;
  slide: number | undefined;
  go: (n: number) => void;
}

/** One phone, or a tutor on a laptop: only `client` tells them apart. */
async function open(id: string, client: NativeClient): Promise<Screen & { swap: Swap }> {
  const screen = {} as Screen;
  function Probe(): ReactNode {
    const [slide, setSlide] = useSlide();
    const { status } = useConnection();
    const people = useParticipants()
      .map((p) => p.participantId)
      .join();
    Object.assign(screen, {
      status,
      people,
      slide: slide?.slideIndex,
      go: (slideIndex: number) => void setSlide({ deckId: 'd', slideIndex }),
    });
    return null;
  }
  const app = (its: NativeClient) => (
    <StrictMode>
      <AetherProvider client={its}>
        <RoomProvider roomId="maths">
          <PresenceProvider me={{ participantId: id, displayName: id, role: Role.STUDENT }}>
            <Probe />
          </PresenceProvider>
        </RoomProvider>
      </AetherProvider>
    </StrictMode>
  );
  let tree: ReactTestRenderer | undefined;
  await act(async () => {
    tree = create(app(client));
    trees.push(tree);
    await Promise.resolve();
  });
  await settle();
  return Object.assign(screen, {
    swap: (next: NativeClient) => act(() => tree?.update(app(next))),
  });
}
type Swap = (next: NativeClient) => void;
const slideOf = (slideIndex: number) =>
  createMessage(EventBodySchema, {
    kind: { case: 'slideSet', value: { deckId: 'd', slideIndex } },
  });
const options = { url: 'wss://rt.example/v1/ws', getToken: () => 'token' };

it('someone who is away for longer shows as gone, and catches up on return', async () => {
  const platform = { openSocket: server.openSocket };
  const sam = await open('sam', createClient({ ...options, platform }));
  // Tara's app is always on screen.
  const never = (): (() => void) => () => undefined;
  const laptop = {
    ...platform,
    inBackground: () => false,
    onBackground: never,
    onForeground: never,
  };
  const tara = await open('tara', createClient({ ...options, platform: laptop }));
  await settle(4000);
  expect([sam.people, tara.people]).toEqual(['sam,tara', 'sam,tara']);

  move('background');
  await settle(29_000);
  expect(tara.people, 'a look at another app is not leaving').toBe('sam,tara');
  await settle(1100);
  expect(tara.people, 'gone at once, not after minutes of silence').toBe('tara');
  act(() => tara.go(3));
  await settle(600_000);

  move('active');
  await settle();
  expect([sam.status, sam.slide]).toEqual(['live', 3]);
  expect(tara.people).toBe('sam,tara');
  await settle(4000);
  expect(sam.people).toBe('sam,tara');
});

it('Android stops the timers while class audio plays: this person is still listed', async () => {
  const platform = { openSocket: server.openSocket };
  const client = createClient({ ...options, platform });
  await open('sam', client);
  const said = (): number => {
    const all = server.sockets[0]?.received ?? [];
    return all.filter((m) => m.body.case === 'broadcast').length;
  };
  client.setBackground('stay');
  move('background');
  const before = said();
  for (let minute = 1; minute <= 5; minute++) {
    vi.setSystemTime(Date.now() + 60_000); // time passes, and no timer runs
    const value = { participantId: 'ola', displayName: 'Ola', role: Role.TEACHER, leaving: false };
    server.ephemeral(
      'maths',
      'ola',
      createMessage(EphemeralBodySchema, { kind: { case: 'presence', value } }),
    );
  }
  expect(said() - before, 'once for each of the five').toBe(5);
});

it('a new client, as after each edit in development, takes over a room closed for now', async () => {
  const platform = { openSocket: server.openSocket };
  const sam = await open('sam', createClient({ ...options, platform }));
  move('background');
  await settle(31_000);
  expect(sam.status).toBe('reconnecting');
  sam.swap(createClient({ ...options, platform }));
  await settle(1000);
  move('active');
  await settle(1000);
  expect(sam.status).toBe('live');

  const next = createClient({ ...options, platform });
  sam.swap(next);
  move('background');
  vi.setSystemTime(Date.now() + 40_000); // no timer runs; a message arrives on the open connection
  act(() => server.append('maths', slideOf(1)));
  await settle();
  expect(sam.status).toBe('reconnecting');
  move('active');
  await settle();
  next.setBackground('stay');
  move('background');
  await settle(60_000);
  expect(sam.status).toBe('live');
});

it('a paused app that comes back late says no goodbye: it is here', async () => {
  const platform = { openSocket: server.openSocket };
  const sam = await open('sam', createClient({ ...options, platform }));
  move('background');
  vi.setSystemTime(Date.now() + 600_000);
  move('active');
  await settle();
  expect(sam.status).toBe('live');
  expect(server.sockets).toHaveLength(2);
  expect(server.sent(server.sockets[0])).not.toContain('leaving');
});
