// @vitest-environment node
import {
  CLOSE_TOKEN_ENDED,
  type Dialer,
  type Platform,
  type Room,
  webSocketTransport,
} from '@aether-rt/client';
import { type EphemeralBody, Role } from '@aether-rt/protocol';
import { act, type ReactNode, StrictMode } from 'react';
import { create, type ReactTestRenderer } from 'react-test-renderer';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import {
  PresenceProvider,
  RoomProvider,
  type RoomProviderProps,
  useCursors,
  useCursorSender,
  useParticipants,
  useRoom,
  useRoomState,
} from './index.js';
import { FakeServer } from './testing/fakeServer.js';

// The hooks where there is no page: Node, and React Native, whose `window` is the global object.

let server: FakeServer;
let unhandled: unknown[] = [];
const onUnhandled = (e: unknown): void => void unhandled.push(e);
let errors: ReturnType<typeof vi.spyOn>;

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  server = new FakeServer();
  unhandled = [];
  process.on('unhandledRejection', onUnhandled);
  errors = vi.spyOn(console, 'error').mockImplementation(() => undefined);
});
afterEach(async () => {
  expect(server.open()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
  const complaints = errors.mock.calls.filter(([m]) => !String(m).includes('test-renderer'));
  expect(complaints).toEqual([]);
  vi.useRealTimers();
  await new Promise((r) => setTimeout(r, 0));
  expect(unhandled).toEqual([]);
  process.off('unhandledRejection', onUnhandled);
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

const settle = (ms = 0): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
const person = (id: string) => ({ participantId: id, displayName: id, role: Role.STUDENT });

/** What one person's screen shows, and what they can do. */
interface Screen {
  room: Room;
  people: string[];
  cursors: string[];
  topic: unknown;
  setTopic: (topic: string) => Promise<void>;
  send: ReturnType<typeof useCursorSender>;
}

async function open(
  id: string,
  options?: RoomProviderProps['options'],
  dial: Dialer = server.dial,
): Promise<{ screen: Screen; tree: ReactTestRenderer }> {
  const screen = {} as Screen;
  function Probe(): ReactNode {
    const [topic, setTopic] = useRoomState<string>('topic');
    Object.assign(screen, {
      room: useRoom(),
      people: useParticipants().map((p) => p.participantId),
      cursors: [...useCursors().keys()],
      topic,
      setTopic,
      send: useCursorSender(id),
    });
    return null;
  }
  let tree: ReactTestRenderer | undefined;
  act(() => {
    tree = create(
      <StrictMode>
        <RoomProvider roomId="r" dial={dial} {...(options && { options })}>
          <PresenceProvider me={person(id)}>
            <Probe />
          </PresenceProvider>
        </RoomProvider>
      </StrictMode>,
    );
  });
  await settle();
  if (!tree) throw new Error('nothing rendered');
  return { screen, tree };
}

it.each([
  ['nothing there', undefined],
  ['React Native', globalThis],
])('the provider, presence and cursors start, work and stop without a page: %s', async (_, win) => {
  vi.stubGlobal('window', win);
  vi.stubGlobal('document', undefined);
  vi.stubGlobal('crypto', undefined);

  const a = await open('a');
  const b = await open('b');
  await settle(3000);
  expect(a.screen.people).toEqual(['a', 'b']);

  act(() => a.screen.send.move(0.5, 0.5, 0));
  await act(async () => a.screen.setTopic('cells'));
  await settle(200);
  expect(b.screen).toMatchObject({ topic: 'cells', cursors: ['a'] });

  server.dropAll();
  await settle(1000);
  expect(server.open()).toHaveLength(2);
  await act(async () => b.screen.setTopic('atoms'));
  await settle();
  expect(a.screen.topic).toBe('atoms');

  act(() => a.tree.unmount());
  await settle();
  expect(b.screen).toMatchObject({ people: ['b'], cursors: [] });
  act(() => b.tree.unmount());
  await settle();
});

it("a token that ended reaches the app's dial, and the screen", async () => {
  vi.stubGlobal('document', undefined);
  const dial = vi.fn<Dialer>(server.dial);
  const a = await open('a', { reconnectDelayMs: () => 100 }, dial);
  expect(dial.mock.lastCall).toEqual([{ lastClose: undefined }]);
  const ended = { code: CLOSE_TOKEN_ENDED, reason: 'token expired' };
  server.dropAll(ended);
  await settle(100);
  expect(dial).toHaveBeenCalledTimes(2);
  expect(dial.mock.lastCall).toEqual([{ lastClose: ended }]);
  expect(a.screen.room.lastClose()).toEqual(ended);
  expect(a.screen.room.status()).toBe('live');
  act(() => a.tree.unmount());
  await settle();
});

it('an app on the hooks hears that no WebSocket can be made here', async () => {
  vi.stubGlobal('WebSocket', undefined);
  const onError = vi.fn<(code: string, message: string) => void>();
  const a = await open('a', { onError }, () => webSocketTransport('ws://x'));
  expect(onError.mock.calls).toEqual([['no_socket', expect.stringContaining('openSocket')]]);
  act(() => a.tree.unmount());
  await settle();
});

it("the hooks follow the Room's platform, and leave nothing subscribed", async () => {
  const on = { background: new Set<() => void>(), foreground: new Set<() => void>() };
  const closing = new Set<() => void>();
  let hidden = false;
  const add =
    (to: Set<() => void>) =>
    (fn: () => void): (() => void) => {
      const own = (): void => fn();
      to.add(own);
      return () => to.delete(own);
    };
  const platform: Partial<Platform> = {
    inBackground: () => hidden,
    onBackground: add(on.background),
    onForeground: add(on.foreground),
    onClosing: add(closing),
  };
  const fire = (to: Set<() => void>): void => act(() => to.forEach((fn) => fn()));

  const a = await open('a', { platform });
  const b = await open('b');
  await settle(3000);
  const check = vi.spyOn(a.screen.room, 'checkConnection');
  const said = vi.spyOn(a.screen.room, 'broadcast');
  const presence = (): EphemeralBody[] =>
    said.mock.calls.map(([body]) => body).filter((body) => body.kind.case === 'presence');

  act(() => a.screen.send.move(0.5, 0.5, 0));
  await settle();
  expect(b.screen.cursors).toEqual(['a']);
  hidden = true;
  fire(on.background);
  await settle(200);
  expect(b.screen.cursors).toEqual([]);
  act(() => a.screen.send.move(0.1, 0.1, 0)); // a handler that fires late
  await settle(200);
  expect(b.screen.cursors).toEqual([]);

  hidden = false;
  fire(on.foreground);
  expect(check).toHaveBeenCalledTimes(1);
  expect(presence()).toHaveLength(0); // we never left, so there is nothing to say

  fire(closing);
  await settle();
  expect(b.screen.people).toEqual(['b']);
  fire(on.foreground);
  await settle();
  expect(b.screen.people).toEqual(['a', 'b']);
  fire(on.foreground);
  expect(presence()).toHaveLength(2); // one goodbye, one hello

  act(() => a.tree.unmount());
  act(() => b.tree.unmount());
  await settle();
  expect([on.background.size, on.foreground.size, closing.size]).toEqual([0, 0, 0]);
});
