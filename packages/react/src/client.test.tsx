// @vitest-environment jsdom
import {
  type Client,
  CLOSE_TOKEN_ENDED,
  defaultPlatform,
  type Dialer,
  type Room,
  watchConnectivity,
} from '@aether-rt/client';
import { act, cleanup, render } from '@testing-library/react';
import { type ReactNode, StrictMode } from 'react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import { AetherProvider, RoomProvider, useConnection, useRoom } from './index.js';
import { FakeServer } from './testing/fakeServer.js';

let server: FakeServer;
beforeEach(() => {
  vi.useFakeTimers();
  server = new FakeServer();
});
afterEach(async () => {
  cleanup();
  await vi.advanceTimersByTimeAsync(0);
  expect(server.open()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
  vi.useRealTimers();
  vi.restoreAllMocks();
});
const settle = (ms = 0): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });

/** Writes down which of its dialers dialled, as `name/room`. */
function fakeClient(name: string, dials: string[]): Client {
  return {
    platform: { ...defaultPlatform, randomId: () => `${name}-id` },
    attach: (room) => watchConnectivity(room),
    dialer: (roomId) => () => {
      dials.push(`${name}/${roomId}`);
      return server.dial();
    },
  };
}

function Status(): ReactNode {
  return `${useConnection().status} ${useRoom().platform.randomId()}`;
}
const shown = (): string => document.body.textContent;
const app = (client: Client, roomId = 'maths', dial?: Dialer): ReactNode => (
  <AetherProvider client={client}>
    <RoomProvider roomId={roomId} {...(dial && { dial })}>
      <Status />
    </RoomProvider>
  </AetherProvider>
);

it.each([false, true])('a room joins through the client (StrictMode: %s)', async (strict) => {
  const dials: string[] = [];
  const tree = app(fakeClient('a', dials));
  render(strict ? <StrictMode>{tree}</StrictMode> : tree);
  await settle();
  expect(shown()).toBe('live a-id');
  expect(dials).toEqual(['a/maths']);
});

it('each room has a dialer, and so a token, of its own; a reconnect uses the same', async () => {
  const dials: string[] = [];
  const client = fakeClient('a', dials);
  const dialer = vi.spyOn(client, 'dialer');
  const { rerender } = render(app(client));
  await settle();
  rerender(app(client));
  server.dropAll({ code: CLOSE_TOKEN_ENDED, reason: '' });
  await settle(1000);
  expect(dialer).toHaveBeenCalledTimes(1);
  rerender(app(client, 'physics'));
  await settle();
  expect(shown()).toBe('live a-id');
  expect(dials).toEqual(['a/maths', 'a/maths', 'a/physics']);
  expect(dialer).toHaveBeenCalledTimes(2);
});

it('the client looks after the room, from the first connect until it is closed', async () => {
  const client = fakeClient('a', []);
  const detach = vi.fn();
  const attach = vi.spyOn(client, 'attach').mockReturnValue(detach);
  const listen = vi.spyOn(window, 'addEventListener');
  const { unmount } = render(<StrictMode>{app(client)}</StrictMode>);
  await settle();
  expect(attach).toHaveBeenCalledTimes(1);
  const [room] = attach.mock.calls[0] as [Room];
  expect(room.status()).toBe('live');
  server.dropAll();
  await settle(1000);
  expect(attach).toHaveBeenCalledTimes(1);
  expect(detach).not.toHaveBeenCalled();
  expect(listen.mock.calls.filter(([type]) => type === 'online')).toEqual([]);
  unmount();
  await settle();
  expect(room.status()).toBe('closed');
  expect(detach).toHaveBeenCalledTimes(1);
});

it('a new client does not reconnect, and the next connection uses it', async () => {
  const dials: string[] = [];
  const { rerender } = render(app(fakeClient('a', dials)));
  await settle();
  rerender(app(fakeClient('b', dials)));
  await settle(1000);
  expect(dials).toEqual(['a/maths']);
  server.dropAll();
  await settle(1000);
  expect(dials).toEqual(['a/maths', 'b/maths']);
  expect(shown()).toContain('live');
});

it('a new client, or a dial in its place, looks after the room from then on', async () => {
  const log: string[] = [];
  const watched = (name: string): Client => ({
    ...fakeClient(name, []),
    attach: () => {
      log.push(`+${name}`);
      return () => void log.push(`-${name}`);
    },
  });
  const { rerender, unmount } = render(app(watched('a')));
  await settle();
  rerender(app(watched('b')));
  await settle();
  expect(log).toEqual(['+a', '-a', '+b']);
  const listen = vi.spyOn(window, 'addEventListener');
  rerender(app(watched('b'), 'maths', server.dial));
  await settle();
  expect(log).toEqual(['+a', '-a', '+b', '-b']);
  expect(listen.mock.calls.filter(([type]) => type === 'online')).toHaveLength(1);
  unmount();
  await settle();
  expect(log).toHaveLength(4);
});

it('a dial of its own wins over the client', async () => {
  const dials: string[] = [];
  render(app(fakeClient('a', dials), 'maths', server.dial));
  await settle();
  expect(dials).toEqual([]);
  expect(shown()).toMatch(/^live (?!a-id)/);
});

it('with neither, it says what is missing', () => {
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
  expect(() => render(<RoomProvider roomId="maths" />)).toThrow(
    'needs a client from <AetherProvider>',
  );
});
