// @vitest-environment jsdom
import { NackError, Room } from '@aether-rt/client';
import { type EventBody, EventBodySchema, NackReason } from '@aether-rt/protocol';
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { act, cleanup, render, renderHook, screen } from '@testing-library/react';
import { type ReactNode, StrictMode, useEffect, useState } from 'react';
import { hydrateRoot, type Root } from 'react-dom/client';
import { renderToString } from 'react-dom/server';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  type Codec,
  RoomProvider,
  type RoomProviderProps,
  useBroadcast,
  useCommit,
  useConnection,
  useEphemeral,
  useRoom,
  useRoomSelector,
  useRoomState,
} from './index.js';
import { RoomContext } from './provider.js';
import { FakeServer } from './testing/fakeServer.js';

const event = (init: MessageInitShape<typeof EventBodySchema>): EventBody =>
  create(EventBodySchema, init);
const kv = (key: string, value: unknown): EventBody =>
  event({
    kind: { case: 'kvSet', value: { key, value: new TextEncoder().encode(JSON.stringify(value)) } },
  });

let server: FakeServer;
let unhandled: unknown[] = []; // not a mock: restoreAllMocks would wipe it before the check
const onUnhandled = (e: unknown): void => void unhandled.push(e);

beforeEach(() => {
  vi.useFakeTimers();
  server = new FakeServer();
  unhandled = [];
  process.on('unhandledRejection', onUnhandled);
});
afterEach(async () => {
  cleanup();
  await vi.advanceTimersByTimeAsync(0);
  expect(server.open()).toHaveLength(0); // every test: unmounting leaves no socket…
  expect(vi.getTimerCount()).toBe(0); // …and no timer
  vi.useRealTimers();
  await new Promise((r) => setTimeout(r, 0));
  expect(unhandled).toEqual([]);
  process.off('unhandledRejection', onUnhandled);
});

const settle = (ms = 0): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });

function wrapper(props: Partial<RoomProviderProps> = {}, strict = false) {
  return ({ children }: { children: ReactNode }): ReactNode => {
    const tree = (
      <RoomProvider roomId="r" dial={server.dial} {...props}>
        {children}
      </RoomProvider>
    );
    return strict ? <StrictMode>{tree}</StrictMode> : tree;
  };
}

/** Counts listeners on window and document that are still attached. */
function trackDomListeners(): () => number {
  let count = 0;
  for (const target of [window, document]) {
    const add = target.addEventListener.bind(target);
    const remove = target.removeEventListener.bind(target);
    const watched = ['online', 'offline', 'pageshow', 'pagehide', 'visibilitychange'];
    vi.spyOn(target, 'addEventListener').mockImplementation((...args: unknown[]) => {
      if (watched.includes(args[0] as string)) count++;
      add(...(args as [string, EventListener]));
    });
    vi.spyOn(target, 'removeEventListener').mockImplementation((...args: unknown[]) => {
      if (watched.includes(args[0] as string)) count--;
      remove(...(args as [string, EventListener]));
    });
  }
  return () => count;
}
afterEach(() => {
  vi.restoreAllMocks();
});

describe('RoomProvider', () => {
  it.each([false, true])(
    'one mount is one room and one socket (StrictMode: %s)',
    async (strict) => {
      const rooms = new Set<Room>();
      const { result } = renderHook(
        () => {
          const room = useRoom();
          useEffect(() => void rooms.add(room), [room]);
          return useConnection();
        },
        { wrapper: wrapper({}, strict) },
      );
      expect(result.current.status).toBe('idle');
      await settle();
      expect(result.current.status).toBe('live');
      expect(server.sockets).toHaveLength(1);
      expect(rooms.size).toBe(1);
    },
  );

  it('mounting and unmounting in one go never dials', async () => {
    for (let i = 0; i < 50; i++) render(wrapper()({ children: null })).unmount();
    await settle(60_000);
    expect(server.sockets).toHaveLength(0);
  });

  it('unmounting while the dial or the Join is pending leaves nothing behind', async () => {
    const { unmount } = render(wrapper()({ children: null }));
    await act(async () => {
      await Promise.resolve(); // connect() has run, Joined has not come
    });
    expect(server.sockets).toHaveLength(1);
    unmount();
    await settle(60_000);
    expect(server.sockets).toHaveLength(1);
    expect(server.open()).toHaveLength(0);
  });

  it('fifty quick remounts end with one socket and no leaked listener', async () => {
    const domListeners = trackDomListeners();
    const subscribed = vi.spyOn(Room.prototype, 'subscribe');
    function Reader(): ReactNode {
      useRoomState('k');
      useConnection();
      return null;
    }
    const live: number[] = [];
    for (let i = 0; i < 50; i++) {
      const { unmount } = render(wrapper({}, i % 2 === 0)({ children: <Reader /> }));
      await settle(i % 3);
      live.push(server.open().length);
      unmount();
      await settle();
    }
    expect(Math.max(...live)).toBe(1);
    expect(server.open()).toHaveLength(0);
    expect(domListeners()).toBe(0);
    const rooms = new Set(subscribed.mock.contexts as Room[]);
    expect(rooms.size).toBeGreaterThan(0);
    for (const room of rooms) expect(listenerCount(room)).toBe(0);
  });

  it('hooks that come and go inside one room leave no listener on it', async () => {
    let room: Room | undefined;
    function Reader(): ReactNode {
      useRoomState('k');
      useConnection();
      useEphemeral(() => undefined);
      return null;
    }
    function Host({ show }: { show: boolean }): ReactNode {
      const r = useRoom();
      useEffect(() => void (room = r), [r]);
      return show ? <Reader /> : null;
    }
    const tree = (show: boolean) => wrapper({}, true)({ children: <Host show={show} /> });
    const { rerender } = render(tree(false));
    await settle();
    for (let i = 0; i < 20; i++) {
      rerender(tree(true));
      rerender(tree(false));
    }
    expect(room && listenerCount(room)).toBe(0);
    rerender(tree(true));
    expect(room && listenerCount(room)).toBeGreaterThan(0);
  });

  it('a changed room id leaves the old room and never shows its state in the new one', async () => {
    server.append('a', kv('k', 'from a'));
    server.append('b', kv('k', 'from b'));
    const seen: string[] = [];
    function Reader({ id }: { id: string }): ReactNode {
      const [value] = useRoomState<string>('k');
      seen.push(`${id}:${value ?? '-'}`);
      return null;
    }
    const tree = (id: string) => (
      <StrictMode>
        <RoomProvider roomId={id} dial={server.dial}>
          <Reader id={id} />
        </RoomProvider>
      </StrictMode>
    );
    const { rerender } = render(tree('a'));
    await settle();
    rerender(tree('b'));
    await settle();
    expect(new Set(seen)).toEqual(new Set(['a:-', 'a:from a', 'b:-', 'b:from b']));
    expect(server.open().map((s) => s.roomId)).toEqual(['b']);

    // Back and forth faster than anything can connect: only the last one stays.
    for (const id of ['a', 'b', 'a', 'b', 'a']) rerender(tree(id));
    await settle();
    expect(server.open().map((s) => s.roomId)).toEqual(['a']);
    expect(seen.at(-1)).toBe('a:from a');
  });

  it('an inline dial does not reconnect, and a reconnect uses the latest one', async () => {
    const used: string[] = [];
    const tree = (name: string) => (
      <RoomProvider
        roomId="r"
        options={{ reconnectDelayMs: () => 10 }}
        dial={() => {
          used.push(name);
          return server.dial();
        }}
      />
    );
    const { rerender } = render(tree('first'));
    await settle();
    rerender(tree('second'));
    await settle();
    expect(used).toEqual(['first']);
    server.dropAll();
    await settle(10);
    expect(used).toEqual(['first', 'second']);
  });

  it('opens a fresh room when effects are restored long after being torn down', async () => {
    // What <Activity> does: state survives, effects do not.
    server.append('r', kv('k', 1));
    const values: unknown[] = [];
    function Reader(): ReactNode {
      values.push(useRoomState('k')[0]);
      return null;
    }
    const { Activity } = await import('react');
    const tree = (mode: 'visible' | 'hidden') => (
      <Activity mode={mode}>
        <RoomProvider roomId="r" dial={server.dial}>
          <Reader />
        </RoomProvider>
      </Activity>
    );
    const { rerender } = render(tree('visible'));
    await settle();
    rerender(tree('hidden'));
    await settle(1000);
    expect(server.open()).toHaveLength(0);
    server.append('r', kv('k', 2));
    rerender(tree('visible'));
    await settle();
    expect(server.open()).toHaveLength(1);
    expect(values.at(-1)).toBe(2);
  });

  it('checks the connection when the browser says it is back online', async () => {
    render(wrapper({ options: { reconnectDelayMs: () => 3_600_000 } })({ children: null }));
    await settle();
    server.dropAll();
    await settle(5000);
    expect(server.open()).toHaveLength(0);
    window.dispatchEvent(new Event('online'));
    await settle();
    expect(server.open()).toHaveLength(1);
  });

  it('hooks outside a provider say what is wrong', () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    expect(() => renderHook(() => useRoom())).toThrow('inside <RoomProvider>');
  });
});

describe('useConnection', () => {
  it('follows a drop and recovery, and counts unsaved writes', async () => {
    const { result } = renderHook(() => ({ c: useConnection(), commit: useCommit()[0] }), {
      wrapper: wrapper({ options: { reconnectDelayMs: () => 1000 } }),
    });
    await settle();
    act(() => server.dropAll());
    expect(result.current.c.status).toBe('reconnecting');
    act(() => void result.current.commit({ kind: kv('k', 1).kind }));
    expect(result.current.c.pendingCommits).toBe(1);
    await settle(1000);
    expect(result.current.c).toEqual({ status: 'live', pendingCommits: 0, error: undefined });
    expect(server.log('r')).toHaveLength(1);
  });

  it('reports a refused room without an unhandled rejection', async () => {
    server.refuseJoin = 'PERMISSION_DENIED';
    const { result } = renderHook(() => useConnection(), { wrapper: wrapper() });
    await settle();
    expect(result.current.status).toBe('closed');
    expect(result.current.error?.message).toContain('PERMISSION_DENIED');
  });
});

describe('useRoomState', () => {
  const useCounter = () => useRoomState<number>('n');

  it('is undefined until set, then the same for every client', async () => {
    const a = renderHook(useCounter, { wrapper: wrapper() });
    const b = renderHook(useCounter, { wrapper: wrapper({}, true) });
    await settle();
    expect(a.result.current[0]).toBeUndefined();
    act(() => void a.result.current[1](1));
    expect(a.result.current[0]).toBeUndefined(); // not confirmed yet
    expect(a.result.current[2].pending).toBe(true);
    await settle();
    expect(a.result.current[0]).toBe(1);
    expect(a.result.current[2]).toEqual({ pending: false, error: undefined });
    expect(b.result.current[0]).toBe(1);
  });

  it('updates made in one go build on each other, like useState', async () => {
    const { result } = renderHook(useCounter, { wrapper: wrapper() });
    await settle();
    act(() => {
      for (let i = 0; i < 3; i++) void result.current[1]((n) => (n ?? 0) + 1);
    });
    await settle();
    expect(result.current[0]).toBe(3);
    server.append('r', kv('n', 10)); // someone else: the next update builds on theirs
    act(() => void result.current[1]((n) => (n ?? 0) + 1));
    await settle();
    expect(result.current[0]).toBe(11);
  });

  it('keeps writes made before joining and while offline', async () => {
    const { result } = renderHook(
      () => {
        const [value, set] = useRoomState<string>('n');
        const [first] = useState('early');
        useEffect(() => void set(first), [set, first]);
        return { value, set };
      },
      { wrapper: wrapper({ options: { reconnectDelayMs: () => 1000 } }) },
    );
    await settle();
    expect(result.current.value).toBe('early');
    server.up = false;
    act(() => server.dropAll());
    act(() => void result.current.set('offline'));
    await settle(120_000);
    server.up = true;
    await settle(1000);
    expect(result.current.value).toBe('offline');
    expect(server.log('r')).toHaveLength(2); // each write once
  });

  it('a refused write reports an error, clears on the next one, and may be ignored', async () => {
    server.refuse = () => NackReason.PERMISSION_DENIED;
    const { result } = renderHook(useCounter, { wrapper: wrapper() });
    await settle();
    act(() => void result.current[1](1));
    await settle();
    expect(result.current[2].error).toBeInstanceOf(NackError);
    expect(result.current[2].pending).toBe(false);
    server.refuse = undefined;
    act(() => void result.current[1]((n) => (n ?? 0) + 1));
    expect(result.current[2].error).toBeUndefined();
    await settle();
    expect(result.current[0]).toBe(1); // the refused 1 was not built upon
  });

  it('keeps the value identity when a snapshot brings the same bytes', async () => {
    server.append('r', kv('n', { deep: [1] }));
    const { result } = renderHook(() => useRoomState<object>('n'), { wrapper: wrapper() });
    await settle();
    const before = result.current[0];
    expect(before).toEqual({ deep: [1] });
    act(() =>
      server.sockets[0]?.push({
        case: 'joined',
        value: {
          roomId: 'r',
          clientId: server.sockets[0].clientId,
          snapshot: {
            roomSeq: 1n,
            state: { entries: { n: new TextEncoder().encode('{"deep":[1]}') } },
          },
        },
      }),
    );
    expect(result.current[0]).toBe(before);
  });

  it('does not re-render for other keys', async () => {
    let renders = 0;
    renderHook(() => (renders++, useCounter()), { wrapper: wrapper() });
    await settle();
    const before = renders;
    act(() => server.append('r', kv('other', 1)));
    expect(renders).toBe(before);
  });

  it('switches keys, and survives bytes it cannot decode', async () => {
    server.append('r', kv('a', 1));
    server.append(
      'r',
      event({ kind: { case: 'kvSet', value: { key: 'b', value: new Uint8Array([0xff]) } } }),
    );
    const { result, rerender } = renderHook(({ k }) => useRoomState<number>(k), {
      wrapper: wrapper(),
      initialProps: { k: 'a' },
    });
    await settle();
    expect(result.current[0]).toBe(1);
    rerender({ k: 'b' });
    expect(result.current[0]).toBeUndefined();
    expect(result.current[2].error?.message).toContain('could not be decoded');
  });

  it('uses the given codec both ways', async () => {
    const upper: Codec<string> = {
      encode: (v) => new TextEncoder().encode(v.toUpperCase()),
      decode: (b) => new TextDecoder().decode(b),
    };
    const { result } = renderHook(() => useRoomState('n', upper), { wrapper: wrapper() });
    await settle();
    act(() => void result.current[1]('x'));
    await settle();
    expect(result.current[0]).toBe('X');
  });
});

describe('useRoomState, when something is wrong', () => {
  it('starts afresh for a new key, whatever became of the write to the old one', async () => {
    const { result, rerender } = renderHook(({ k }) => useRoomState<number>(k), {
      wrapper: wrapper(),
      initialProps: { k: 'a' },
    });
    await settle();
    const setA = result.current[1];
    server.refuse = () => NackReason.PERMISSION_DENIED;
    act(() => void setA(1));
    await settle();
    server.refuse = undefined;
    expect(result.current[2].error).toBeInstanceOf(NackError);
    rerender({ k: 'b' });
    expect(result.current[2]).toEqual({ pending: false, error: undefined });

    act(() => void result.current[1](1));
    expect(result.current[2].pending).toBe(true);
    act(() => void setA(2)); // an old handler still holds this one
    expect(result.current[2].pending).toBe(true);
    await settle();
    expect(result.current[2]).toEqual({ pending: false, error: undefined });
    expect(result.current[0]).toBe(1);

    act(() => void result.current[1](3));
    rerender({ k: 'c' });
    await settle(); // the write to b is confirmed after we moved on
    act(() => void result.current[1](4));
    expect(result.current[2].pending).toBe(true);
    await settle();
  });

  it('reports a value or an updater that throws, and writes nothing', async () => {
    const { result } = renderHook(() => useRoomState<unknown>('k'), { wrapper: wrapper() });
    await settle();
    const logged = server.log('r').length;
    for (const bad of [
      undefined,
      1n,
      () => {
        throw new Error('no');
      },
    ]) {
      let returned: unknown;
      act(() => void (returned = result.current[1](bad)));
      await expect(returned).rejects.toThrow();
      expect(result.current[2].error).toBeInstanceOf(Error);
      expect(result.current[2].pending).toBe(false);
    }
    act(() => void result.current[1](undefined)); // ignored: must not be an unhandled rejection
    act(() => void result.current[1]('fine'));
    await settle();
    expect(result.current[0]).toBe('fine');
    expect(result.current[2].error).toBeUndefined();
    expect(server.log('r')).toHaveLength(logged + 1);
  });

  it('lets an updater replace bytes it cannot read', async () => {
    const { result } = renderHook(() => useRoomState<number>('k'), { wrapper: wrapper() });
    await settle();
    act(() => {
      server.append(
        'r',
        event({ kind: { case: 'kvSet', value: { key: 'k', value: new Uint8Array() } } }),
      );
    });
    await settle();
    expect(result.current[2].error?.message).toContain('decoded');
    act(() => void result.current[1]((n) => (n ?? 10) + 1));
    await settle();
    expect(result.current[0]).toBe(11);
  });
});

describe('server rendering', () => {
  it.each([
    ['gone live', undefined, 'live 0 v ok'],
    ['been refused', 'PERMISSION_DENIED', 'closed 0 none join rejected: PERMISSION_DENIED: no'],
  ])('hydrates without a mismatch after the room has %s', async (_, refuseJoin, shown) => {
    server.refuseJoin = refuseJoin;
    const View = (): ReactNode => {
      const { status, pendingCommits, error } = useConnection();
      const [value = 'none'] = useRoomState<string>('k');
      return <p>{`${status} ${pendingCommits} ${value} ${error?.message ?? 'ok'}`}</p>;
    };
    const room = new Room({ roomId: 'r', dial: server.dial });
    const html = renderToString(
      <RoomContext.Provider value={room}>
        <View />
      </RoomContext.Provider>,
    );
    expect(html).toContain('idle 0 none ok');
    server.append('r', kv('k', 'v'));
    await settle();
    room.connect().catch(() => undefined);
    await settle();
    const div = document.createElement('div');
    div.innerHTML = html;
    const mismatch = vi.fn();
    let root: Root | undefined;
    act(() => {
      root = hydrateRoot(
        div,
        <RoomContext.Provider value={room}>
          <View />
        </RoomContext.Provider>,
        { onRecoverableError: mismatch },
      );
    });
    expect(mismatch).not.toHaveBeenCalled();
    expect(div.textContent).toBe(shown);
    act(() => root?.unmount());
    room.close();
  });
});

describe('useRoomSelector', () => {
  it('also follows the connection', async () => {
    const { result } = renderHook(() => useRoomSelector((room) => room.status()), {
      wrapper: wrapper(),
    });
    await settle();
    expect(result.current).toBe('live');
    server.up = false;
    act(() => server.dropAll());
    expect(result.current).toBe('reconnecting');
  });
});

describe('useCommit', () => {
  it('a write to a room we left does not mark the new one as pending or failed', async () => {
    server.commits = false;
    let api: ReturnType<typeof useCommit> | undefined;
    function Writer(): ReactNode {
      const value = useCommit();
      useEffect(() => void (api = value));
      return null;
    }
    const tree = (id: string) => (
      <RoomProvider roomId={id} dial={server.dial}>
        <Writer />
      </RoomProvider>
    );
    const { rerender } = render(tree('a'));
    await settle();
    act(() => void api?.[0]({ kind: kv('k', 1).kind }));
    expect(api?.[1].pending).toBe(true);
    rerender(tree('b'));
    expect(api?.[1]).toEqual({ pending: false, error: undefined });
    await settle(); // the old room closes and rejects its write
    expect(api?.[1]).toEqual({ pending: false, error: undefined });
  });
});

describe('ephemeral hooks', () => {
  it('throttles to the latest value and always sends the last one', async () => {
    const got: string[] = [];
    renderHook(
      () => useEphemeral((_, b) => b.kind.case === 'kvSet' && got.push(b.kind.value.key)),
      { wrapper: wrapper() },
    );
    const { result } = renderHook(() => useBroadcast(100), { wrapper: wrapper() });
    await settle();
    const send = (key: string) =>
      result.current({ kind: { case: 'kvSet', value: { key, value: new Uint8Array() } } });
    for (let i = 0; i < 25; i++) {
      send(String(i));
      await settle(10);
    }
    expect(got).toEqual(['0', '9', '19']);
    await settle(1000);
    expect(got).toEqual(['0', '9', '19', '24']);
    send('later');
    await settle();
    expect(got.at(-1)).toBe('later'); // idle again: at once
  });

  it('keeps a waiting value when the interval changes', async () => {
    const got: number[] = [];
    const { result, rerender } = renderHook(
      ({ ms }) => {
        useEphemeral((_, b) => void (b.kind.case === 'cursor' && got.push(b.kind.value.x)));
        return useBroadcast(ms);
      },
      { wrapper: wrapper(), initialProps: { ms: 100 } },
    );
    await settle();
    const at = (x: number) => result.current({ kind: { case: 'cursor', value: { x, y: 0 } } });
    at(1);
    at(2);
    rerender({ ms: 50 });
    await settle(100);
    expect(got).toEqual([1, 2]);
    at(3);
    await settle(50);
    expect(got).toEqual([1, 2, 3]);
    rerender({ ms: 0 });
    await settle(100);
    at(4);
    at(5);
    await settle();
    expect(got).toEqual([1, 2, 3, 4, 5]);
  });

  it('sends what it held back when throttling is switched off', async () => {
    const got: number[] = [];
    const { result, rerender } = renderHook(
      ({ ms }) => {
        useEphemeral((_, b) => void (b.kind.case === 'cursor' && got.push(b.kind.value.x)));
        return useBroadcast(ms);
      },
      { wrapper: wrapper(), initialProps: { ms: 1000 } },
    );
    await settle();
    const at = (x: number) => result.current({ kind: { case: 'cursor', value: { x, y: 0 } } });
    at(1);
    at(2);
    rerender({ ms: 0 });
    at(3);
    at(4);
    await settle();
    expect(got).toEqual([1, 2, 3, 4]);
  });

  it('a sender kept from the old room cannot hold back or redirect the new one', async () => {
    const got: string[] = [];
    let send: ReturnType<typeof useBroadcast> = () => undefined;
    const Probe = ({ roomId }: { roomId: string }): ReactNode => {
      const broadcast = useBroadcast(100);
      useEffect(() => void (send = broadcast), [broadcast]);
      useEphemeral((_, b) => {
        if (b.kind.case === 'cursor') got.push(`${roomId}${b.kind.value.x}`);
      });
      return null;
    };
    const page = (roomId: string): ReactNode => (
      <RoomProvider roomId={roomId} dial={server.dial}>
        <Probe roomId={roomId} />
      </RoomProvider>
    );
    const at = (x: number) => ({ kind: { case: 'cursor' as const, value: { x, y: 0 } } });
    const { rerender } = render(page('a'));
    await settle();
    const old = send;
    rerender(page('b'));
    await settle();
    old(at(1));
    send(at(2));
    await settle();
    expect(got).toEqual(['b2']);
  });

  it('calls the latest handler', async () => {
    const calls: string[] = [];
    const { rerender } = renderHook(({ n }) => useEphemeral(() => calls.push(n)), {
      wrapper: wrapper(),
      initialProps: { n: 'old' },
    });
    await settle();
    rerender({ n: 'new' });
    act(() =>
      server.sockets[0]?.push({
        case: 'ephemeral',
        value: {
          roomId: 'r',
          originClientId: 'x',
          body: { kind: { case: 'presence', value: {} } },
        },
      }),
    );
    expect(calls).toEqual(['new']);
  });
});

it('renders on a page as expected', async () => {
  function App(): ReactNode {
    const [n, set] = useRoomState<number>('n');
    return <button onClick={() => void set((v) => (v ?? 0) + 1)}>{n ?? 'none'}</button>;
  }
  render(wrapper({}, true)({ children: <App /> }));
  await settle();
  act(() => screen.getByRole('button').click());
  await settle();
  expect(screen.getByRole('button').textContent).toBe('1');
});

function listenerCount(room: Room): number {
  const sets = Object.values(room)
    .map((v: unknown) => (v as { entries?: unknown } | undefined)?.entries)
    .filter((v): v is Set<unknown> => v instanceof Set);
  expect(sets).toHaveLength(6); // state, connection, ephemeral, refusals, events, resets
  return sets.reduce((n, s) => n + s.size, 0);
}
