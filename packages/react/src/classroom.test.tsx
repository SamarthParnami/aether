// @vitest-environment jsdom
import { NackReason, Role } from '@aether/protocol';
import { act, cleanup, renderHook } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  type Participant,
  PresenceProvider,
  RoomProvider,
  useAdminOverride,
  useCursors,
  useCursorSender,
  useHand,
  useMuted,
  useParticipants,
  useRaisedHands,
  useSlide,
} from './index.js';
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

const inRoom = ({ children }: { children: ReactNode }): ReactNode => (
  <RoomProvider roomId="r" dial={server.dial} options={{ reconnectDelayMs: () => 1000 }}>
    {children}
  </RoomProvider>
);
const as = (me: Participant) => ({
  reactStrictMode: true,
  wrapper: ({ children }: { children: ReactNode }): ReactNode =>
    inRoom({ children: <PresenceProvider me={me}>{children}</PresenceProvider> }),
});
const person = (participantId: string, role = Role.STUDENT): Participant => ({
  participantId,
  displayName: participantId.toUpperCase(),
  role,
});
const ids = (r: { current: readonly Participant[] }): string[] =>
  r.current.map((p) => p.participantId);
const presenceSent = (): number =>
  server.sockets
    .flatMap((s) => s.received)
    .filter((m) => m.body.case === 'broadcast' && m.body.value.body?.kind.case === 'presence')
    .length;

describe('classroom hooks', () => {
  it('slide, mute and hand reach everyone, and a late joiner', async () => {
    const use = () => ({
      slide: useSlide(),
      muted: useMuted('s1'),
      hand: useHand('s1'),
      hands: useRaisedHands(),
    });
    const teacher = renderHook(use, { wrapper: inRoom });
    const student = renderHook(use, { wrapper: inRoom });
    await settle();
    expect(student.result.current.slide[0]).toBeUndefined();
    act(() => {
      void teacher.result.current.slide[1]({ deckId: 'd', slideIndex: 3 });
      void teacher.result.current.muted[1](true);
      void student.result.current.hand[1](true);
    });
    await settle();
    const late = renderHook(use, { wrapper: inRoom });
    await settle();
    for (const { result } of [teacher, student, late]) {
      expect(result.current.slide[0]).toEqual({ deckId: 'd', slideIndex: 3 });
      expect(result.current.muted[0]).toBe(true);
      expect(result.current.hand[0]).toBe(true);
      expect(result.current.hands).toEqual(['s1']);
    }
    act(() => {
      void teacher.result.current.hand[1](false);
      void teacher.result.current.muted[1](false);
    });
    await settle();
    expect(student.result.current.hands).toEqual([]);
    expect(student.result.current.muted[0]).toBe(false);
  });

  it('an admin pin wins until released, then the latest ordinary value is back', async () => {
    const { result } = renderHook(
      () => ({ slide: useSlide(), muted: useMuted('s1'), admin: useAdminOverride() }),
      { wrapper: inRoom },
    );
    await settle();
    expect(result.current.admin.overrides).toBeUndefined();
    act(() => {
      void result.current.admin.pinSlide({ deckId: 'd', slideIndex: 9 }, 'fire drill');
      void result.current.admin.pinMute('s1', true, 'noise');
      void result.current.slide[1]({ deckId: 'd', slideIndex: 2 });
    });
    await settle();
    expect(result.current.slide[0]).toMatchObject({ slideIndex: 9 });
    expect(result.current.slide[2].pin?.reason).toBe('fire drill');
    expect(result.current.muted[0]).toBe(true);
    expect(result.current.muted[2].pin?.reason).toBe('noise');
    act(() => void result.current.admin.releaseSlide());
    await settle();
    expect(result.current.slide[0]).toEqual({ deckId: 'd', slideIndex: 2 });
    expect(result.current.muted[0]).toBe(true); // only the slide was released
    act(() => void result.current.admin.releaseMute('s1'));
    await settle();
    expect(result.current.muted[0]).toBe(false);
    expect(result.current.admin.overrides).toBeUndefined();
  });

  it('a refused action shows its error and changes nothing', async () => {
    server.refuse = (body) =>
      body.kind.case === 'slideSet' ? NackReason.PERMISSION_DENIED : undefined;
    const { result } = renderHook(() => useSlide(), { wrapper: inRoom });
    await settle();
    act(() => void result.current[1]({ deckId: 'd', slideIndex: 1 }).catch(() => undefined));
    await settle();
    expect(result.current[0]).toBeUndefined();
    expect(result.current[2].error?.message).toContain('PERMISSION_DENIED');
  });
});

describe('presence', () => {
  it('everyone sees everyone within seconds, whatever the order they came in', async () => {
    const a = renderHook(useParticipants, as(person('a', Role.TEACHER)));
    expect(ids(a.result)).toEqual(['a']); // ourselves at once, before any connection
    await settle(10_000);
    const b = renderHook(useParticipants, as(person('b')));
    await settle(3000);
    expect(ids(a.result)).toEqual(['a', 'b']);
    expect(b.result.current).toEqual([person('a', Role.TEACHER), person('b')]);
  });

  it('a clean exit shows at once, a crash after the silence', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    const b = renderHook(useParticipants, as(person('b')));
    renderHook(useParticipants, as(person('c')));
    await settle(3000);
    expect(ids(a.result)).toEqual(['a', 'b', 'c']);
    b.unmount();
    await settle();
    expect(ids(a.result)).toEqual(['a', 'c']);

    const crashed = server.open()[1]; // c, silently
    if (crashed) crashed.isOpen = false;
    server.up = false; // and it cannot come back
    await settle(90_000);
    expect(ids(a.result)).toEqual(['a', 'c']);
    await settle(45_000);
    expect(ids(a.result)).toEqual(['a']);
  });

  it('tolerates a background tab whose timers run once a minute', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    await settle();
    const seen = new Set<number>();
    for (let i = 0; i < 10; i++) {
      server.ephemeral('r', 'c-slow', {
        $typeName: 'aether.v1.EphemeralBody',
        kind: {
          case: 'presence',
          value: { $typeName: 'aether.v1.Presence', ...person('slow'), leaving: false },
        },
      });
      for (let s = 0; s < 60; s += 10) {
        await settle(10_000);
        seen.add(a.result.current.length);
      }
    }
    expect([...seen]).toEqual([2]);
  });

  it('one person in two tabs is one entry, and closing one tab keeps them', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    renderHook(useParticipants, as(person('b')));
    const second = renderHook(useParticipants, as(person('b')));
    const mine = renderHook(useParticipants, as(person('a')));
    await settle(3000);
    expect(ids(a.result)).toEqual(['a', 'b']);
    second.unmount();
    mine.unmount();
    await settle();
    expect(ids(a.result)).toEqual(['a', 'b']);
  });

  it('being offline ourselves does not empty the room', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    renderHook(useParticipants, as(person('b')));
    await settle(3000);
    server.up = false;
    act(() => server.dropAll());
    await settle(600_000);
    expect(ids(a.result)).toEqual(['a', 'b']);
    server.up = true;
    await settle(200_000);
    expect(ids(a.result)).toEqual(['a', 'b']);
  });

  it('coming back alone does not drop someone whose next beat is still to come', async () => {
    // We beat at 30, 60, …; they beat at 10, 40, 70, …. Away from 69 to 148, we last heard them at 40
    // (too long ago) and check at 150, before they speak again at 160. They never missed us, so they
    // will not greet us either.
    const a = renderHook(useParticipants, as(person('a')));
    await settle(10_000);
    renderHook(useParticipants, as(person('b')));
    await settle(59_000);
    server.up = false;
    act(() => server.open()[0]?.drop());
    await settle(78_500);
    server.up = true;
    for (let s = 0; s < 30; s++) {
      await settle(1000);
      expect(ids(a.result)).toEqual(['a', 'b']);
    }
  });

  it('a changed name reaches the others', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    let me = person('b');
    const b = renderHook(useParticipants, {
      wrapper: ({ children }) =>
        inRoom({ children: <PresenceProvider me={me}>{children}</PresenceProvider> }),
    });
    await settle(3000);
    me = { ...me, displayName: 'Bee' };
    b.rerender();
    await settle();
    expect(a.result.current[1]?.displayName).toBe('Bee');
  });

  it('says goodbye when the page goes away, and hello when it returns', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    renderHook(useParticipants, as(person('b')));
    await settle(3000);
    server.open()[1]?.push(undefined); // an empty frame is ignored
    const before = presenceSent();
    act(() => void window.dispatchEvent(new Event('pagehide')));
    await settle();
    expect(ids(a.result)).toEqual(['a']);
    act(() => void window.dispatchEvent(new Event('pageshow')));
    await settle();
    expect(ids(a.result)).toEqual(['a', 'b']);
    expect(presenceSent() - before).toBe(4);
    await settle(3000);
  });

  it('a whole class joining at once costs a few messages each, not one per pair', async () => {
    const people = Array.from({ length: 30 }, (_, i) => person(`p${String(i).padStart(2, '0')}`));
    const hooks = people.map((p) => renderHook(useParticipants, as(p)));
    await settle(10_000);
    for (const { result } of hooks) expect(result.current).toHaveLength(30);
    expect(presenceSent()).toBeLessThanOrEqual(30 * 3);
    const quiet = presenceSent();
    await settle(60_000);
    expect(presenceSent() - quiet).toBe(30 * 2); // one each per 30s
  });

  it('needs its provider', () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    expect(() => renderHook(useParticipants, { wrapper: inRoom })).toThrow('<PresenceProvider>');
  });
});

describe('cursors', () => {
  const useBoth = (id: string) => ({ cursors: useCursors(), send: useCursorSender(id) });

  it('shows the others, not ourselves, until they hide', async () => {
    const t = renderHook(() => useBoth('t'), { wrapper: inRoom });
    const s = renderHook(() => useBoth('s'), { wrapper: inRoom });
    await settle();
    act(() => t.result.current.send.move(0.25, 0.5, 2));
    await settle();
    expect(s.result.current.cursors.get('t')).toEqual({
      participantId: 't',
      x: 0.25,
      y: 0.5,
      slideIndex: 2,
    });
    expect(t.result.current.cursors.size).toBe(0);
    act(() => t.result.current.send.hide());
    await settle(100);
    expect(s.result.current.cursors.size).toBe(0);
    await settle(100);
  });

  it('sends at most ten a second while the pointer moves', async () => {
    const t = renderHook(() => useBoth('t'), { wrapper: inRoom });
    await settle();
    for (let i = 0; i < 100; i++) {
      t.result.current.send.move(i / 100, 0, 0);
      await settle(10);
    }
    const sent = server.sockets[0]?.received.filter((m) => m.body.case === 'broadcast').length;
    expect(sent).toBeLessThanOrEqual(11);
    expect(sent).toBeGreaterThanOrEqual(9);
    await settle(200);
  });

  it('drops a pointer that fell silent without hiding', async () => {
    const t = renderHook(() => useBoth('t'), { wrapper: inRoom });
    const s = renderHook(() => useBoth('s'), { wrapper: inRoom });
    await settle();
    act(() => t.result.current.send.move(0, 0, 0));
    await settle(9000);
    expect(s.result.current.cursors.size).toBe(1);
    await settle(7000);
    expect(s.result.current.cursors.size).toBe(0);
  });
});
