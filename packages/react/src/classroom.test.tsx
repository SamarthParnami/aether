// @vitest-environment jsdom
import { EphemeralBodySchema, NackReason, Role, RoomStatus_Status } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';
import { act, cleanup, render, renderHook } from '@testing-library/react';
import { type ReactNode, useEffect } from 'react';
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
const as = (me: Participant, options: { intervalSeconds?: number } = {}) => ({
  reactStrictMode: true,
  wrapper: ({ children }: { children: ReactNode }): ReactNode =>
    inRoom({
      children: (
        <PresenceProvider me={me} {...options}>
          {children}
        </PresenceProvider>
      ),
    }),
});
const person = (participantId: string, role = Role.STUDENT): Participant => ({
  participantId,
  displayName: participantId.toUpperCase(),
  role,
});
const ids = (r: { current: readonly Participant[] }): string[] =>
  r.current.map((p) => p.participantId);
const hello = (from: string, who: Participant, intervalSeconds = 0): void =>
  server.ephemeral(
    'r',
    from,
    create(EphemeralBodySchema, { kind: { case: 'presence', value: { ...who, intervalSeconds } } }),
  );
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

  it('the outcome of a write about one person never shows on another', async () => {
    server.refuse = () => NackReason.PERMISSION_DENIED;
    const { result, rerender } = renderHook(
      ({ id }) => ({ mute: useMuted(id), hand: useHand(id) }),
      {
        wrapper: inRoom,
        initialProps: { id: 'a' },
      },
    );
    await settle();
    act(() => {
      void result.current.mute[1](true);
      void result.current.hand[1](true);
    });
    await settle();
    expect(result.current.mute[2].error).toBeDefined();
    expect(result.current.hand[2].error).toBeDefined();
    rerender({ id: 'b' });
    expect(result.current.mute[2].error).toBeUndefined();
    expect(result.current.hand[2].error).toBeUndefined();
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
      hello('c-slow', person('slow'));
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
    // They never missed us, so they do not greet us: we last heard them 108s before we are back.
    vi.spyOn(Math, 'random').mockReturnValue(0.5);
    const a = renderHook(useParticipants, as(person('a')));
    await settle(10_000);
    hello('c-b', person('b'));
    await settle(30_000);
    hello('c-b', person('b'));
    await settle(29_000);
    server.up = false;
    act(() => server.dropAll());
    await settle(78_500);
    server.up = true;
    for (let s = 0; s < 12; s++) {
      await settle(1000);
      expect(ids(a.result)).toEqual(['a', 'b']);
    }
    expect(server.open()).toHaveLength(1); // we were back
    await settle(110_000); // and if they stay silent, they do go
    expect(ids(a.result)).toEqual(['a']);
  });

  it('nobody disappears while a quiet room stays frozen', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    const b = renderHook(useParticipants, as(person('b')));
    await settle(3000);
    for (const socket of server.open())
      socket.push({
        case: 'roomStatus',
        value: { roomId: 'r', status: RoomStatus_Status.FROZEN },
      });
    await settle();
    const before = presenceSent();
    await settle(300_000);
    expect(presenceSent() - before).toBeGreaterThanOrEqual(2 * 8); // both keep announcing themselves
    expect(ids(a.result)).toEqual(['a', 'b']);
    expect(ids(b.result)).toEqual(['a', 'b']);
    b.unmount(); // and someone who leaves still does so at once
    await settle();
    expect(ids(a.result)).toEqual(['a']);
  });

  it('waking up from sleep does not empty the room', async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0.5); // our next beat comes 31.5s after their hello
    const a = renderHook(useParticipants, as(person('a')));
    await settle(5000);
    hello('c-b', person('b'));
    await settle(5000);
    vi.setSystemTime(Date.now() + 300_000); // five minutes in which no timer ran
    const before = presenceSent();
    for (let s = 0; s < 35; s++) {
      await settle(1000);
      expect(ids(a.result)).toEqual(['a', 'b']); // silent so far, but so were we
    }
    expect(presenceSent()).toBe(before + 1);
  });

  it.each([
    { ours: 120, theirs: 30, asleep: 110 },
    { ours: 120, theirs: 30, asleep: 200 },
    { ours: 20, theirs: 120, asleep: 600 },
  ])(
    'waking up after $asleep s forgives, at $ours s for us and $theirs s for them',
    async ({ ours, theirs, asleep }) => {
      const a = renderHook(useParticipants, as(person('a'), { intervalSeconds: ours }));
      await settle();
      hello('c-b', person('b'), theirs);
      await settle(theirs * 1000);
      vi.setSystemTime(Date.now() + asleep * 1000);
      await settle(theirs * 1000);
      expect(ids(a.result)).toEqual(['a', 'b']);
      await settle((theirs * 2 + 20) * 1000); // still silent
      expect(ids(a.result)).toEqual(['a']);
    },
  );

  it('coming back forgives, however long the link was down', async () => {
    const a = renderHook(useParticipants, as(person('a'), { intervalSeconds: 120 }));
    await settle();
    hello('c-b', person('b'), 30);
    server.up = false;
    act(() => server.dropAll());
    await settle(110_000);
    server.up = true;
    await settle(20_000);
    expect(server.open()).toHaveLength(1);
    expect(ids(a.result)).toEqual(['a', 'b']);
  });

  it.each([20, 30, 120])(
    'a hidden tab, with timers at one a minute, still drops who vanished (every %s s)',
    async (intervalSeconds) => {
      const a = renderHook(useParticipants, as(person('a'), { intervalSeconds }));
      await settle();
      hello('c-gone', person('gone'), intervalSeconds);
      await settle();
      expect(ids(a.result)).toContain('gone');
      for (let minute = 0; minute < 8; minute++) {
        vi.setSystemTime(Date.now() + 55_000);
        await settle(5000);
      }
      expect(ids(a.result)).toEqual(['a']);
    },
  );

  it('someone still drops out while others keep joining', async () => {
    const a = renderHook(useParticipants, as(person('a')));
    await settle();
    hello('c-gone', person('gone')); // and never again
    for (let i = 0; i < 7; i++) {
      renderHook(useParticipants, as(person(`j${i}`)));
      await settle(20_000); // more often than we beat, so every beat of ours is an answer
    }
    expect(ids(a.result)).not.toContain('gone');
    expect(ids(a.result)).toHaveLength(8);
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

  it('does not keep announcing in step after everyone answered the same newcomer', async () => {
    Array.from({ length: 40 }, (_, i) => renderHook(useParticipants, as(person(`p${i}`))));
    await settle(10_000);
    await settle(80_000);
    let busiest = 0;
    for (let i = 0; i < 30; i++) {
      const before = presenceSent();
      await settle(1000);
      busiest = Math.max(busiest, presenceSent() - before);
    }
    expect(busiest).toBeLessThan(12); // of 40; in step it would be a dozen or more, each second for 3s
  });

  it('an answer to a newcomer replaces our next beat', async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0.5); // beats exactly 30s apart, answers after 1.5s
    renderHook(useParticipants, as(person('a')));
    await settle(27_000);
    hello('c-new', person('new'));
    await settle(3000);
    expect(presenceSent()).toBe(2);
    await settle(28_000); // 1.5 + 28 < 30: nothing more is due yet
    expect(presenceSent()).toBe(2);
    await settle(2000);
    expect(presenceSent()).toBe(3);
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
    expect((presenceSent() - quiet) / 30).toBeCloseTo(2, 0); // one each per 30s, give or take
  });

  // What an interval costs, and how long someone who vanished stays listed.
  it.each([
    { intervalSeconds: 30, beats: 20, gone: 100 },
    { intervalSeconds: 60, beats: 10, gone: 190 },
  ])(
    'every $intervalSeconds s: $beats messages in 10 minutes, gone after $gone s',
    async ({ intervalSeconds, beats, gone }) => {
      const options = { intervalSeconds };
      const a = renderHook(useParticipants, as(person('a'), options));
      Array.from({ length: 9 }, (_, i) =>
        renderHook(useParticipants, as(person(`b${i}`), options)),
      );
      await settle(200_000);
      const before = presenceSent();
      await settle(600_000);
      const each = (presenceSent() - before) / 10;
      expect(each).toBeGreaterThan(beats * 0.9);
      expect(each).toBeLessThan(beats * 1.1);

      hello('c-gone', person('gone'), intervalSeconds); // and never again
      await settle((gone - 1) * 1000);
      expect(ids(a.result)).toContain('gone');
      await settle(7000);
      expect(ids(a.result)).not.toContain('gone');
      expect(ids(a.result)).toHaveLength(10);
    },
  );

  it('everyone is judged by the interval they announce, not by ours', async () => {
    const a = renderHook(useParticipants, as(person('a'), { intervalSeconds: 30 }));
    await settle();
    hello('c-slow', person('slow'), 60);
    hello('c-old', person('old')); // a client that does not say counts as 30
    await settle(110_000);
    expect(ids(a.result)).toEqual(['a', 'slow']);
    hello('c-old', person('old')); // back again
    await settle();
    expect(ids(a.result)).toEqual(['a', 'old', 'slow']);
    await settle(90_000);
    expect(ids(a.result)).toEqual(['a', 'old']);
  });

  const said = (): number[] =>
    server.sockets.flatMap((s) =>
      s.received.flatMap(({ body }) =>
        body.case === 'broadcast' && body.value.body?.kind.case === 'presence'
          ? [body.value.body.kind.value.intervalSeconds]
          : [],
      ),
    );

  it('uses the interval of the app, else that of the server, and says which', async () => {
    server.presenceIntervalSeconds = 60;
    const theirs = renderHook(useParticipants, as(person('a')));
    await settle();
    expect(said()).toEqual([60]);
    theirs.unmount();
    renderHook(useParticipants, as(person('a'), { intervalSeconds: 45 }));
    await settle();
    expect(said().at(-1)).toBe(45);
  });

  it('an older server gets the usual 30 s and no word of it, also after a rollback', async () => {
    const a = renderHook(useParticipants, as(person('a'), { intervalSeconds: 120 }));
    const b = renderHook(useParticipants, as(person('b')));
    await settle(5000);
    expect(said().at(-1)).toBeGreaterThan(0);
    server.presenceIntervalSeconds = 0;
    act(() => server.dropAll());
    await settle(5000);
    const before = said().length;
    await settle(600_000);
    const since = said().slice(before);
    expect(new Set(since)).toEqual(new Set([0]));
    expect(since.length / 40).toBeCloseTo(1, 0); // twenty each
    expect(ids(a.result)).toEqual(['a', 'b']);
    expect(ids(b.result)).toEqual(['a', 'b']);

    server.presenceIntervalSeconds = 30; // rolled forward again
    act(() => server.dropAll());
    await settle(5000);
    expect(said().slice(-4)).toContain(120);
  });

  it('falls back to the interval of the server when ours is refused, until we join again', async () => {
    server.longestPresenceInterval = 90;
    renderHook(useParticipants, as(person('a'), { intervalSeconds: 120 }));
    await settle(100);
    expect(said()).toEqual([120, 30]); // at once: until then nobody sees us
    await settle(300_000);
    expect(said().filter((s) => s === 120)).toHaveLength(1);

    server.longestPresenceInterval = 120;
    act(() => server.dropAll());
    await settle(5000);
    expect(said().at(-1)).toBe(120);
    for (const socket of server.open())
      socket.push({
        case: 'nack',
        value: { roomId: 'r', clientSeq: 0n, reason: NackReason.PERMISSION_DENIED },
      });
    await settle(300_000);
    expect(said().at(-1)).toBe(120); // that was about something else
  });

  it('after a refusal, tries the next interval that the app asks for', async () => {
    server.longestPresenceInterval = 90;
    let intervalSeconds = 120;
    const { rerender, unmount } = renderHook(useParticipants, {
      wrapper: ({ children }) =>
        inRoom({
          children: (
            <PresenceProvider me={person('a')} intervalSeconds={intervalSeconds}>
              {children}
            </PresenceProvider>
          ),
        }),
    });
    await settle(100);
    expect(said()).toEqual([120, 30]);
    intervalSeconds = 60;
    rerender();
    await settle(100);
    expect(said()).toEqual([120, 30, 60]);
    unmount();
  });

  it('whoever does not say is judged by the interval of the server', async () => {
    server.presenceIntervalSeconds = 60;
    const a = renderHook(useParticipants, as(person('a'), { intervalSeconds: 30 }));
    await settle();
    hello('c-old', person('old'));
    await settle(180_000);
    expect(ids(a.result)).toEqual(['a', 'old']);
    await settle(20_000);
    expect(ids(a.result)).toEqual(['a']);
  });

  it('a new interval takes effect at once', async () => {
    let intervalSeconds = 120;
    const { rerender } = renderHook(useParticipants, {
      wrapper: ({ children }) =>
        inRoom({
          children: (
            <PresenceProvider me={person('a')} intervalSeconds={intervalSeconds}>
              {children}
            </PresenceProvider>
          ),
        }),
    });
    await settle(1000);
    const before = presenceSent();
    intervalSeconds = 30;
    rerender();
    await settle(60_000);
    expect(presenceSent() - before).toBeGreaterThanOrEqual(2);
  });

  it.each([0, 19, 121, 30.5, NaN])('refuses an interval of %s', (intervalSeconds) => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    expect(() => renderHook(useParticipants, as(person('a'), { intervalSeconds }))).toThrow(
      RangeError,
    );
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
    await settle(30_000);
    expect(s.result.current.cursors.size).toBe(0); // and it stays gone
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
    await settle(120_000);
    expect(s.result.current.cursors.size).toBe(1); // held still, it stays
    const crashed = server.open()[0];
    if (crashed) crashed.isOpen = false;
    server.up = false;
    await settle(12_000);
    expect(s.result.current.cursors.size).toBe(1);
    await settle(16_000);
    expect(s.result.current.cursors.size).toBe(0);
  });

  it('two resting tabs do not make the pointer jump, nor re-render on every repeat', async () => {
    const one = renderHook(() => useBoth('t'), { wrapper: inRoom });
    const two = renderHook(() => useBoth('t'), { wrapper: inRoom });
    let renders = 0;
    const s = renderHook(() => (renders++, useCursors()), { wrapper: inRoom });
    await settle();
    act(() => one.result.current.send.move(0.25, 0, 0));
    await settle(3000);
    act(() => two.result.current.send.move(0.5, 0, 0));
    await settle();
    const before = renders;
    for (let i = 0; i < 60; i++) {
      await settle(1000);
      expect(s.result.current.get('t')?.x).toBe(0.5);
    }
    expect(renders - before).toBeLessThanOrEqual(2);
  });

  it('a pointer that stays put under a new id moves to that id', async () => {
    const s = renderHook(() => useCursors(), { wrapper: inRoom });
    const t = renderHook(({ id }) => useCursorSender(id), {
      wrapper: inRoom,
      initialProps: { id: 'old' },
    });
    await settle();
    act(() => t.result.current.move(0.5, 0.5, 0));
    t.rerender({ id: 'new' });
    act(() => t.result.current.move(0.5, 0.5, 0));
    await settle(200);
    expect([...s.result.current.keys()]).toEqual(['new']);
  });

  it('a pointer goes when its sender does or its tab is hidden, and a late call changes nothing', async () => {
    const s = renderHook(() => useCursors(), { wrapper: inRoom });
    const Tool = (): ReactNode => {
      const sender = useCursorSender('t');
      useEffect(() => void (tool = sender), [sender]);
      return null;
    };
    let tool: ReturnType<typeof useCursorSender> | undefined;
    const page = (on: boolean): ReactNode => inRoom({ children: on ? <Tool /> : null });
    const added = vi.spyOn(document, 'addEventListener');
    const removed = vi.spyOn(document, 'removeEventListener');
    const listening = (): number => {
      const of = (spy: typeof added | typeof removed): number =>
        spy.mock.calls.filter(([type]) => type === 'visibilitychange').length;
      return of(added) - of(removed);
    };
    const { rerender } = render(page(true));
    await settle();
    const withTool = listening();
    act(() => tool?.move(0.5, 0.5, 0));
    await settle();
    expect(s.result.current.size).toBe(1);

    const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
    act(() => void document.dispatchEvent(new Event('visibilitychange')));
    await settle(100);
    expect(s.result.current.size).toBe(0);

    act(() => tool?.move(0.5, 0.5, 0)); // a handler that fires late
    await settle(100);
    expect(s.result.current.size).toBe(0);

    visibility.mockReturnValue('visible');
    act(() => tool?.move(0.5, 0.5, 0));
    await settle(100);
    expect(s.result.current.size).toBe(1);
    rerender(page(false));
    await settle();
    expect(listening()).toBe(withTool - 1);
    expect(s.result.current.size).toBe(0);
    tool?.move(0.1, 0.1, 0);
    await settle(30_000);
    expect(s.result.current.size).toBe(0);
  });

  it('two tabs of one person: the one moved last counts, and hiding it leaves the other', async () => {
    const one = renderHook(() => useBoth('t'), { wrapper: inRoom });
    const two = renderHook(() => useBoth('t'), { wrapper: inRoom });
    const s = renderHook(() => useBoth('s'), { wrapper: inRoom });
    await settle();
    const move = async (tab: typeof one, x: number): Promise<void> => {
      act(() => tab.result.current.send.move(x, 0, 0));
      await settle(100);
    };
    await move(one, 0.25);
    await move(two, 0.5);
    expect(s.result.current.cursors.get('t')?.x).toBe(0.5);
    await move(one, 0.75);
    expect(s.result.current.cursors.get('t')?.x).toBe(0.75);
    act(() => one.result.current.send.hide());
    await settle(100);
    expect(s.result.current.cursors.get('t')?.x).toBe(0.5);
    expect(s.result.current.cursors.size).toBe(1);
  });
});
