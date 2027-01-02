// @vitest-environment jsdom
import {
  CLOSE_TOKEN_ENDED,
  type Dialer,
  SignInRefusedError,
  type Transport,
} from '@aether-rt/client';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import { createSessionClient, loadSession, saveSession, type Session } from './session.js';

const session: Session = {
  room: 'demo',
  participantId: 'tara',
  displayName: 'Tara',
  role: 'tutor',
};

class FakeWebSocket {
  static opens = true;
  static urls: URL[] = [];
  onopen?: () => void;
  onclose?: () => void;
  constructor(url: string) {
    FakeWebSocket.urls.push(new URL(url));
    queueMicrotask(() => (FakeWebSocket.opens ? this.onopen?.() : this.onclose?.()));
  }
  close(): void {}
}

const minted = vi.fn<typeof fetch>();
beforeEach(() => {
  vi.useFakeTimers();
  FakeWebSocket.opens = true;
  FakeWebSocket.urls = [];
  let n = 0;
  minted.mockReset().mockImplementation(() => {
    return Promise.resolve(Response.json({ token: `t${++n}` }));
  });
  vi.stubGlobal('fetch', minted);
  vi.stubGlobal('WebSocket', FakeWebSocket);
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  sessionStorage.clear();
});

const createDialer = (s: Session): Dialer => createSessionClient(s).dialer(s.room);
const open = (dial: () => Transport): Promise<void> =>
  dial().open({ onMessage: () => undefined, onClose: () => undefined });
const tokens = (): (string | null)[] =>
  FakeWebSocket.urls.map((u) => u.searchParams.get('access_token'));

it('signs in as the session and reuses the token while it is fresh', async () => {
  const dial = createDialer(session);
  await open(dial);
  vi.setSystemTime(Date.now() + 29 * 60_000);
  await open(dial);
  expect(tokens()).toEqual(['t1', 't1']);
  expect(JSON.parse(minted.mock.calls[0]?.[1]?.body as string)).toEqual({
    sub: 'tara',
    name: 'Tara',
    role: 'tutor',
    rooms: ['demo'],
    ttl_seconds: 3600,
  });
});

it('renews the token at half its life', async () => {
  const dial = createDialer(session);
  await open(dial);
  vi.setSystemTime(Date.now() + 31 * 60_000);
  await open(dial);
  expect(tokens()).toEqual(['t1', 't2']);
});

it('gets a new token after a dial that failed, since the token may be why', async () => {
  const dial = createDialer(session);
  FakeWebSocket.opens = false;
  await expect(open(dial)).rejects.toThrow();
  FakeWebSocket.opens = true;
  await open(dial);
  expect(tokens()).toEqual(['t1', 't2']);
});

it('gets a new token once the server says that this one ended, whatever our clock says', async () => {
  const dial = createDialer(session);
  await open(dial);
  const after = (code: number) => (): Transport => dial({ lastClose: { code, reason: '' } });
  await open(after(1006));
  await open(after(CLOSE_TOKEN_ENDED));
  await open(after(1006));
  expect(tokens()).toEqual(['t1', 't1', 't2', 't2']);
});

it.each([400, 401, 403])('sign-in answered with %i is refused for good', async (status) => {
  minted.mockResolvedValue(new Response('no', { status }));
  await expect(open(createDialer(session))).rejects.toBeInstanceOf(SignInRefusedError);
  expect(FakeWebSocket.urls).toHaveLength(0);
});

it.each([429, 500, 503])('sign-in answered with %i may work later', async (status) => {
  minted.mockResolvedValue(new Response('no', { status }));
  const failed = await open(createDialer(session)).catch((e: unknown) => e);
  expect(failed).not.toBeInstanceOf(SignInRefusedError);
  expect(String(failed)).toContain(String(status));
  expect(FakeWebSocket.urls).toHaveLength(0);
});

it('keeps the session, and ignores a damaged one', () => {
  saveSession(session);
  expect(loadSession()).toEqual(session);
  const [key] = Object.keys(sessionStorage);
  for (const bad of ['{', '{}', '"x"', 'null', JSON.stringify({ ...session, role: 'king' })]) {
    sessionStorage.setItem(key ?? '', bad);
    expect(loadSession(), bad).toBeUndefined();
  }
});
