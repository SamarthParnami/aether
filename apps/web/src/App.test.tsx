// @vitest-environment jsdom
import { defaultPlatform, watchConnectivity } from '@aether-rt/client';
import { NackReason } from '@aether-rt/protocol';
import { act, cleanup, fireEvent, render, within } from '@testing-library/react';
import { StrictMode } from 'react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import { FakeServer } from '../../../packages/react/src/testing/fakeServer.js';
import { App } from './App.js';
import { loadSession, saveSession } from './session.js';
import { toId } from './SignIn.js';

let server: FakeServer;
vi.mock(import('./session.js'), async (original) => ({
  ...(await original()),
  createSessionClient: () => ({
    platform: defaultPlatform,
    attach: watchConnectivity,
    dialer: () => server.dial,
  }),
}));

beforeEach(() => {
  vi.useFakeTimers();
  server = new FakeServer();
});
afterEach(async () => {
  cleanup();
  await vi.advanceTimersByTimeAsync(20); // jsdom's own frame timer
  expect(server.open()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
  vi.useRealTimers();
  vi.restoreAllMocks();
  saveSession(undefined);
});

const settle = (ms = 3000): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });

/** Sign in through the form, as a person would. Several people can be on one test page. */
async function join(name: string, role: 'Student' | 'Teacher' | 'Admin') {
  saveSession(undefined);
  const { page, ...rest } = open();
  fireEvent.change(page.getByLabelText('Your name'), { target: { value: name } });
  fireEvent.click(page.getByLabelText(role));
  fireEvent.click(page.getByRole('button', { name: 'Join' }));
  await settle();
  return { page, ...rest };
}

/** Load the page, as a new tab or a reload would. */
function open() {
  const { container, unmount } = render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
  const page = within(container);
  const click = async (button: string): Promise<void> => {
    fireEvent.click(page.getByRole('button', { name: button }));
    await settle(100);
  };
  const slide = (): string | null => page.getByTestId('slide').getAttribute('data-index');
  return { page, container, unmount, click, slide };
}

it('a class: slides, hands, mute and an admin hold reach everyone', async () => {
  const tara = await join('Tara', 'Teacher');
  const sam = await join('Sam', 'Student');
  const ada = await join('Ada', 'Admin');
  expect(tara.page.getByText('In class (3)')).toBeTruthy();

  await tara.click('Next');
  expect([tara, sam, ada].map((c) => c.slide())).toEqual(['1', '1', '1']);

  await sam.click('Raise hand');
  expect(tara.page.getByTestId('hands').textContent).toContain('Sam');
  await tara.click('Lower Sam’s hand');
  expect(sam.page.getByRole('button', { name: 'Raise hand' })).toBeTruthy();

  await tara.click('Mute Sam');
  expect(sam.page.getByTestId('my-mic').textContent).toBe('You’re muted');

  fireEvent.change(ada.page.getByRole('combobox'), { target: { value: '4' } });
  await settle(100);
  await tara.click('Next'); // kept, but not shown while the admin holds the slide
  expect([tara, sam, ada].map((c) => c.slide())).toEqual(['4', '4', '4']);
  fireEvent.change(ada.page.getByRole('combobox'), { target: { value: '' } });
  await settle(100);
  expect([tara, sam, ada].map((c) => c.slide())).toEqual(['2', '2', '2']);
});

it('a student gets no controls that are not theirs', async () => {
  await join('Tara', 'Teacher');
  const kim = await join('Kim', 'Student');
  const sam = await join('Sam', 'Student');
  await kim.click('Raise hand');
  expect(sam.page.getByTestId('hands').textContent).toContain('Kim');
  expect(sam.page.getByTestId('people').textContent).toContain('Tara Teacher');
  const buttons = sam.page.getAllByRole('button').map((b) => b.textContent);
  expect(buttons).toEqual(['Leave', 'Raise hand']);
});

it('a hand raised offline says so, and arrives later', async () => {
  const tara = await join('Tara', 'Teacher');
  const sam = await join('Sam', 'Student');
  server.up = false;
  act(() => server.dropAll());
  await sam.click('Raise hand');
  expect(sam.page.getByTestId('saving').textContent).toContain('when you’re back');
  const leaving = new Event('beforeunload', { cancelable: true });
  window.dispatchEvent(leaving);
  expect(leaving.defaultPrevented).toBe(true);

  server.up = true;
  await settle(30_000);
  expect(sam.page.queryByTestId('saving')).toBeNull();
  expect(tara.page.getByTestId('hands').textContent).toContain('Sam');
});

it('a refused action says so', async () => {
  const sam = await join('Sam', 'Student');
  server.refuse = () => NackReason.PERMISSION_DENIED;
  await sam.click('Raise hand');
  expect(sam.page.getByRole('alert').textContent).toContain('not allowed');
});

it('a class we may not join says so, and offers another', async () => {
  server.refuseJoin = 'PERMISSION_DENIED';
  const sam = await join('Sam', 'Student');
  expect(sam.page.getByRole('heading').textContent).toContain('can’t join');
  await sam.click('Choose another class');
  expect(sam.page.getByRole('button', { name: 'Join' })).toBeTruthy();
});

it('a refused sign-in in mid-class says so, and offers another class', async () => {
  const sam = await join('Sam', 'Student');
  server.refuseSignIn = true;
  server.dropAll();
  await settle();
  expect(sam.page.getByRole('heading').textContent).toContain('can’t join');
  expect(sam.page.getByText('Your sign-in was refused.')).toBeTruthy();
  await sam.click('Choose another class');
  expect(sam.page.getByRole('button', { name: 'Join' })).toBeTruthy();
});

it('a refusal says so if it cost someone a change', async () => {
  const sam = await join('Sam', 'Student');
  server.up = false;
  server.dropAll();
  await sam.click('Raise hand');
  expect(sam.page.getByText('Will be sent when you’re back')).toBeTruthy();
  server.up = true;
  server.refuseSignIn = true;
  await settle(20_000);
  expect(sam.page.getByRole('heading').textContent).toContain('can’t join');
  expect(sam.page.getByText(/Your last change may not have been saved/)).toBeTruthy();
  expect(server.log('demo')).toHaveLength(0);
});

it.each([
  ['Physics 101', 'physics-101'],
  ['\u3000Physics\u00a0101 ', 'physics-101'],
  ['भौतिकी ७', 'भौतिकी-७'],
  ['𠮷'.repeat(99), '𠮷'.repeat(32)],
])('a class typed as "%s" gets an id that the server takes', async (typed, id) => {
  const { page } = open();
  fireEvent.change(page.getByLabelText('Your name'), { target: { value: 'Sam' } });
  const button = page.getByRole('button', { name: 'Join' });
  fireEvent.change(page.getByLabelText('Class'), { target: { value: ' !' } });
  expect((button as HTMLButtonElement).disabled).toBe(true);
  fireEvent.change(page.getByLabelText('Class'), { target: { value: typed } });
  fireEvent.click(button);
  await settle();
  expect(loadSession()?.room).toBe(id);
  expect(new TextEncoder().encode(id).length).toBeLessThanOrEqual(128);
  expect(page.getByText('In class (1)')).toBeTruthy();
});

it('a very long name is cut short, and everyone still sees the person', async () => {
  const tara = await join('Tara', 'Teacher');
  await join('𠮷'.repeat(20_000), 'Student');
  expect(tara.page.getByText('In class (2)')).toBeTruthy();
  expect(tara.page.getAllByText('𠮷'.repeat(64)).length).toBeGreaterThan(0);
});

it('a teacher who is still joining cannot move the class to a guessed slide', async () => {
  const sam = await join('Sam', 'Student');
  const tara = await join('Tara', 'Teacher');
  for (let i = 0; i < 3; i++) await tara.click('Next');
  await tara.click('Leave');

  server.up = false;
  const back = await join('Tara', 'Teacher');
  expect(back.page.getByTestId('status').textContent).toBe('Joining…');
  expect(back.page.queryByRole('button', { name: 'Next' })).toBeNull();
  expect(back.page.queryByTestId('my-mic')).toBeNull();
  server.up = true;
  await settle(30_000);
  await back.click('Next');
  expect(sam.slide()).toBe('4');
});

it('leaving asks first while a write is not saved', async () => {
  const sam = await join('Sam', 'Student');
  server.up = false;
  act(() => server.dropAll());
  await sam.click('Raise hand');
  const ask = vi.spyOn(window, 'confirm').mockReturnValue(false);
  await sam.click('Leave');
  expect(ask).toHaveBeenCalledOnce();
  server.up = true;
  await settle(30_000);
  expect(sam.page.getByRole('button', { name: 'Lower hand' })).toBeTruthy();
  await sam.click('Leave');
  expect(ask).toHaveBeenCalledOnce(); // nothing to lose now
  expect(sam.page.getByRole('button', { name: 'Join' })).toBeTruthy();
});

it('a reload lands back in the class, and after leaving it does not', async () => {
  const sam = await join('Sam', 'Student');
  sam.unmount();
  const again = open();
  await settle();
  expect(again.page.getByTestId('status').textContent).toBe('Live');
  await again.click('Leave');
  again.unmount();
  expect(open().page.getByRole('button', { name: 'Join' })).toBeTruthy();
});

it('an admin keeps someone muted, and the teacher cannot undo it', async () => {
  const tara = await join('Tara', 'Teacher');
  const sam = await join('Sam', 'Student');
  const ada = await join('Ada', 'Admin');
  await ada.click('Keep muted: Sam');
  expect(sam.page.getByTestId('my-mic').textContent).toBe('You’re muted');
  expect(tara.page.getByRole<HTMLButtonElement>('button', { name: 'Unmute Sam' }).disabled).toBe(
    true,
  );
  await ada.click('Release Sam');
  expect(sam.page.getByTestId('my-mic').textContent).toBe('Your mic is on');
});

it('the teacher’s pointer shows on the slide it points at; a student has none', async () => {
  const tara = await join('Tara', 'Teacher');
  const sam = await join('Sam', 'Student');
  const at = { clientX: 5, clientY: 5 };
  const size = { left: 0, top: 0, width: 10, height: 10 } as DOMRect;
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue(size);
  fireEvent.pointerMove(sam.page.getByTestId('slide'), at);
  await settle(200);
  expect(tara.page.queryByTestId('pointer')).toBeNull();
  fireEvent.pointerMove(tara.page.getByTestId('slide'), at);
  await settle(200);
  expect(sam.page.getByTestId('pointer').textContent).toBe('Tara');
  await tara.click('Next');
  expect(sam.page.queryByTestId('pointer')).toBeNull();
});

it('a refused “Lower” says so', async () => {
  const tara = await join('Tara', 'Teacher');
  const sam = await join('Sam', 'Student');
  await sam.click('Raise hand');
  server.refuse = () => NackReason.PERMISSION_DENIED;
  await tara.click('Lower Sam’s hand');
  expect(tara.page.getByRole('alert').textContent).toContain('not allowed');
});

it('names that differ only in a vowel sign are different people', () => {
  expect(toId('राम')).not.toBe(toId('रीमा'));
  expect(toId('Zoe\u0308')).toBe(toId('Zo\u00eb')); // typed in two ways, one name
  expect(toId('  Ada  Lovelace! ')).toBe('ada-lovelace');
  expect(new TextEncoder().encode(toId('𠮷'.repeat(99))).length).toBe(256); // the server's limit
});

it.each([
  ['Next', 'Teacher'],
  ['Previous', 'Teacher'],
  ['Raise hand', 'Student'],
] as const)('%s takes one press at a time, and keeps the keyboard focus', async (name, role) => {
  const tara = await join('Tara', 'Teacher');
  for (let i = 0; i < 2; i++) await tara.click('Next');
  const me = role === 'Teacher' ? tara : await join('Sam', role);
  const button = me.page.getByRole<HTMLButtonElement>('button', { name });
  const before = server.log('demo').length;

  server.commits = false; // on the way, not confirmed
  await me.click(name);
  expect(button.getAttribute('aria-disabled')).toBe('true');
  expect(button.disabled).toBe(false);
  await me.click(name);
  server.commits = true;
  await settle(30_000);
  expect(server.log('demo')).toHaveLength(before + 1);
  expect(button.getAttribute('aria-disabled')).toBe('false');
});
