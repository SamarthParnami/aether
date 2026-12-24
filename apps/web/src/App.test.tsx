// @vitest-environment jsdom
import { NackReason } from '@aether/protocol';
import { act, cleanup, fireEvent, render, within } from '@testing-library/react';
import { StrictMode } from 'react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

import { FakeServer } from '../../../packages/react/src/testing/fakeServer.js';
import { App } from './App.js';
import { saveSession } from './session.js';

let server: FakeServer;
vi.mock(import('./session.js'), async (original) => ({
  ...(await original()),
  createDialer: () => server.dial,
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
  saveSession(undefined);
});

const settle = (ms = 3000): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });

/** Sign in through the form, as a person would. Several people can be on one test page. */
async function join(name: string, role: 'Student' | 'Teacher' | 'Admin') {
  saveSession(undefined);
  const { container } = render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
  const page = within(container);
  fireEvent.change(page.getByLabelText('Your name'), { target: { value: name } });
  fireEvent.click(page.getByLabelText(role));
  fireEvent.click(page.getByRole('button', { name: 'Join' }));
  await settle();
  const click = async (button: string): Promise<void> => {
    fireEvent.click(page.getByRole('button', { name: button }));
    await settle(100);
  };
  const slide = (): string | null => page.getByTestId('slide').getAttribute('data-index');
  return { page, container, click, slide };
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
  await tara.click('Lower');
  expect(sam.page.getByRole('button', { name: 'Raise hand' })).toBeTruthy();

  fireEvent.click(
    within(tara.container.querySelector<HTMLElement>('[data-id=sam]')!).getByText('Mute'),
  );
  await settle(100);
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
