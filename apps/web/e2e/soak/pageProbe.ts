import type { ClassroomState } from '@aether/protocol';

/** What a page noted since it was last asked. Times are Date.now(): one machine, one clock. */
export interface Notes {
  clientId: string | undefined;
  loads: number;
  /** The log position on the screen, each time it changed. */
  shown: [seq: number, at: number][];
  /** A digest of the SDK's state at every position. */
  states: [seq: number, digest: number][];
  /** Writes, numbered from 1 as the SDK does. */
  issued: [n: number, kind: string, at: number][];
  settled: [n: number, at: number, error?: string][];
}

export interface ProbedWindow {
  probe: { take: () => Notes };
}

/** One number for a whole room state. Runs in the page too, so it may use nothing from outside. */
export function digest(entries: ReadonlyMap<string, Uint8Array>, c: ClassroomState): number {
  const sorted = <T>(m: ReadonlyMap<string, T> | undefined): [string, T][] =>
    [...(m ?? [])].sort(([a], [b]) => (a < b ? -1 : 1));
  const text = JSON.stringify([
    sorted(entries).map(([k, v]) => [k, String.fromCharCode(...v)]),
    c.slide && [c.slide.deckId, c.slide.slideIndex],
    sorted(c.mutes),
    c.raisedHands,
    c.overrides?.slide && [c.overrides.slide.deckId, c.overrides.slide.slideIndex],
    sorted(c.overrides?.mutes).map(([id, pin]) => [id, pin.muted]),
  ]);
  let h = 0x811c9dc5;
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 0x01000193);
  return h >>> 0;
}

interface PageRoom {
  commit: (body: { kind: { case?: string } }) => Promise<void>;
  subscribe: (fn: () => void) => void;
  currentSeq: () => bigint;
  clientId: () => string | undefined;
  getState: () => ReadonlyMap<string, Uint8Array>;
  getClassroom: () => ClassroomState;
}

function install(digestOf: typeof digest): void {
  if (location.protocol !== 'http:') return;
  let room: PageRoom | undefined;
  let handle: { room: PageRoom } | undefined;
  let writes = 0;
  const empty = () => ({
    shown: [] as Notes['shown'],
    states: [] as Notes['states'],
    issued: [] as Notes['issued'],
    settled: [] as Notes['settled'],
  });
  let notes = empty();

  const watch = (next: PageRoom): void => {
    if (next === room) return;
    room = next;
    const commit = next.commit.bind(next);
    next.commit = (body) => {
      const n = ++writes;
      notes.issued.push([n, body.kind.case ?? '', Date.now()]);
      const done = commit(body);
      done.then(
        () => notes.settled.push([n, Date.now()]),
        (e: unknown) => notes.settled.push([n, Date.now(), String(e)]),
      );
      return done;
    };
    next.subscribe(() =>
      notes.states.push([
        Number(next.currentSeq()),
        digestOf(next.getState(), next.getClassroom()),
      ]),
    );
  };
  // The app sets window.aether once it is in the class, before anyone can press a button.
  Object.defineProperty(window, 'aether', {
    get: () => handle,
    set: (h: { room: PageRoom }) => {
      handle = h;
      watch(h.room);
    },
  });

  let last = '';
  new MutationObserver(() => {
    const seq = document.querySelector('[data-seq]')?.getAttribute('data-seq') ?? '0';
    if (seq === last || seq === '0') return;
    last = seq;
    notes.shown.push([Number(seq), Date.now()]);
  }).observe(document, {
    subtree: true,
    childList: true,
    attributes: true,
    attributeFilter: ['data-seq'],
  });

  (window as unknown as ProbedWindow).probe = {
    take: () => {
      const taken = notes;
      notes = empty();
      const loads = Number(sessionStorage.getItem('e2e-loads'));
      return { ...taken, clientId: room?.clientId(), loads };
    },
  };
}

export const PROBE = `(${install.toString()})(${digest.toString()})`;
