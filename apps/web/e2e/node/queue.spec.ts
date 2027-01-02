import { type EventBody, EventBodySchema, type SlidePosition } from '@aether-rt/protocol';
import { create } from '@bufbuild/protobuf';

import { readLog } from '../roomLog.js';
import { expect, test } from './fixtures.js';

// A room that is not live keeps only the newest unsent write for the same thing.

const slide = (slideIndex: number): EventBody =>
  create(EventBodySchema, { kind: { case: 'slideSet', value: { deckId: 'deck', slideIndex } } });
const hand = (raised: boolean): EventBody =>
  create(EventBodySchema, {
    kind: { case: 'handRaise', value: { participantId: 'nora', raised } },
  });

test('paging through five slides offline does not walk the class through them', async ({
  lesson,
}) => {
  const nora = await lesson.join('nora');
  const ola = await lesson.join('ola');
  const seen: (SlidePosition | undefined)[] = [];
  ola.room.subscribe(() => {
    const now = ola.room.getClassroom().slide;
    if (now !== seen.at(-1)) seen.push(now);
  });
  await nora.room.commit(slide(1));

  for (const [mode, first, sentBefore] of [
    ['refuse', 2, []], // she knows at once that she is offline
    ['blackhole', 7, [7]], // nobody tells her, so the first one is sent, and lost on the way
  ] as const) {
    nora.net.set(mode);
    if (mode === 'refuse') await expect.poll(() => nora.room.status()).toBe('reconnecting');
    const last = first + 4;
    const written = [];
    for (let n = first; n <= last; n++) {
      written.push(nora.room.commit(slide(n)));
      if (n === first + 1) written.push(nora.room.commit(hand(mode === 'refuse')));
    }
    const before = seen.length;
    nora.net.cut();
    nora.net.set('pass');
    await Promise.all(written); // each caller hears, those of the slides that nobody saw too
    await expect.poll(() => ola.room.getClassroom().slide?.slideIndex).toBe(last);
    expect(seen.slice(before).map((s) => s?.slideIndex)).toEqual([...sentBefore, last]);
    expect(ola.room.getClassroom().raisedHands).toEqual(mode === 'refuse' ? ['nora'] : []);
  }

  const log = await readLog(lesson.server.port, lesson.room);
  const slides = log.flatMap(({ body }) =>
    body?.kind.case === 'slideSet' ? [body.kind.value.slideIndex] : [],
  );
  expect(slides).toEqual([1, 6, 7, 11]);
  expect(log).toHaveLength(6); // with the two of the hand
});
