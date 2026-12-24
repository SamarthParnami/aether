/** The demo's only deck. A real app would load slides by `deckId`. */
export const DECK_ID = 'fractions';

export const SLIDES: { title: string; body: string }[] = [
  { title: 'Fractions', body: 'Today: what a fraction is, and how to compare two of them.' },
  { title: 'Parts of a whole', body: 'Cut a pizza into 4 equal slices. One slice is 1/4 of it.' },
  { title: 'Top and bottom', body: 'The bottom counts the equal parts. The top counts yours.' },
  { title: 'Which is bigger?', body: '1/3 or 1/4? Fewer slices means bigger slices.' },
  { title: 'Same size, new name', body: '1/2 = 2/4 = 4/8. Cut every slice in two.' },
  { title: 'Compare', body: '2/3 and 3/5: rename both in fifteenths, 10/15 and 9/15.' },
  { title: 'Your turn', body: 'Raise your hand with a fraction between 1/2 and 3/4.' },
  { title: 'Well done', body: 'Next time: adding fractions.' },
];
