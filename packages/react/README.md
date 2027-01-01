# @aether-rt/react

React hooks over the Aether SDK. A room recovers by itself after any failure, so an app built on
these never needs to ask for a page reload. New here? [Start with this page](https://github.com/SamarthParnami/aether/blob/main/docs/sdk.md).

```tsx
import { createClient } from '@aether-rt/client';
import { AetherProvider, RoomProvider, useConnection, useRoomState } from '@aether-rt/react';

// Once per app, outside the components.
const client = createClient({
  url: 'wss://rt.example.com/v1/ws',
  // Yours: it asks your backend, which decides who may enter `roomId`. It is called again and again, also
  // in mid-class, so it must throw if there is no token just now: the room then tries again. `null` means
  // that this user may not come in, and closes the room.
  getToken: ({ roomId }) => fetchToken(roomId),
});

export const App = () => (
  <AetherProvider client={client}>
    <RoomProvider roomId="maths-7b">
      <Lesson />
    </RoomProvider>
  </AetherProvider>
);

function Lesson() {
  const [open, setOpen, { pending, error }] = useRoomState<boolean>('poll-open');
  const { status, pendingCommits } = useConnection();
  return (
    <p>
      <button onClick={() => void setOpen(!open)}>{open ? 'Close' : 'Open'} the poll</button>
      {pending && 'saving…'} {error?.message}
      {status !== 'live' && `${status}, ${pendingCommits} waiting`}
    </p>
  );
}
```

| Hook | What it gives |
|---|---|
| `useRoomState(key, codec?)` | `useState`, shared by the room and durable. `[value, set, { pending, error }]` |
| `useSlide()`, `useMuted(id)`, `useHand(id)` | The same shape for the classroom events. The first two add `pin` while an admin overrides the value |
| `useRaisedHands()`, `useClassroom()` | Read-only views |
| `useAdminOverride()` | Pin a slide or a mute, and release it |
| `useCommit()` | Any durable event |
| `useConnection()` | `status`, `pendingCommits`, and `error` if the room was refused for good |
| `useParticipants()` | Who is here, one entry per person. Needs `<PresenceProvider me={…}>` inside the room |
| `useCursorSender(id)`, `useCursors()` | Live pointers |
| `useBroadcast(ms?)`, `useEphemeral(fn)` | Any lossy signal |
| `useRoom()`, `useRoomSelector(fn)` | The escape hatches |

## Good to know

- **A value changes once the room confirms it**, so every screen shows the same thing. Use `pending`
  to show that a write is on its way. Updater functions see the same hook's own
  unconfirmed write, but not one made by another component.
- **Text that somebody types** belongs in a `useState` of its own. Set the room's value when they are done, such
  as on blur or submit. At each key, letters would get lost while the room confirms, and each would be
  stored for good.
- **Setters return a promise you may ignore.** A failure shows up in `error` and is never an
  unhandled rejection. Writes made offline wait and are sent after the reconnect.
- **While the room is not `live`, only the newest unsent write for the same thing is kept**: the slide,
  one person's mute, one person's hand, or one key. That is offline, before the first join, and while
  the room is `frozen`. So a teacher who clicks through five slides without a connection does not walk
  the class through all five. The promise of a write that was replaced ends together with the newest
  one's. Admin overrides are all sent, because each has its reason. When 500 writes wait, the next one
  is refused with a `QueueFullError`: ask the user to wait.
- **A key holds a value, not a list of messages.** Give each answer a key of its own, or an
  unsent one gives way to the next. Keys are never removed, and everyone who joins gets them all, so a
  room is no place for a long chat.
- **The server decides who may do what.** A refused write rejects with a `NackError`. `role` in
  `useParticipants()` is only what that person's client claims.
- **Signing in.** `getToken` may answer a string, or `{ token, expiresInSeconds }`. A room uses its
  token again for each reconnect, for the first half of the time you named. After 70% to 85% of its
  life it calls `getToken` for the next one and hands that over on the open connection, so nobody is
  dropped. If that fails, the old one serves until it ends, and there is time to try again. Only then
  does the server close with code 4401, and the room reconnects with a new token. A dial that
  failed costs the token too, because a refused token looks the same as no network. So while the
  server can't be reached, `getToken` is called for every try, about 16 times a minute.
  - The new token has to be for the same user, and for this room. If the server refuses one,
    `options.onError` hears why, as `token_refused`. Its role counts from then on.
  - `null` means that this user may not come in, or not any more. The room closes, also in mid-class, `useConnection().error` is a `SignInRefusedError`, and
    nothing is tried again. Once the user has signed in again, change the `RoomProvider`'s `key`.
  - Throwing a `SignInRefusedError` does the same. Anything else it throws counts as "not now": the
    room keeps trying. Give the request a timeout below 10 seconds; after that the room asks again.
  - Something that is neither a token nor `null` is reported to `options.onError` once, as `no_token`.
  - The token travels in a header where the platform can send one, and in the address in a browser.
- **Somebody can be removed from a room**, by your backend or an admin. Their room closes at once,
  `useConnection().error` is a `RemovedError`, and nothing is tried again: the server would refuse them,
  whatever token they bring. Say so on the screen. If they are let back in, change the `RoomProvider`'s `key`.
- **Each room asks for a token of its own**, even if it is the same room again. So nobody joins with
  the token of whoever was signed in before.
- **A new client does not reconnect; a new `roomId` does.** To join as another user, change the
  `RoomProvider`'s `key`.
- **To connect in some other way**, give `RoomProvider` a `dial` of your own instead of a client. If it
  caches tokens, drop yours when `dial` is called with `lastClose.code === CLOSE_TOKEN_ENDED`, and
  after a dial that failed. `useRoom().lastClose()` has the code of the last connection that ended.
- **Closing a room loses the writes it has not sent yet.** That is a page reload, unmounting the
  provider (or hiding it in an `<Activity>`), and changing its `roomId`. Wait for `pendingCommits` to reach 0 before you navigate away,
  and warn on `beforeunload` until it does. Everything already confirmed comes back from the server.

## What it costs

| | Messages |
|---|---|
| A quiet connection | One Ping per 30s, none while events flow |
| Presence | One announcement per person per interval, delivered to everyone (next section) |
| Someone joins or reloads | Everyone answers once within 3s, in place of their next announcement |
| A pointer | At most 10 a second while it moves and one per 8s while it rests on the slide, delivered to everyone |
| `useBroadcast(ms)` | At most one per `ms` while it is called, each delivered to everyone. Always set `ms` for anything driven by the pointer |

Render `useCursors()` in a component of its own: it re-renders on every pointer move.

### Presence: how often

`<PresenceProvider me={…} intervalSeconds={60}>`, 20 to 120. Left out, it is what the server says in
`Joined`, or 30.

| Interval | Class of 30 | 1,000 such classes at once, 6 hours a day, a month | Someone vanishes without a goodbye |
|---|---|---|---|
| **30 s** (default) | 1 message a second, 30 deliveries | about $366 | listed for up to 105 s (measured: 85 to 99) |
| 60 s | half of that | about $183 | listed for up to 195 s (measured: 159 to 180) |

- The money is the ephemeral line of [the cost model](https://github.com/SamarthParnami/aether/blob/main/docs/09-cost.md): about $366 a month for
  one ephemeral message per class-second. It is a model, not a bill.
- Someone who leaves properly, or closes the tab in Chromium or Safari, is gone at once with either.
  Only a crash, a dead network or a closed tab in Firefox takes the time above: three missed
  announcements, 10 s, and up to 5 s until the next look.
- Each announcement carries its interval, so clients with different ones can share a room.
- With an older gateway, which names no interval in `Joined`, everyone announces every 30 s. If the
  gateway refuses the interval you chose, its own is used.
- Less than 20 s is refused: a browser runs a hidden tab's timers once a minute, so its user would
  seem to leave and come back.

## Where it runs

In browsers, in Node 22 and in React Native 0.88 or later, from the same code. What differs between them is in one
place, `platform.ts` in the client: an id, a clock, opening a WebSocket (and whether it takes headers), and hearing that the app went
to the background, came back or is closing. Each has a default that uses what is there; replace any of
them with `createClient({ platform: { … } })`, or for one room with `options={{ platform: { … } }}`.

- **On a phone, use [@aether-rt/react-native](https://github.com/SamarthParnami/aether/blob/main/packages/react-native/README.md).** It has these same hooks, and
  a client that closes the connection in the background and checks it on return. Without a page and
  without that package, nothing says that the app came back, and a dead connection is noticed only by
  the next keepalive.
- **React Native 0.88 is the lowest version supported.** It is the first with a global `TextDecoder`,
  and the SDK cannot start without one.
- **Only Node and React Native can send headers** with a WebSocket. In a browser the token has to be in
  the URL. `createClient` goes by `platform.sendsHeaders`.

## Debugging

- `useRoom()` returns the SDK `Room`: `status()`, `currentSeq()` and `pendingCommits()` say where it
  stands. Two clients with the same `currentSeq()` have the same state.
- Stuck on `connecting`: the dial or the token is failing. A browser hides why a WebSocket handshake
  was refused, so look at the server's log. Often Aether does not know the address of your page yet:
  `AETHER_ALLOWED_ORIGINS` in [their guide](https://github.com/SamarthParnami/aether/blob/main/docs/sign-in.md#let-your-web-app-in).
- `frozen`: connected, but the room is moving to another server. A quiet room can stay `frozen` until
  the next event, which may be the user's own write, so never disable writing because of it.

## Tests

`yarn vitest run packages/react`. They use `src/testing/fakeServer.ts`, a small in-memory room server;
every test also checks that unmounting leaves no socket, timer or unhandled rejection behind.
