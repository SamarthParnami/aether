# @aether-rt/server

Aether for your backend, on Node 22 or newer. It gets the tokens that sign your users in, and it can act in a
room, without joining it or while it stays there. Your backend has a secret, trades it for short-lived tokens, and the app never sees it.

```ts
import { Aether } from '@aether-rt/server';

// Once, when your server starts.
const aether = new Aether({ url: process.env.AETHER_URL, secret: process.env.AETHER_SECRET });

app.post('/aether-token', async (req, res) => {
  try {
    const user = await currentUser(req); // your own checks: who is signed in, and
    if (!user || !(await isMember(user, req.body.roomId))) {
      res.sendStatus(403); // may they be in this class?
      return;
    }
    res.json(
      await aether.tokens.create({
        participantId: user.id,
        name: user.name,
        role: 'student',
        rooms: [req.body.roomId],
      }),
    );
  } catch (err) {
    console.error(err);
    res.sendStatus(503); // the app tries again by itself
  }
});
```

The app passes the answer on as it is:

```ts
import { createClient } from '@aether-rt/client'; // or @aether-rt/react-native

const client = createClient({
  url: 'wss://rt.example.com/v1/ws',
  getToken: ({ roomId }) => api.post('/aether-token', { roomId }),
});
```

- **`url`** is the address where Aether answers backends. It is not the one that apps connect to, and
  should not be on the internet.
- **`secret`** comes from whoever runs Aether ([how to make one](https://github.com/SamarthParnami/aether/blob/main/docs/sign-in.md)). A secret that is
  missing or mistyped stops your server at the start, not at the first user.
- **`role`** is `student`, `tutor` or `admin`. Your secret limits the roles, the rooms and the length you may
  ask for.
- **`ttl`**, such as `'90s'`, `'15m'` or `'1h'`, is how long the token lasts: `'15m'` if you leave it out. The app
  gets the next one in time and stays connected, so this is how soon somebody is out whom you stop signing in.
  Each token ends up to a tenth early, at random, so that a class does not ask all at once.

**Keep it on the server.** Whoever has the secret can sign in as anybody. So the package refuses to start in a
browser, in React Native and in Electron, and its errors and objects never show the secret when they are
printed.

## Act in a room

```ts
const room = aether.room('maths-7b');

await room.setSlide({ deckId: 'algebra-1', slideIndex: 0 }, { idempotencyKey: `start-${lessonId}` });
await room.setMuted('user-42', true);
await room.setHand('user-42', false);
await room.setValue('title', 'Fractions');
await room.removeParticipant('user-42');
```

Each is one request. When it is done the room has it for good: everybody in it sees it, and whoever joins
later too. Nobody has to be there.

- **Your secret must allow the role `admin`**, and the room. One that may only sign in students and tutors
  cannot act in a room itself.
- **`idempotencyKey`** makes a repeat count once: if a job runs again, or two copies of your backend do the same.
  Name what it is for. It goes by the key alone, for your backend and this room: the same key with another slide
  does nothing. Without a key every call counts.
- **After an error that is `retryable`** the call may have got through all the same. With a key you can simply make it
  again. The package's own second try never counts twice, with a key or without.
- **`removeParticipant`** closes their connections at once, on every device, and the room refuses them from then on,
  whatever token they have, for as long as it exists. Their app gets a `RemovedError` and does not come back.
  `readmitParticipant` lets them in again. Stop making tokens for them too, or they can still enter other rooms.
- Calls that are under way at the same time may arrive in either order: `await` the first if it matters.
- The package gets a token of its own for this, for 5 minutes, and uses it for every call.

## Stay in rooms

For a backend that wants to know what happens in a room, such as an assistant.

```ts
const live = await aether.room('maths-7b').join();

console.log(live.state().slide); // how the room is now
live.on('event', (event) => {
  if (event.type === 'hand' && event.raised) console.log(event.participantId, 'has a question');
});
live.on('status', (status, error) => {
  if (status === 'closed') console.error('we are out of the room', error);
});

await live.setValue('assistant', 'listening');
live.leave();
```

- **You get each event once, in order,** also those of a moment in which the connection was gone. `seq` counts
  them, and `own` says that it was you. A few may be missing after a long time away: `on('reset', …)` tells you, and
  `state()` is right again.
- **It reconnects by itself,** and gets its next token in time. Meanwhile `status()` is `waiting`, and what you write
  waits.
- **All rooms of one `Aether` share one connection,** up to 1,000 of them. So make one `Aether`, and join as many rooms
  as you need.
- **Writes are those from above,** in the order of your calls. Each counts once, so there is no `idempotencyKey`.
- **Signals are left out:** where people point, and who is there. They are most of what happens in a room.
  If you need them, `join({ signals: true })` and `on('signal', …)`.
- **Nobody sees you** among the people in the room.
- `join()` tries for half a minute and then fails with `UNAVAILABLE`. Call it again if you still want in.

## When it fails

Every error is an `AetherError` with a `code` that stays the same, and `retryable`.

| `code` | `retryable` | What to do |
|---|---|---|
| `UNAVAILABLE` | yes | Aether cannot be reached, or cannot answer now. |
| `SECRET_REFUSED` | no | Aether does not know this secret, or no longer. Put the current one in the settings. |
| `NOT_ALLOWED` | no | Your secret may not ask for that role, room or length, or not be or act in that room. |
| `INVALID_REQUEST` | no | This can never work, such as an empty user id. The message says why. |
| `INVALID_OPTIONS` | no | `new Aether()` got something it cannot use. |
| `UNEXPECTED_ANSWER` | no | Something answered that is not Aether. Look at `url`. |

**Answer your app with an error too**, such as the 503 above, and let its `getToken` throw. The app then goes on
trying by itself. Only for the 403 let it return `null`, which means that this user may not come in: the room
then closes for good. Give that request a time limit in the app, below 10 seconds.

While Aether is down, every browser asks for a new token about 16 times a minute, and a phone on screen up to
60 times. The package tries a call a second time only while most calls succeed, so it does not add to that.
An answer comes within about 4.5 seconds, or an error does.
