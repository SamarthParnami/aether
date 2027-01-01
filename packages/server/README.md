# @aether-rt/server

Aether for your backend, on Node 22 or newer. For now it does one thing: it gets the tokens that sign your
users in. Your backend has a secret, trades it for short-lived tokens, and the app never sees it.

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

## When it fails

Every error is an `AetherError` with a `code` that stays the same, and `retryable`.

| `code` | `retryable` | What to do |
|---|---|---|
| `UNAVAILABLE` | yes | Aether cannot be reached, or cannot answer now. |
| `SECRET_REFUSED` | no | Aether does not know this secret, or no longer. Put the current one in the settings. |
| `NOT_ALLOWED` | no | Your secret may not ask for that role, room or length. |
| `INVALID_REQUEST` | no | This can never work, such as an empty user id. The message says why. |
| `INVALID_OPTIONS` | no | `new Aether()` got something it cannot use. |
| `UNEXPECTED_ANSWER` | no | Something answered that is not Aether. Look at `url`. |

**Answer your app with an error too**, such as the 503 above, and let its `getToken` throw. The app then goes on
trying by itself. Only for the 403 let it return `null`, which means that this user may not come in: the room
then closes for good. Give that request a time limit in the app, below 10 seconds.

While Aether is down, every browser asks for a new token about 16 times a minute, and a phone on screen up to
60 times. The package tries a call a second time only while most calls succeed, so it does not add to that.
An answer comes within about 4.5 seconds, or an error does.
