# Aether in your app

Everybody in a room sees the same state, and after a lost connection it goes on where it was. This page
takes you from nothing to a page that two people share. Every example here, and in the packages' READMEs, is
checked by the tests.

| You build | Install |
|---|---|
| a backend on Node 22 or newer | [`@aether-rt/server`](../packages/server/README.md) |
| a backend on Python 3.11 or newer | [`aether-rt`](../packages/python/README.md) |
| a web app with React | [`@aether-rt/react`](../packages/react/README.md) and [`@aether-rt/client`](../packages/client/README.md) |
| a phone app with React Native 0.88 or newer | [`@aether-rt/react-native`](../packages/react-native/README.md) |
| something else in a browser or Node | [`@aether-rt/client`](../packages/client/README.md) |

You need four things from whoever runs Aether ([their guide](sign-in.md)):

- a **secret** for your backend,
- the address that your **backend** asks for tokens,
- the address that your **apps** connect to,
- and the address of your web app has to be on
  [their list](sign-in.md#let-your-web-app-in). Without that, a browser stays at "Connecting…", and does
  not say why.

## 1. Your backend signs people in

Aether does not know your users. Your backend does, so it says who may enter which room, and gets a
short-lived token for them. The secret never leaves it.

```bash
npm install @aether-rt/server express
```

<!-- runs: backend.ts -->

```ts
import { Aether } from '@aether-rt/server';
import express from 'express';

const aether = new Aether({ url: process.env.AETHER_URL, secret: process.env.AETHER_SECRET });
const app = express();

app.post('/aether-token', express.json(), async (req, res) => {
  try {
    const { roomId } = req.body as { roomId: string };
    const user = await currentUser(req); // yours: who is signed in, and
    if (!user || !(await isMember(user, roomId))) {
      res.sendStatus(403); // may they be in this class?
      return;
    }
    res.json(
      await aether.tokens.create({
        participantId: user.id,
        name: user.name,
        role: user.teaches ? 'tutor' : 'student',
        rooms: [roomId],
      }),
    );
  } catch (err) {
    console.error(err);
    res.sendStatus(503); // not now: the app asks again by itself
  }
});

app.listen(process.env.PORT);
```

In Python it looks the same: see [its README](../packages/python/README.md).

## 2. Your app joins

```bash
npm install @aether-rt/client @aether-rt/react react react-dom
```

<!-- runs: main.tsx -->

```tsx
import { createClient } from '@aether-rt/client';
import { AetherProvider, RoomProvider, useConnection, useSlide } from '@aether-rt/react';
import { createRoot } from 'react-dom/client';

// Once per app, outside the components.
const client = createClient({
  url: 'wss://rt.example.com/v1/ws',
  getToken: async ({ roomId }) => {
    const res = await fetch('/aether-token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ roomId }),
      signal: AbortSignal.timeout(8_000),
    });
    if (res.status === 403) return null; // they may not come in: the room closes
    if (!res.ok) throw new Error(`no token: ${res.status}`); // not now: the room tries again
    return (await res.json()) as { token: string; expiresInSeconds: number };
  },
});

function App() {
  return (
    <AetherProvider client={client}>
      <RoomProvider roomId="maths-7b">
        <Lesson />
      </RoomProvider>
    </AetherProvider>
  );
}

function Lesson() {
  const [slide, setSlide, { pending, error }] = useSlide();
  const { status, error: refused } = useConnection();
  const index = slide?.slideIndex ?? 0;
  if (refused) return <p>You are not in this class.</p>;
  return (
    <main>
      <h1>Slide {index + 1}</h1>
      <button onClick={() => void setSlide({ deckId: 'algebra-1', slideIndex: index + 1 })}>
        Next
      </button>
      {status !== 'live' && <p>Connecting…</p>}
      {pending && <p>Saving…</p>}
      {error && <p>{error.message}</p>}
    </main>
  );
}

createRoot(document.getElementById('root')!).render(<App />);
```

Open it twice. Whoever teaches turns the page for everybody, and a student who tries gets an error, because
the role in the token decides. Close the laptop, switch the network off, or stop the server: it catches
up by itself.

## Good to know

- **Ask Aether for a token each time your app asks you.** Do not keep them: a token says who may enter now.
  It lasts a quarter of an hour, and the app gets the next one in time, on the connection that it has. So
  somebody whom your backend stops signing in is out within that time, and nobody else notices anything.
- **When your backend has no token to give, answer with an error**, such as the 503 above. The
  app goes on trying by itself. Only for somebody who may not come in let `getToken` return `null`: the
  room then closes for good.
- While Aether cannot be reached, each app asks your backend for a new token on every try: about 16 times
  a minute from a browser, up to 60 from a phone on screen.
- The packages all have the same version number. Use the same one for all of them.
- Aether's servers are always updated before the packages that need it, and every version of the packages
  keeps working with newer servers.
