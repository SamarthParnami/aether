# @aether-rt/client

Live rooms that recover by themselves: everybody in a room sees the same state, and after a lost
connection, a closed laptop or a crashed server it goes on where it was. This package is the core, for
browsers and Node 22 or newer.

**Building with React?** Use [@aether-rt/react](https://github.com/SamarthParnami/aether/blob/main/packages/react/README.md), or
[@aether-rt/react-native](https://github.com/SamarthParnami/aether/blob/main/packages/react-native/README.md) on a phone. They are made of this, and say how
signing in, going offline and errors work.

<!-- runs: join.ts -->

```ts
import { createClient, Room } from '@aether-rt/client';

// Once per app.
const client = createClient({
  url: 'wss://rt.example.com/v1/ws',
  // Your backend decides who may enter, and gets the token with @aether-rt/server.
  getToken: ({ roomId }) => api.post('/aether-token', { roomId }),
});

const room = new Room({ client, roomId: 'maths-7b' });
room.subscribe(() => console.log('now', room.getClassroom().slide));
room.subscribeConnection(() => console.log(room.status())); // live, reconnecting, frozen, closed
await room.connect();
```

- **`room.commit(body)`** writes for good: it resolves once the server has stored it. A write made offline
  waits, and is sent after the reconnect. `room.broadcast(body)` is for what may get lost, such as a
  pointer.
- **`getToken`** may answer a token, `{ token, expiresInSeconds }`, or `null` for somebody who may not come in,
  such as when your backend answers 403: the room then closes for good. If it throws, the room keeps trying.
  It is called again before a token ends, and the new one takes over on the open connection.
- **`room.closeError()`** says why a room closed for good: a `SignInRefusedError` after that `null`, a
  `RemovedError` if somebody removed this user from the room.
- **`room.close()`** leaves, and loses what was not sent yet.

Both `import` and `require` work, and the types are included.
