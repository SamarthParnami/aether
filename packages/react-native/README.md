# @aether-rt/react-native

The Aether SDK for a phone app: the hooks of [@aether-rt/react](https://github.com/SamarthParnami/aether/blob/main/packages/react/README.md), and a client that
knows when the app goes to the background and comes back. Plain JavaScript, so there is no native
module to build, and an over-the-air update can carry it.

**React Native 0.88 is the lowest version.** It is the first with a global `TextDecoder`, and the SDK
cannot start without one.

```tsx
import { AetherProvider, createClient, RoomProvider, useSlide } from '@aether-rt/react-native';
import { Button, Text, View } from 'react-native';

// Once per app, outside the components.
const client = createClient({
  url: 'wss://rt.example.com/v1/ws',
  // Yours: it asks your backend, which decides who may enter `roomId`. It is called again and again, also
  // in mid-class, so it must throw if there is no token just now: the room then tries again. `null` means
  // that this user may not come in, and closes the room.
  getToken: ({ roomId }) => fetchToken(roomId),
});

export default function App() {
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
  const index = slide?.slideIndex ?? 0;
  return (
    <View>
      <Text>Slide {index + 1}</Text>
      <Button title="Next" onPress={() => setSlide({ deckId: 'algebra-1', slideIndex: index + 1 })} />
      {pending ? <Text>Saving…</Text> : null}
      {error ? <Text>{error.message}</Text> : null}
    </View>
  );
}
```

Everything of `@aether-rt/react` and `@aether-rt/client` can be imported from here, and `Role` and
`NackReason` too. What the [React README](https://github.com/SamarthParnami/aether/blob/main/packages/react/README.md) says about signing in, writes and
presence holds here as well.

## In the background

| | |
|---|---|
| The app goes out of sight | The connection stays for 30 seconds, so a look at another app costs nothing |
| 30 seconds later | It is closed. The others see this person leave at once |
| The app is back within 30 seconds | The connection is checked at once, and replaced if nobody answers within 3 seconds (10 or more with a write on its way) |
| The app is back later | It reconnects at once, as the same client, and catches up. Writes made meanwhile are sent |

```ts
createClient({ url, getToken, background: { closeAfterMs: 60_000 } }); // Infinity: never close it

// While class audio plays, stay connected in the background.
client.setBackground(audioPlaying ? 'stay' : 'close');
```

`setBackground` may be called at any time. `'close'` said in the background starts the 30 seconds then,
and `'stay'` brings back a connection that was closed already. All of this is for rooms that have the
client. One with a `dial` of its own is neither closed nor checked.

What the phone itself does sets some limits:

- **iOS stops the whole app** at once or a few seconds after it leaves the screen, unless it plays audio
  (with the background mode `audio`) or has another reason to run. So on iOS `'stay'` only works while
  audio really plays. Nothing can close the connection of a stopped app either, so the others see this person until
  the server misses three announcements (up to 105 seconds). On return the SDK looks at how much time
  has passed, and replaces the connection without asking the old one.
- **React Native on Android stops timers in the background**, except while a headless task runs, such
  as one that belongs to a foreground service. So the 30 seconds are also checked with every
  message that arrives. In a silent room the connection can stay longer (it was still there after 50
  seconds in the emulator), at no cost in messages.
  Without such a task, a connection that is lost in the background under `'stay'` comes back only on
  return.

`inactive` on iOS (the Control Center, the app switcher, an incoming call) counts as on screen. Android
says `background` whenever another screen is in front, so also behind a permission dialog and in
picture-in-picture. If the class can still be seen there, use `'stay'`.

## The network

React Native does not say when the network is back, so while the app is on screen the SDK tries again
after 1 to 2 seconds at most (5 in a browser). If your app has
`@react-native-community/netinfo`, call `room.checkConnection()` when it reports a change, and even
that wait is gone.

The token travels in the `Authorization` header, not in the address.

## In a browser, through react-native-web

`createClient` is then the one for browsers: no closing in the background, and `setBackground` does
nothing. The hooks are the same.

## What was tested

- **Unit tests** (`yarn vitest run packages/react-native`) against a stand-in for React Native.
- **[The sample app](https://github.com/SamarthParnami/aether/blob/main/examples/phone/README.md)** on React Native 0.88.2, in an Android emulator
  (Android 14) and an iOS simulator (iOS 26), against the real server behind a proxy that cuts, refuses
  and swallows: joining, writing, the background and back, `setBackground('stay')` (on Android only), a
  lost network, and tokens that are replaced in mid-class. It runs on every change that can reach a phone. **No audio plays in it**,
  so whether iOS keeps the connection open during a real class with audio is not tested yet.
- On both, the token arrives in the header, and the `Origin` they send is the server's own address,
  which the server accepts.
- **No real phone was used.** So nothing is known yet about battery, a change from wifi to mobile data,
  or how long iOS lets the app run on a real device.
