# A class on the phone

A small app on React Native 0.88 and [@aether-rt/react-native](../../packages/react-native/README.md):
join, page through slides, raise a hand, see who is here. [App.tsx](App.tsx) is all of it. The phone
tests drive this same app.

It is not one of the repo's workspaces. It installs the SDK **from packed packages, as an outside app
would**, and has a lockfile of its own, so its React cannot disturb the web packages.

`android/` and `ios/` are not in the repo: `native.mjs` makes them from React Native's own app
template, which is pinned in the lockfile. The one change is that Android may speak plain http, because
the test server does.

## Try it by hand

You need what [React Native asks for](https://reactnative.dev/docs/set-up-your-environment), and Go and
Buf for the server. From the root of the repo:

```bash
corepack enable && yarn install && buf generate   # once
yarn phone install                                # after each change of the SDK
yarn demo                                         # prints a link per role
cd examples/phone
npx react-native start                            # in a terminal of its own
npx react-native run-android                      # or: (cd ios && pod install) && npx react-native run-ios
```

Paste a link from `yarn demo` into the app. In the Android emulator, write `10.0.2.2` where it says
`127.0.0.1`: that is its name for your machine. Join with the same link in a browser to be two.

## The phone tests

You need [Maestro](https://maestro.dev), and the release build of the app on an emulator or a simulator
that is up:

```bash
(cd examples/phone && npx react-native run-android --mode release)    # or run-ios --mode Release
yarn phone test android                                               # or ios, on a Mac
```

Maestro presses the buttons (`flows/*.yaml`). At each step that is not a button,
the flow calls the test (`apps/web/e2e/phone/phone.spec.ts`), which cuts the network, lets someone else
write, or looks at the log. The app reaches the real test server through the same fault proxy as in the
browser tests.

| Flow | What happens |
|---|---|
| `class` | join, both sides turn slides, a hand goes up and down, 50 writes, leaving |
| `background` | a moment in the background, then longer than 30 seconds, while someone else writes |
| `audio` | the same with `setBackground('stay')`, which an app says while class audio plays. On Android the connection stays. No audio plays in this test, so iOS stops the app, and it has to be back by itself |
| `network` | cut twice in the middle of writes, each time with a new one in the log that the phone has not heard of; refused; silent |
| `token` | tokens of fifteen seconds, replaced on the open connection during 200 writes |

At the end of each, every confirmed write is in the log exactly once, all from one client, and the
phone stands at the end of the log. Every handshake must bring the token in the `Authorization` header,
and an `Origin` that is the server's own.

The machines that run iOS for GitHub are small, and some are very busy. So the test takes the time that the
phone needs to bring the app back apart from the time that the SDK needs to connect, and says in the log when
everything stands still. iOS also ends an app that got no time in the background (`0x2182BAD2` in the phone's
log). Then, and only then, a test is run once more.

They run in GitHub Actions ([phone.yml](../../.github/workflows/phone.yml)) for changes that can reach a
phone, and once a week. **No real phone is in any of this.**
