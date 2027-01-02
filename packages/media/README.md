# @aether-rt/media

One interface for live audio and video, with LiveKit and Dyte adapters and a controller that keeps a
standby provider ready.

> **Not yet run against a real server.** Both adapters have been exercised only against in-memory
> fakes. The vendor names they use were read from public docs and published types (links at the top
> of [livekit.ts](src/livekit.ts) and [dyte.ts](src/dyte.ts)); the behaviour behind those names is
> unproven. Try both against real rooms before shipping.

> **Dyte's SDK is end-of-life.** The product is now
> [Cloudflare RealtimeKit](https://developers.cloudflare.com/realtime/realtimekit/). The Dyte adapter
> was written against Dyte's own docs and types; check it against RealtimeKit before relying on it.

The vendor SDKs are not dependencies. The app installs them and passes a factory in:

```ts
import { liveKitProvider, dyteProvider, RedundantMedia } from '@aether-rt/media';

const media = new RedundantMedia({
  primary: liveKitProvider({ createRoom: () => new Room() }),
  standby: dyteProvider({
    createClient: (authToken) =>
      DyteClient.init({ authToken, defaults: { audio: false, video: false } }),
  }),
  credentials: (provider) => fetchMediaToken(provider),
});

media.start();
await media.publish('microphone');
const snapshot = useSyncExternalStore(
  (onChange) => media.subscribe(onChange),
  () => media.getSnapshot(),
);
```

## Failover is the room's decision

People hear each other only if everyone in the room uses the same provider, so one client in trouble
must not move by itself.

1. The active provider is down for longer than `graceMs`. The snapshot gets
   `failoverSuggested: { provider, epoch }`, and the controller keeps retrying the current provider.
2. The app decides whether to act, and commits the choice as a durable room event. (That event does
   not exist yet.)
3. Every client applies the event with `setActive(provider, epoch)`. An epoch that is not newer than
   the last one is ignored, so replays and rival suggestions are harmless.

## Microphone and camera

- The controller keeps what the user wants per source, and says it again after every recovery, retry
  or switch, until the vendor agrees.
- Turning a source off reaches the vendor at once, even during a drop or while a permission prompt is
  open, and is tried again if it fails. If the vendor republishes the source later, it is turned off
  again. Turning one on during a drop waits for recovery.
- If a host mutes the user, that source stays off, also in the next session or on the other provider,
  until the user turns it on. This relies on the vendor's own mute event, not on the source going
  quiet, which a reconnect also causes.
- If the user or the browser refuses the device, that source stays off. A publish that fails because
  of a drop is tried again on recovery.
- On a switch or `stop()`, both sources are turned off first. Leaving then gets three tries of
  `leaveTimeoutMs` each. A failure goes to `onError`, or rejects `stop()`. Each provider also takes an
  `onError`, for a client that joins or starts a device after we have left and will not stop.
- A client whose leave never succeeds stays subscribed for good, on purpose, to keep it quiet.

## Connection

- A vendor still recovering after `reconnectTimeoutMs` is dropped, and a new session is started.
- Retries back off with jitter, and start over only after `stableMs` of connection.
- `waiting` means a host has yet to let the user in. It has no timeout and suggests no failover.

`removed` means the user was kicked, the room was closed, or the same identity joined elsewhere. The
controller then stays out until `start()` is called again.

## To check on a real server

- Dyte: does `enableAudio()` reject when permission is denied? The adapter assumes it does. If it
  resolves, a refusal leaves the intent on.
- Dyte: does `waitlisted` fire on entering the waiting room? If not, waiting there times out.
- Dyte: does `audioUpdate` or `videoUpdate` report our own source as off during a reconnect? The
  adapter would take that for a host's mute, and leave the source off.
- Dyte: does the SDK rejoin by itself after a `roomLeft` with state `disconnected`? If not, recovery
  waits for `reconnectTimeoutMs`.
- LiveKit: a host revoking the right to publish is not treated as a mute, so a failover would publish
  again.
- Both: is it safe to turn a source off while turning it on is still pending?
