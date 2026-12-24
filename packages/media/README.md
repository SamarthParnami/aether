# @aether/media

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
import { liveKitProvider, dyteProvider, RedundantMedia } from '@aether/media';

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

- What the user had on is published again on a new session, after a retry or a switch. If the vendor
  recovers its own session, only what the user turned on during the drop is published.
- Turning a source off reaches the vendor at once, even during a drop or while a permission prompt is
  open. Turning one on during a drop waits for recovery.
- If a host mutes the user, or the user refuses the device, that source stays off.
- On a switch or `stop()`, both sources are turned off first. Leaving then gets three tries of
  `leaveTimeoutMs` each. A failure goes to `onError`, or rejects `stop()`. Each provider also takes an
  `onError`, for a client that joins or starts a device after we have left and will not stop.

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
- Both: is it safe to turn a source off while turning it on is still pending?
