# @aether/media

One interface for live audio and video, with LiveKit and Dyte adapters and a controller that keeps a
standby provider ready.

> **Not yet run against a real server.** Both adapters have been exercised only against in-memory
> fakes. The vendor names they use were read from public docs and published types (links at the top
> of [livekit.ts](src/livekit.ts) and [dyte.ts](src/dyte.ts)); the behaviour behind those names is
> unproven. Try both against real rooms before shipping.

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

The microphone and camera the user had on are published again after any reconnect or switch. If a
host mutes the user, or the user refuses the device, that source stays off.

`removed` means the user was kicked, the room was closed, or the same identity joined elsewhere. The
controller then stays out until `start()` is called again.
