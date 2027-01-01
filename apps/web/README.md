# The demo classroom

A small live class on top of `@aether-rt/react`: slides, raised hands, mute, presence, pointers and an
admin who can hold the slide or a mute. It shows how to use the hooks, and the browser tests run it.

```bash
corepack enable && yarn install   # once
yarn demo                         # needs Go and Buf; prints a link per role
```

Then do your worst: kill or freeze the server with the commands it prints, close the laptop, reload.
Every tab catches up by itself. (Switching the wifi off does nothing here: it all runs on this
machine. In Chrome, set the tab to Offline in the developer tools instead.)

## Browser tests

```bash
yarn workspace @aether/web playwright install   # once
yarn e2e                                        # all, in Node and in three browsers
yarn e2e --project=node                         # the SDK alone: no browser needed
yarn e2e --project=outside                      # the packed packages and the docs, in an empty project
yarn e2e --project=chromium -g "two tabs"       # one of them
yarn e2e --repeat-each=5                        # look for flaky ones
```

Each test runs a class in real browsers against a real server. Every person has a network connection
of their own (`e2e/faultProxy.ts`) that can go silent, slow down or be cut. At the end
`Class.verify()` reads the room's log without the SDK. Nothing in it is lost, repeated or out of order,
every write was confirmed, every page shows exactly the state the log gives, and none was reloaded.

| File | Cases |
|---|---|
| `network.spec.ts` | a long time offline, a slow and lossy link, the teacher drops out and returns |
| `server.spec.ts` | the server killed during writes, tokens replaced in mid-class, a crowd joining, no permission |
| `sleep.spec.ts` | a sleeping laptop (not WebKit), a frozen background tab |
| `presence.spec.ts` | how long someone who vanished stays listed, announcing every 30 and every 60 s (5 minutes; only with `AETHER_E2E_PRESENCE=1`) |
| `hidden.spec.ts` | a hidden tab with slowed-down timers, and a server crash meanwhile (Chromium only) |
| `tabs.spec.ts` | a reload, a reload with an unsaved write, one person in two tabs |
| `new-class.spec.ts` | the connection or the server is lost before anyone has seen an event |
| `chaos.spec.ts` | all of it at random, for a class of five; a failure prints its seed |
| `keyboard.spec.ts` | paging with the keyboard |
| `roles.spec.ts` | an admin's holds through a crash and a reload, lowering a hand, the pointer |
| `leak.spec.ts` | memory and listeners over many reconnects (Chromium only) |
| `node/faults.spec.ts` | the SDK alone in Node: cut off, silence, refused connections, a slow link, the server killed, a token that ends |
| `node/client.spec.ts` | `createClient` in Node: a new token on the open connection, one that ends in mid-class or while offline, in a header and in the address, and signing out |
| `node/queue.spec.ts` | paging through slides offline: only the newest reaches the class |
| `node/many-rooms.spec.ts` | a backend in 500 rooms on one connection: it outlives its tokens, is cut again and again, and the memory stays flat (a minute); and the server is killed |
| `node/two-rooms.spec.ts` | the same way: two Rooms of one class in one app, and one reopened in mid-write |
| `node/sign-in.spec.ts` | the real `aether-node` with secrets, and a small backend with `@aether-rt/server`: the secret and the signing key change in mid-class, a secret leaks (a minute) and somebody has a new token in time, the shared sign-in cases, and 300 phones asking while Aether is down |

`phone/phone.spec.ts` drives the sample app in an emulator or a simulator, with the same server and proxy.
It has [a README of its own](../../examples/phone/README.md), and only runs with `yarn phone test`.

The tests in `node/` take the SDK from its source, as the web app does. That the built packages load is
checked by `yarn verify:dual-build`.

A test that passes on a second try is a finding, so there are no retries.

| Variable | |
|---|---|
| `AETHER_E2E_NET=1` | print every sign-in, socket and drop with its time |
| `AETHER_SERVER_LOG=1` | show the server's log |
| `AETHER_E2E_OFFLINE_S` | how long "a long time offline" is (40) |
| `AETHER_E2E_HIDDEN_S` | how long a tab stays hidden (30); from 330 on, Chrome runs its timers once a minute |
| `AETHER_E2E_CROWD` | how many people join at once (25) |
| `AETHER_E2E_ROUNDS` | how many reconnects the memory test makes (60) |
| `AETHER_E2E_SEED`, `AETHER_E2E_CHAOS_S` | replay a seed of the random case; how long it goes on (30) |
| `AETHER_SERVER_BIN` | another server binary; it must accept `-addr` and `-data` |

## Debugging a class

`window.aether` in the browser console has the `room` and a `write(key, value)`
(refused for students). The outermost
element carries `data-status` and `data-seq`: two tabs with the same `data-seq` show the same state.
Add `&ttl=10` to a link for tokens of ten seconds: a new one takes over before each ends.
