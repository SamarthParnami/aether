# The demo classroom

A small live class on top of `@aether/react`: slides, raised hands, mute, presence, pointers and an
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
yarn e2e                                        # all, in three browsers
yarn e2e --project=chromium -g "two tabs"       # one of them
yarn e2e --repeat-each=5                        # look for flaky ones
```

Each test runs a class in real browsers against a real server. Every person has a network connection
of their own (`e2e/faultProxy.ts`) that can go silent, slow down or be cut. At the end
`Class.verify()` compares every page with the room's log, which it reads without the SDK: nothing
lost, repeated or out of order, the same state everywhere, and no page reloaded.

| File | Cases |
|---|---|
| `network.spec.ts` | a long time offline, a slow and lossy link, the teacher drops out and returns |
| `server.spec.ts` | the server killed during writes, tokens that expire, a crowd joining, no permission |
| `sleep.spec.ts` | a sleeping laptop (not WebKit), a frozen background tab (Chromium only) |
| `hidden.spec.ts` | a hidden tab with slowed-down timers, and a server crash meanwhile (Chromium only) |
| `tabs.spec.ts` | a reload, a reload with an unsaved write, one person in two tabs |
| `new-class.spec.ts` | the connection or the server is lost before anyone has seen an event |
| `chaos.spec.ts` | all of it at random, for a class of five; a failure prints its seed |
| `keyboard.spec.ts` | paging with the keyboard |
| `roles.spec.ts` | an admin's holds through a crash and a reload, lowering a hand, the pointer |
| `leak.spec.ts` | memory and listeners over many reconnects (Chromium only) |
| `nonce.spec.ts` | a session nonce kept over a reload (the SDK alone, no browser) |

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
| `AETHER_E2E_PORT` | the first port to use, then the next free ones; 100 for each worker (any free port) |
| `AETHER_SERVER_BIN` | another server binary; it must accept `-addr` and `-data` |

## A class for hours

```bash
yarn soak --minutes 180 --students 24 --seed 7 --out ~/aether-soak
```

A teacher, an admin and the students, spread over Chromium, Firefox and WebKit in one class that
works at a normal pace, with one busy minute in every quarter of an hour. Meanwhile, at random:
connections cut, silent (up to 3 minutes) or slow, the server killed, and tabs reloaded, closed and
opened again. Half of the pages are never touched like that, and must stay as they are to the end.
The seed decides all the faults; `soak.jsonl` starts with their list.

- **Always:** every confirmed write is in the server's log file, once; every page's state equals the
  log at every position; no page reloads by itself, throws, or stops answering.
- **Every 5 minutes** the class pauses, everything heals, and `Class.verify()` runs.
- **Delay** is measured in the page, from the click to the confirmation and to every screen. It is
  "calm" if neither side had a fault in the last 75 s, which is how long the SDK may need to recover
  (a dial that began in the outage gets 60 s, then a pause of up to 5 s). It fails the run if a calm
  write takes over 5 s, the time after which the SDK sends it again, or if one page's median in a
  10-minute window is over 150 ms (measured: at most 24 ms, with 26 pages on a busy laptop).
- **Memory** is taken at each pause: per browser with all its processes, the server, and the heap of
  the untouched Chromium pages after a garbage collection. A page that grows by more than 3 MB an hour
  and 0.5 MB in all fails the run (measured: under 1 MB an hour; about 10 with a copy of the state kept
  for every event). The first 8 minutes do not count, so a run under 20 minutes cannot tell.

The results are in the `--out` folder: `summary.md`, `soak.jsonl` (every write, fault, window and
reading, as it goes), the room's log, and for the first two failures of a kind a folder with the
state of all pages. The exit code is 1 if any check failed. Ctrl-C ends the class early, with all the
checks and the summary.

## Debugging a class

`window.aether` in the browser console has the `room` and a `write(key, value)`
(refused for students). The outermost
element carries `data-status` and `data-seq`: two tabs with the same `data-seq` show the same state.
`?ttl=10` asks for tokens that expire after ten seconds.
