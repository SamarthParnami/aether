# The SDK's size and speed: a baseline

What the TypeScript SDK cost on the day it became one core for browsers, Node and React Native. These
are measurements to compare with later, **not limits**: no check fails on them. Only the size has one:
`yarn check:sdk-size` fails when what an app downloads for the SDK outgrows it, on every pull request. (The
demo app has a limit of its own: `yarn check:size`.)

Run it again with `yarn baseline`. It takes under a minute.

| What | Result |
|---|---|
| Core (`client`, with `protocol` and the Protobuf runtime) | 26.2 kB |
| Core and hooks, without React | 29.7 kB |
| One durable event (100-byte value) | 14 to 21 µs, in three runs |
| One pointer signal | about 10 µs |
| Memory kept per reconnect | 100 bytes, then 53, in two runs of 2,000 reconnects |

Measured on December 31, 2026 with Node 22.24 on a busy 8-core AMD EPYC virtual machine. The sizes are the same on
every machine; the times are not, so compare a new time only with an old one measured next to it.

## After batch 2: createClient, the write limit, pause and resume

Measured on December 31, 2026, the old code (2bb94c4) and the new in turns on the same machine, twice each.

| What | Before | After |
|---|---|---|
| Core | 26.2 kB | 27.4 kB |
| Core and hooks, without React | 29.7 kB | 31.1 kB |
| One durable event | 14.6 and 16.6 µs | 12.8 and 14.5 µs |
| One pointer signal | 11.6 and 9.8 µs | 9.3 and 9.3 µs |
| Memory kept per reconnect | 52 to 99 bytes | 77 to 83 bytes |

So it is 1.4 kB bigger, and no slower: the differences in time are no larger than those between two runs
of the same code.

## What the numbers mean

- **Size** is everything the packages export, minified and compressed with gzip. The core includes the
  generated messages and the Protobuf runtime. An app that imports only part of it downloads less.
- **Time for one message** runs from the WebSocket's `message` event to the last listener: decode, apply
  to the room's state, tell the subscribers. React's own rendering is not in it. It is the median of
  several runs of 10,000 messages.
- **Memory kept per reconnect** is how much the heap grew after garbage collection, divided by the
  number of reconnects of one Room. The script gives two runs in a row: what settles in falls from the
  first to the second, and a leak does not. With one planted (every old socket kept) both runs show
  1,400 bytes.

The script uses a WebSocket that is only an object, so the network, the server and the memory of a real
socket are left out. `leak.spec.ts` watches the memory of a whole page in Chromium. Nothing here was
measured on a phone.
