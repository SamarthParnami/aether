# aether-node

One Aether node: the client WebSocket **gateway** and the room-runtime **owner** in one process
([05-design-gateway.md §2](../../../05-design-gateway.md)). The gateway always talks to owners over
the internal RPC — over loopback for a room owned here, over the network for a room owned elsewhere.

```bash
task node:dev                     # build + run one dev node on 127.0.0.1:8080 / :9090
task node                         # build bin/aether-node
task node:chaos                   # build bin/aether-node-chaos (test-only hooks, see below)
task node:image                   # container image (go/cmd/aether-node/Dockerfile, build from repo root)
```

`main.go` is a thin wrapper. The wiring lives in [`go/internal/node`](../../internal/node) so tests
can run all of it in-process.

## Listeners

| listener | env (default) | serves |
|---|---|---|
| client | `AETHER_HTTP_ADDR` (`:8080`; dev `127.0.0.1:8080`) | `/v1/ws` (WebSocket), `/healthz`, `/readyz`, `/metrics` |
| owner RPC | `AETHER_RPC_ADDR` (`:9090`; dev `127.0.0.1:9090`) | Connect `RoomService` over h2c (HTTP/1.1 also accepted) |
| admin | `AETHER_ADMIN_ADDR` (`127.0.0.1:6060`, `off` disables) | `/debug/pprof/*`; `/chaos/*` in chaos builds only |

- `/healthz` reports only that the process is alive. It never checks the store, so a store outage
  does not make the kubelet restart every pod at once.
- `/readyz` returns 200 while serving and 503 from the moment a drain starts.
- `/metrics` uses the Prometheus text format: `go_goroutines`, `go_memstats_heap_*`,
  `process_open_fds`, `aether_ws_connections`, `aether_rooms_owned`, `aether_commits_total`,
  `aether_log_append_conflicts_total`, `aether_lease_*`, `aether_relay_frozen_total`/`_live_total`,
  `aether_ws_slow_disconnects_total`, `aether_rpc_handled_total{procedure,code}`,
  `aether_rpc_streams_active`, `aether_ready`, `aether_draining`.

## Configuration

Configuration comes from the environment. `NODE-CONTRACT.md` is the shared contract; the table
below is what this binary implements. Every problem is reported at startup in one go, each one naming
its variable (exit code 2).

| env | default | notes |
|---|---|---|
| `AETHER_DEV` / `-dev` | off | Changes defaults only: memory store, dev auth allowed, loopback listeners, shorter drain waits. Variables you set explicitly still win. |
| `AETHER_NODE_ID` | `$POD_NAME`, else hostname | Lease owner and membership id. |
| `AETHER_ZONE` | `""` | AZ label (logged; topology). |
| `AETHER_ADVERTISE_RPC_URL` | derived | `http://host:port` or `host:port`, and it must be dialable by peers. **Published in leases as bare `host:port`**, because the locator dials `http://`+Addr. `https` is refused: owner RPC is plaintext h2c. If unset, the node uses `POD_IP`:rpc-port, then the bound RPC address when that address names a concrete host or the node runs in dev. A wildcard bind with nothing to advertise refuses to start. |
| `AETHER_STORE` | `memory` | `memory` or `dynamodb`. |
| `AWS_REGION`, `AETHER_DYNAMODB_*` | see contract | `AETHER_DYNAMODB_ENDPOINT` must be an absolute URL (DynamoDB Local). |
| `AETHER_REDIS_ADDR` | `""` | Empty means no Redis: the node pushes events locally and polls the log. |
| `AETHER_AUTH_MODE` | `jwt` (dev: `dev`) | `dev` refuses to start unless `AETHER_ALLOW_DEV_AUTH=1` or `-dev`. Dev auth takes the principal from the `X-Aether-Principal` header **or the `?principal=` query parameter**, because browsers cannot set headers on a WebSocket. |
| `AETHER_JWT_ISSUER`, `AETHER_JWT_AUDIENCE` | — | Required in jwt mode. |
| `AETHER_JWT_HS256_SECRET_FILE` / `_PUBLIC_KEY_FILE` / `_JWKS_URL` | — | Exactly one must be set. |
| `AETHER_CLIENT_ID_SECRET_FILE` | — | Cluster HMAC key, at least 32 bytes; a trailing newline is trimmed. Required unless auth is `dev`. |
| `AETHER_LEASE_TTL` | `6s` | Room lease lifetime. |
| `AETHER_DRAIN_TIMEOUT` | `25s` | Must be less than `terminationGracePeriodSeconds`. |
| `AETHER_HEARTBEAT_INTERVAL` | `2s` | Membership heartbeat period. |
| `AETHER_MEMBERSHIP_TTL` | 3× heartbeat | Must exceed the heartbeat interval. |
| `AETHER_VIEW_REFRESH` | `2s` (dev `500ms`) | Gateway fleet-view refresh. The drain waits 2× this. |
| `AETHER_DRAIN_CLOSE_SPREAD` | `5s` (dev `1s`) | Window over which the drain spaces out client socket closes. |
| `AETHER_RPC_TIMEOUT` | `5s` | Deadline on each unary gateway→owner RPC (Commit, GetSnapshot, Broadcast), via `gateway.WithOwnerCallTimeout`; the owner sees it as `Connect-Timeout-Ms`. Streams are exempt. The default sits 1s under the 6s lease TTL, so a commit stuck on a frozen owner is Nacked UNAVAILABLE about when that owner's lease lapses; keep it below `AETHER_LEASE_TTL`. |
| `AETHER_MAX_ROOMS` | `0` | Per-node room cap (`0` = unlimited). |
| `AETHER_RPC_MAX_STREAMS` | `10000` | HTTP/2 concurrent streams per RPC connection. |
| `AETHER_LOG_LEVEL` / `AETHER_LOG_FORMAT` | `info` / `json` (dev `text`) | |

Seams that are not wired yet: `AETHER_STORE=dynamodb`, `AETHER_REDIS_ADDR` and
`AETHER_AUTH_MODE=jwt` are parsed and validated, but startup fails with "not available in this
build yet". The node never quietly falls back to memory. Each one becomes a single constructor call
in `internal/node/{backends,auth}.go` once its adapter lands.

### Cost of the timing defaults

DynamoDB on-demand list prices: $0.625 per million writes and $0.125 per million reads (us-east-1;
ap-south-1 is within about 15%). "Class hours" means rooms are live about 8 hours a day.

| knob | load | ≈ monthly cost | buys |
|---|---|---|---|
| lease 6s, renew every 2s | 0.5 writes/s per owned room | 1k rooms: $270 in class hours ($810 if live 24/7); a 15s TTL would cost ~$110 | A dead owner's rooms re-home in about 6s. |
| heartbeat 2s | 0.5 writes/s per node | $0.80 per node | A crashed node leaves every fleet view within about 6s. |
| view refresh 2s | ~0.25 reads/s per node | $0.10 per node | New or departing nodes are seen within 2s. |
| Tail poll 3s (runtime default) | 1 Query per **subscriber** per 3s in a quiet room | 1k rooms × 30 watchers: $540 in class hours | At most 3s staleness when wakes are lost. **This is the largest read cost.** The fix is one log reader per (node, room) shared by its subscribers; a longer interval is not the fix. |

## Drain (SIGTERM / SIGINT)

`Run` drains under a **fresh** context bounded by `AETHER_DRAIN_TIMEOUT`. It never uses the signal
context, which is already cancelled when the signal arrives; passing it would fail every lease
release (PR #51). The steps are:

1. stop the membership heartbeat, synchronously, so no heartbeat can land after step 2 and revive the node;
2. `Deregister` the node from membership;
3. `/readyz` → 503;
4. wait 2 × `AETHER_VIEW_REFRESH`;
5. `Runtime.SetDraining`: new rooms are refused, rooms already owned keep being served;
6. refuse new WebSockets with 503 + `Retry-After`, and close existing ones one at a time, spaced
   evenly in random order over `AETHER_DRAIN_CLOSE_SPREAD`;
7. stop the RPC server. New RPCs get 503, even on open HTTP/2 connections; unary calls get a short
   grace; streams are cancelled;
8. `Runtime.Shutdown` releases every lease, **once**. It is never retried, because a retried
   Shutdown can report success while a lease is still held.

Steps 1–6 run under a deadline that ends `min(5s, timeout/4)` before the budget, and step 7 under
one that ends half of that before. A drain that runs out of time therefore still releases its leases.
The process exits 0 on a clean drain. It exits 1 if any step failed (for example a release error), if
the drain timed out, or on a second signal.

## Chaos build (`-tags chaos`)

Test-only hooks for the real-services chaos suite. A default build compiles none of them; a test
checks that the default build ignores the env var and serves no `/chaos/*` endpoint.

- `AETHER_CHAOS_CLOCK_SKEW=<signed duration>` offsets every clock the node uses for lease and
  membership math, for example `-3s`. Timers are not offset, so a skewed node still sleeps and times
  out in real time.
- `GET`/`PUT /chaos/clock-skew?d=<duration>` on the admin listener reads or changes the skew while
  the node runs.

## Placement (temporary)

Until membership-based placement (`gateway.WithPlacement`) is wired, the gateway resolves owners
through a *local placement* directory. When the directory answers with a definite "no live lease",
the co-located runtime claims the room. A directory error never places a room: the node freezes
instead (#51). This is correct with several nodes as well, because the lease decides between racing
claimants. The difference is that a room lands where its first client connected, not where
rendezvous hashing would put it.
