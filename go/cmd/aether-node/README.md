# aether-node

One Aether node: the client WebSocket **gateway** and the room-runtime **owner** in one process
([05-design-gateway.md §2](../../../05-design-gateway.md)). The gateway always talks to owners over
the internal RPC — over loopback for a room owned here, over the network for a room owned elsewhere.

```bash
task node:dev                     # build + run one dev node on 127.0.0.1:8080 / :9090
task node                         # build bin/aether-node
task node:chaos                   # build bin/aether-node-chaos (test-only hooks, see below)
task node:image                   # container image (go/cmd/aether-node/Dockerfile, build from repo root)
task node:image:multiarch         # linux/amd64 + linux/arm64 (Graviton), build cache only, never pushed
aether-node new-secret -backend lesson-service   # make a secret for a backend: docs/sign-in.md
aether-node new-signing-key       # make a key that signs the tokens
```

`main.go` is a thin wrapper. The wiring lives in [`go/internal/node`](../../internal/node) so tests
can run all of it in-process.

## Listeners

| listener | env (default) | serves |
|---|---|---|
| client | `AETHER_HTTP_ADDR` (`:8080`; dev `127.0.0.1:8080`) | `/v1/ws` (WebSocket), `/healthz`, `/readyz`. The only listener the client load balancer targets. |
| owner RPC | `AETHER_RPC_ADDR` (`:9090`; dev `127.0.0.1:9090`) | Connect `RoomService` over h2c (HTTP/1.1 also accepted) |
| metrics | `AETHER_METRICS_ADDR` (`:9091`; dev `127.0.0.1:9091`; `off` disables) | `/metrics`. Every interface outside dev so Prometheus can scrape the pod IP; admit only the scraper with a NetworkPolicy. |
| tokens | `AETHER_TOKEN_ADDR` (`:9092`; dev `127.0.0.1:9092`; `off` disables) | `POST /v1/token`, `/v1/service-token` and `/v1/commit`, and `GET /v1/ws` for a backend that stays in its rooms, with `AETHER_AUTH_MODE=secret` only. For your backends: keep it off the internet. |
| admin | `AETHER_ADMIN_ADDR` (`127.0.0.1:6060`, `off` disables) | `/debug/pprof/*`, `/metrics`, `/node` (this process's identity as JSON: `node_id`, `configured_id`, `advertise_rpc`, `zone`, `version`); `/chaos/*` in chaos builds only |

- `/healthz` reports only that the process is alive. It never checks the store, so a store outage
  does not make the kubelet restart every pod at once.
- `/readyz` returns 200 while serving and 503 from the moment a drain starts. The node starts serving
  only once it sees itself in its own fleet view (see Placement), so it is never ready with a view
  that cannot place a room.
- `/metrics` is not on the client listener: it names the node and its load. It uses the Prometheus
  text format: `go_goroutines`, `go_memstats_heap_*`, `process_open_fds`, `aether_ws_connections`,
  `aether_rooms_owned`, `aether_commits_total`, `aether_log_append_conflicts_total`, `aether_lease_*`,
  `aether_membership_*` (including `_registrations_total`, which counts rejoins), `aether_redis_enabled`,
  `aether_relay_frozen_total`/`_live_total`, `aether_ws_slow_disconnects_total`, `aether_token_refreshes_total{result}`,
  `aether_rpc_handled_total{procedure,code}`, `aether_rpc_streams_active`, `aether_ready`,
  `aether_draining`, and with secrets `aether_tokens_total{backend,secret,code}`,
  `aether_calls_total{backend,code}` and `aether_sign_in_file_ok{file}`. Memory figures come from
  `runtime/metrics`, which does not stop the world (`runtime.ReadMemStats` does).

## Configuration

Configuration comes from the environment. `NODE-CONTRACT.md` is the shared contract; the table
below is what this binary implements. Every problem is reported at startup in one go, sorted, each
one naming its variable (exit code 2). Problems only found while starting — a secret file that is
missing or too short, a bad chaos clock skew, a seam this build has not wired — also exit 2. Exit 1
means the machine failed (a port in use, a store that does not answer).

| env | default | notes |
|---|---|---|
| `AETHER_DEV` / `-dev` | off | Changes defaults only: memory store, dev auth allowed, loopback listeners, shorter drain waits. Variables you set explicitly still win. |
| `AETHER_NODE_ID` | `$POD_NAME`, else hostname | The configured name. The process runs as **`<name>-<8 hex>`**, the suffix drawn from `crypto/rand` at every start (e.g. `aether-node-7-3f9a0c1e`); that full id is the lease owner and the membership id, is on every log line (`node_id`), on `aether_build_info`, and on the admin listener's `GET /node`. See "Node id" below. |
| `AETHER_ZONE` | `""` | AZ label (logged; topology). |
| `AETHER_ADVERTISE_RPC_URL` | derived | `http://host:port` or `host:port`, and it must be dialable by peers. **Published in leases as bare `host:port`**, because the locator dials `http://`+Addr. `https` is refused: owner RPC is plaintext h2c. If unset, the node uses `POD_IP`:rpc-port, then the bound RPC address when that address names a concrete host or the node runs in dev. A wildcard bind with nothing to advertise refuses to start. |
| `AETHER_STORE` | `memory` | `memory` or `dynamodb`. With `dynamodb` the log, the snapshots, the room leases and the membership registry all live in DynamoDB (all four, or the node does not start). At start the node reads each table once (lease and log-head `GetItem`, a snapshot `Query`, a membership `Scan`, bounded by 10s); a missing table or a store that does not answer exits 1 naming the table. |
| `AWS_REGION`, `AETHER_DYNAMODB_*` | see contract | `AETHER_DYNAMODB_{LOG,SNAPSHOT,LEASE,MEMBERSHIP}_TABLE` name the tables. `AETHER_DYNAMODB_ENDPOINT` must be an absolute URL (DynamoDB Local). With an endpoint on this machine (`localhost`, `*.localhost` or a loopback IP) and no `AWS_ACCESS_KEY_ID`, the node signs with the static key `aetherlocal` (DynamoDB Local scopes tables by key and region). Any other endpoint (a VPC or FIPS endpoint, DynamoDB Local on another host) keeps the default AWS chain (IRSA in the cluster); for a remote DynamoDB Local set `AWS_ACCESS_KEY_ID=aetherlocal` and `AWS_SECRET_ACCESS_KEY=aetherlocal`. |
| `-create-tables` | — | Creates the four tables (on-demand) and exits 0 once they are active; idempotent. **Only with an `AETHER_DYNAMODB_ENDPOINT` on this machine** (exit 2 otherwise, an AWS endpoint included): in AWS the tables belong to Terraform. |
| `AETHER_LOG_RETENTION` | `360h` | How long the DynamoDB log keeps a room after the last write to it (Go duration). Opening a room to look at it does not keep it longer. DynamoDB's TTL then deletes it, and a class that is still being written to never loses events. `0` keeps new rooms forever (a room already stamped with an expiry keeps the retention it was stamped with); otherwise at least `24h`, so a log outlives a class day. |
| `AETHER_REDIS_ADDR` | `""` | `host:port` of a standalone Redis/Valkey (or a cluster-mode-disabled primary). Unset means no Redis (the default): the owner pushes to its own subscribers and every reader also polls the log. Set, both delivery tiers go through the #73 fan-out client: every publish is pushed to this node's own subscribers first, then to Redis for the others. The node never waits for Redis: it starts, serves and confirms commits with Redis down, unreachable or refusing its password, and reconnects by itself. `aether_redis_up` on `/metrics` says whether wake-ups are flowing (alert on it; readiness ignores it). |
| `AETHER_REDIS_TLS` | off | `1` turns on TLS (≥ 1.2, server name from the address). An error without `AETHER_REDIS_ADDR`. |
| `AETHER_REDIS_PASSWORD_FILE` | — | File holding the Redis AUTH token (mounted from the Secrets Manager secret). Read once at start and handed to the client as its password, never put in a URL or a log line. An error without `AETHER_REDIS_ADDR`, and when missing or empty (exit 2). |
| `AETHER_AUTH_MODE` | `jwt` (dev: `dev`) | `jwt`: backends sign the tokens themselves. `secret`: backends ask this node for them (next row). `dev` refuses to start unless `AETHER_ALLOW_DEV_AUTH=1` or `-dev`; with a durable store (`AETHER_STORE` other than `memory`) it needs `AETHER_ALLOW_DEV_AUTH=1` even under `-dev`, because the store is shared. Dev auth takes the principal from the `X-Aether-Principal` header **or the `?principal=` query parameter**, because browsers cannot set headers on a WebSocket. |
| `AETHER_JWT_ISSUER`, `AETHER_JWT_AUDIENCE` | — | Required in jwt mode: every token's `iss` must equal the issuer and its `aud` contain the audience. |
| `AETHER_JWT_HS256_SECRET_FILE` / `_PUBLIC_KEY_FILE` / `_JWKS_URL` | — | Exactly one must be set. The HS256 file holds the shared secret as text (≥ 32 bytes; a trailing newline is trimmed; a public key or certificate is refused). The public key file is a PEM `PUBLIC KEY`: Ed25519 verifies EdDSA only, RSA ≥ 2048 bits RS256 only. Keys are read once at start (rotate with a rolling deploy). `_JWKS_URL` is not built yet: exit 2. Tokens come as `Authorization: Bearer` or, for browsers, `?access_token=`; leeway 10s, longest lifetime 24h; a session is closed with 4401 when its token expires, unless the client handed over a new one in time. The verifier and that timer run on the node's clock (so `AETHER_CHAOS_CLOCK_SKEW` moves them too). |
| `AETHER_SECRETS_FILE`, `AETHER_SIGNING_KEYS_FILE`, `AETHER_SIGN_IN_REFRESH`, `AETHER_TOKEN_ADDR` | —, —, `1m`, `:9092` | With `AETHER_AUTH_MODE=secret`, and an error without it: the backends' secrets, the keys that sign tokens, how often both are read again (at most `4m`), and the address for backends. See [docs/sign-in.md](../../../docs/sign-in.md). |
| `AETHER_ALLOWED_ORIGINS` | `""` | Comma-separated browser origins, besides the node's own, that may open the WebSocket: `class.example.com`, `localhost:*`, `https://class.example.com` (path.Match on the Origin's host, or on scheme://host when the pattern has `://`). Empty: same-origin only. A request without an `Origin` (non-browser clients) is not origin-checked. A malformed pattern, one with a path, or one matching every origin (`*`, `*://*`) outside `-dev` exits 2. |
| `AETHER_CLIENT_ID_SECRET_FILE` | — | Cluster HMAC key, at least 32 bytes; a trailing newline is trimmed. Required unless auth is `dev`. |
| `AETHER_LEASE_TTL` | `6s` | Room lease lifetime, renewed every TTL/3. At least `3s` (`300ms` in dev), so the renew tick stays above one slow store write. |
| `AETHER_DRAIN_TIMEOUT` | `25s` | Must be less than `terminationGracePeriodSeconds`. |
| `AETHER_HEARTBEAT_INTERVAL` | `2s` | Membership heartbeat period. A registration that lapsed (a store outage longer than the TTL, a frozen process) is re-registered automatically, except while draining. If another process holds the node id (`membership.SupersededError` that `MayReclaim` refuses), the node touches nothing, stops serving and exits 1. |
| `AETHER_MEMBERSHIP_TTL` | 3× heartbeat | Must exceed the heartbeat interval. |
| `AETHER_VIEW_REFRESH` | `2s` (dev `500ms`) | Gateway fleet-view refresh. The drain waits 4× this (see step 4). |
| `AETHER_DRAIN_CLOSE_SPREAD` | `5s` (dev `1s`) | Window over which the drain spaces out client socket closes. |
| `AETHER_RPC_TIMEOUT` | `5s` | Deadline on each unary gateway→owner RPC (Commit, GetSnapshot, Broadcast), via `gateway.WithOwnerCallTimeout`; the owner sees it as `Connect-Timeout-Ms`. Streams are exempt. The default sits 1s under the 6s lease TTL, so a commit stuck on a frozen owner is Nacked UNAVAILABLE about when that owner's lease lapses; keep it below `AETHER_LEASE_TTL`. |
| `AETHER_MAX_ROOMS` | `0` | Per-node room cap. Must be `0` (unlimited) for now, or the node exits 2: until placement walks the ranking on a refusal (07-design-placement P6), a node at its cap refuses every room placed on it, and that room freezes instead of moving to the next node. |
| `AETHER_RPC_MAX_STREAMS` | `10000` | HTTP/2 concurrent streams per RPC connection. |
| `AETHER_PRESENCE_INTERVAL` | `30s` | Presence beat interval every `Joined` advertises (`presence_interval_seconds`). The owner declares a participant gone after 3 × its stated interval + 10 s without a beat. |
| `AETHER_PRESENCE_INTERVAL_MIN` / `_MAX` | `20s` / `120s` | The inclusive range a beat may state (`Presence.interval_seconds`). A beat outside it is refused `Nack{INVALID}`. Whole seconds; `min ≤ default ≤ max`, else the node exits 2. The 20 s floor covers browsers' once-a-minute hidden-tab timers (3 × 20 + 10 = 70 s). |
| `AETHER_LOG_LEVEL` / `AETHER_LOG_FORMAT` | `info` / `json` (dev `text`) | |

Seam that is not wired yet: `AETHER_JWT_JWKS_URL` is parsed and validated, but startup fails
with "not available in this build yet". The node never quietly falls back to something else.

### Running cost

The cost model is [docs/09-cost.md](../../../docs/09-cost.md) (PR #70): one basis (ap-south-1
prices, the class-hour workload, strongly consistent Tail reads at 1 RRU). The per-knob notes:

- `AETHER_LEASE_TTL` 6s / renew 2s: ≈ $230/mo in renewal writes at 1,000 classes once the runtime's
  per-room renewal loop lands ($138 at 10s, $92 at 15s; doc 09 §4 #3, §6). It buys a 6s freeze
  instead of 10–15s when an owner crashes. **Today** the runtime also claims per Subscribe stream on
  each idle 3s Tail tick and per Commit/Broadcast — measured 10 claims/s per room with 30 quiet
  watchers — about $5.4k/mo at 1,000 classes × 30 watchers (doc 09 §5 risk 1). That is runtime
  behaviour, fixed by the renewal loop and a coalesced Claim, not by this knob.
- `AETHER_HEARTBEAT_INTERVAL` 2s, `AETHER_VIEW_REFRESH` 2s: heartbeat + view ≈ $1.1 per node-month
  (doc 09 §3.1). A crashed node leaves every view within 6s.
- The Tail poll (3s, a runtime constant) is the largest read line today, once per subscriber per
  tick (doc 09 §5 risk 2). The fix is one shared log reader per (node, room), not a longer poll.

## Node id

Each start runs under its own id: the configured name, `-`, and 8 hex characters from
`crypto/rand`. coord treats a claim by a lease's current holder as a renew that keeps the fencing
token, so a process that came back under the same name inside the lease TTL (a container restart
keeps the pod's name and IP; a StatefulSet replacement keeps its name) would take over its
predecessor's rooms with the **same** token. If the predecessor was frozen rather than dead, it
would wake holding the token its successor writes with, and the log could not fence it (W16).
Under a fresh id the successor is just another node: it waits for the old lease to lapse and
claims with a higher token. `TestASecondProcessUnderTheSameNameCannotTakeALiveLease` checks this.

Restarts do not leak state. A lease row is per room, not per node, so it is taken over. A drained or
lapsed membership row is kept for the registry's retention (1h, `membership.DefaultRetention`) and
then deleted by the store's sweeper (DynamoDB's TTL deleter for the durable registry). Cost: one
extra row per start. Every view read scans the rows still waiting for the sweeper, about 150 B
each, so 25 of them add about 1 read unit per view read. DynamoDB's TTL deleter can lag behind the
TTL (AWS says "within a few days"), so a fleet of 30 nodes that deploys daily can carry around 60
stale rows: about +3 read units per view, ≲ $30/month at a 2s view refresh on 30 nodes. If that
matters, the durable registry can delete a drained row itself; a new start never reuses it.

## Drain (SIGTERM / SIGINT)

`Run` drains under a **fresh** context bounded by `AETHER_DRAIN_TIMEOUT`. It never uses the signal
context, which is already cancelled when the signal arrives; passing it would fail every lease
release (PR #51). The steps are:

1. `/readyz` → 503 at once, so the load balancer stops sending clients before any store call;
2. stop the membership loop: cancel the Heartbeat or Register in flight and wait for it (a
   Register that lands later deregisters itself, so it cannot put the node back);
3. `Deregister` the registration's epoch. If the registry refuses it because a later registration
   of this node's own (same address, a Register that landed after its call gave up) holds the id,
   deregister the epoch the refusal names; if the holder is at another address, leave it alone. The
   drain never Registers. Steps 2 and 3 are capped at 2s each and abandoned, not waited out, if the
   store does not answer — a wedged store costs the drain at most that;
4. wait 4 × `AETHER_VIEW_REFRESH`: a gateway keeps placing rooms on its last good fleet view for up
   to 3 refreshes after reading it (`gateway.ViewMaxAge`), and that read may have been in flight,
   for up to one more refresh, when the node deregistered;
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
the drain timed out, or on a second signal. If it is still there 2 s after `AETHER_DRAIN_TIMEOUT`, it
exits 1 without waiting for the rest.

## Chaos build (`-tags chaos`)

Test-only hooks for the real-services chaos suite. A default build compiles none of them; a test
checks that the default build ignores the env var and serves no `/chaos/*` endpoint.

- `AETHER_CHAOS_CLOCK_SKEW=<signed duration>` offsets every clock the node uses for lease and
  membership math, for example `-3s`. Timers are not offset, so a skewed node still sleeps and times
  out in real time.
- `GET`/`PUT /chaos/clock-skew?d=<duration>` on the admin listener reads or changes the skew while
  the node runs.

## Placement

The gateway places a room that has no live lease on the room's rendezvous primary among the live
fleet (07-design-placement, `gateway.WithPlacement`): every gateway with the same view picks the
same node, whichever node the room's first client reached. Placement only picks whom to ask; that
node's own claim decides, and a gateway that asked the wrong node re-resolves onto the winner. A
directory error never places a room: the gateway freezes instead (#51). Only Join, the relay and
Commit may place; a Broadcast lookup never does (07 §3.3).

- The fleet view is the membership table, read every `AETHER_VIEW_REFRESH` for the node's whole
  life, drain included.
- At start the node waits until it sees itself in that view before `Start` returns and `/readyz`
  turns 200 (at most 10s, or the membership TTL plus two refreshes if longer; past that it
  deregisters and exits 1). It is checked once: readiness does not follow the view afterwards,
  because a store blip drops every node from every view at once.
- An empty or stale view freezes new rooms rather than placing them here (07 §11).
- **For about 8 s after a node has crashed, its share of the new rooms cannot be opened** (the membership TTL plus
  one refresh). Placement asks only the first node of the ranking, and the dead one stays in it until then. The
  client is told UNAVAILABLE and tries again by itself. Classes that are running move to another node as soon as
  the lease has lapsed. Moving on to the next node of the ranking is still to come (07, P6).
