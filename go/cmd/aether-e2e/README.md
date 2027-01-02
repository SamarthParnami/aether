# aether-e2e: a test server

**Not for production.** It gives a token for any name and role to anyone who asks, so it only listens
on loopback addresses and refuses any other.

It exists for the browser tests in `apps/web/e2e` and for the local demo. Both need a server that
keeps its rooms across `kill -9`, checks signed tokens, and starts without Docker, Java or AWS. It
runs the real gateway, owner, JWT check and classroom policy in one process. Only the storage is its
own: one fsynced journal per room.

```bash
cd go && go run ./cmd/aether-e2e -addr 127.0.0.1:8080 -data ../.dev/e2e
```

| Endpoint | |
|---|---|
| `/v1/ws?access_token=…` | the client WebSocket |
| `POST /v1/dev/mint` | `{sub, name, role, rooms, ttl_seconds}` → `{token, expires_at}` |
| `GET /v1/dev/log?room=…` | `{events}`: every event the room was ever given, as Protobuf in base64, also those it has dropped since |
| `GET /healthz` | 200 once it serves |

One server per data directory: a second one refuses to start. Delete the directory to start over; the
key that signs tokens lives there too. A record that a kill cut short is dropped. Any other damage
stops the start, because it may be an event that clients were told is safe.

**Delete this command** once `aether-node` has a durable store and JWT sign-in that run locally.
