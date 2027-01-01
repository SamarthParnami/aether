# Calls: write into a room without joining it

A backend often has one thing to say to a room: turn to this slide, mute everybody's microphone, set a value.
It does not need a connection for that. It asks for a token of its own once, and then sends each event as
one HTTP request.

This page is for a backend without [the server SDK](../packages/server/README.md). It needs
`AETHER_AUTH_MODE=secret`, and both addresses are on the listener for backends: see [Sign-in](sign-in.md).

## A token for the backend itself

```http
POST /v1/service-token
Authorization: Bearer aether_sk_...

{ "rooms": ["maths-7b"] }
```

```http
200 OK

{ "token": "eyJ...", "expiresInSeconds": 291 }
```

- It lasts 5 minutes, or less if the secret allows less. Use it again until shortly before its end.
- `rooms` has up to 50 room ids. `["*"]`, every room, takes a secret that may ask for the role `admin`.
- It has the highest role that the secret may ask for: `admin`, or else `tutor`. A secret for students only gets
  none.
- Its person is `service:` and the backend's name. No user can have such an id.

Refusals are those of [`POST /v1/token`](sign-in.md#ask-for-a-token).

## Write an event

```http
POST /v1/commit
Authorization: Bearer eyJ...

{
  "roomId": "maths-7b",
  "event": { "slideSet": { "deckId": "fractions", "slideIndex": 3 } },
  "idempotencyKey": "lesson-812-slide-3"
}
```

```http
200 OK

{ "repeated": false, "roomSeq": 42 }
```

The answer comes once the event is in the room's log: from then on nothing loses it, and everybody in the room
gets it. Nobody has to be in the room.

| field | |
|---|---|
| `roomId` | The room. The token has to open it. |
| `event` | One `EventBody` ([events.proto](../proto/aether/v1/events.proto)) as [Protobuf writes it in JSON](https://protobuf.dev/programming-guides/json/). What the role may not write in a connection, it may not write here either. |
| `idempotencyKey` | Optional, up to 256 bytes. See below. |

**Send a key, and you can send the call again.** If no answer comes, nobody knows if the event got in. With
the same key the room takes it once, whichever server gets the second one, also after a server has died. The
answer is then `{ "repeated": true }`, and nothing was written. Without a key every call counts.

- A key belongs to the backend and the room. Two backends, or two rooms, may use the same one.
- It goes by the key alone: the same key with another event is a repeat too.
- It is remembered for as long as the room has its log.

| status | `code` | |
|---|---|---|
| 400 | `INVALID_REQUEST` | This can never work: a field that Aether does not know, a wrong room id, an event over 64 KiB. |
| 401 | `TOKEN_REFUSED` | No token, or one that has ended, or whose secret has leaked. Get a new one. |
| 403 | `NOT_ALLOWED` | A user's token, a room that the token does not open, or an event that its role may not write. |
| 503 | `UNAVAILABLE` | Not now, for example while the room moves to another server. Send it again, with the same key. |

`aether_calls_total` counts them by backend and code. An answer can come without a code, as for tokens: then go by
the status.

Two calls that are on their way at the same time can get in either way round. Wait for the first answer if the
order matters. A backend that writes all the time is better off with a connection.
