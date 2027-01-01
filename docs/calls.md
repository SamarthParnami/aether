# Calls: write into a room without joining it

A backend often has one thing to say to a room: turn to this slide, mute this person, set a value.
It does not need a connection for that. It asks for a token of its own once, and then sends each event as
one HTTP request.

This page is for a backend without [the server SDK](../packages/server/README.md). It needs
`AETHER_AUTH_MODE=secret`, and both addresses are on the listener for backends: see [Sign-in](sign-in.md).

## A token for the backend itself

```http
POST /v1/service-token
Authorization: Bearer aether_sk_...
```

```http
200 OK

{ "token": "eyJ...", "expiresInSeconds": 291 }
```

- It is for an **admin in all the rooms of the secret**. So it takes a secret that may ask for that role
  (`aether-node new-secret -roles student,tutor,admin`). A backend that only signs in students and tutors cannot act in a
  room itself, and neither can one whose secret names more than 50 rooms.
- It lasts 5 minutes, or less if the secret allows less. Use it for every call, and ask for the next one about a
  minute before its end.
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
| `event` | One `EventBody` ([events.proto](../proto/aether/v1/events.proto)) as [Protobuf writes it in JSON](https://protobuf.dev/programming-guides/json/). An event that would change nothing, such as an empty `adminOverride`, is refused. |
| `idempotencyKey` | Optional, up to 256 bytes. See below. |

**Send a key, and you can send the call again.** If no answer comes, or a 503, nobody knows if the event got in. With
the same key the room takes it once, whichever server gets the second one, also after a server has died. The
answer is then `{ "repeated": true }`, and nothing was written. Without a key every call counts.

- A key belongs to the backend and the room. Two backends, or two rooms, may use the same one.
- It goes by the key alone: the same key with another event is a repeat too.
- The room remembers its last 1,000 calls, for as long as the servers have the same `AETHER_CLIENT_ID_SECRET_FILE`. So a
  repeat is safe for as long as anybody would wait for an answer, but a key cannot stand for "once and never again".
- It may not be empty: leave the field out if you have none.

## Stay in rooms

A backend that wants to know what happens connects to `GET /v1/ws` on the same listener, with the same token in the
`Authorization` header. It speaks the WebSocket protocol of the apps
([aether.proto](../proto/aether/v1/aether.proto)), and may join up to 1,000 rooms on one connection. Two fields of `Join` are
for it:

- `shared`: when one room ends, such as after its server was replaced, only that room gets an `Error`, with its `room_id`
  and a `reason`. Without it the whole connection is closed, as for an app.
- `without_signals`: no cursors and no presence, which are most of what happens in a room.

Each room has a queue of its own on the server, so one that is slow holds up no other. All writes of a connection count
up one `client_seq`, whatever room they go to.

## Remove somebody

```json
{ "roomId": "maths-7b", "event": { "removalSet": { "participantId": "user-42", "removed": true } } }
```

It is an event like any other, so it is in the room's log, and every server learns it from there. Each closes that
person's connections in the room as the event arrives (WebSocket close code 4403). From then on the room refuses
them, whatever token they bring, also after all servers were started again. Everything that they wrote stays.

- `"removed": false` lets them back in.
- It is for this room, and for as long as the room has its log. Stop making tokens for them as well, or they can
  still enter other rooms.
- A backend cannot be removed.
- Who was removed is part of the room's state, as the mutes are, so every app in the room can read those ids.
- During an update, servers that do not know the event yet do not act on it. Update all of them first.

## Refusals

| status | `code` | |
|---|---|---|
| 400 | `INVALID_REQUEST` | This can never work: a field that Aether does not know, a wrong room id, an event over 64 KiB. |
| 401 | `TOKEN_REFUSED` | No token, or one that has ended, or whose secret has leaked. Get a new one. |
| 403 | `NOT_ALLOWED` | A user's token, a room that the token does not open, or an event that an admin may not write. |
| 503 | `UNAVAILABLE` | Not now, for example while the room moves to another server. The event may be in the room all the same. Send it again, with the same key. |

`aether_calls_total` counts them by backend and code. An answer can come without a code, as for tokens: then go by
the status.

Two calls that are on their way at the same time can get in either way round. Wait for the first answer if the
order matters. A backend that writes all the time is better off with a connection.
