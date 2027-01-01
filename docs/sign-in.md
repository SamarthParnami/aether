# Sign-in

An app connects to Aether with a short-lived token. The app's own backend gets that token: it checks the
user its own way, then asks Aether, and proves itself with a **secret**. The secret stays on the backend.

This page is for whoever runs Aether's servers, and for a backend that talks to them without one of the
server SDKs.

## Turn it on

A node makes and checks these tokens with `AETHER_AUTH_MODE=secret`. It needs two files, which every node
of a cluster shares:

| variable | default | |
|---|---|---|
| `AETHER_SECRETS_FILE` | required | [The list](#the-list) of the backends' secrets. |
| `AETHER_SIGNING_KEYS_FILE` | required | [The keys](#the-signing-keys) that sign the tokens. Keep this one secret. |
| `AETHER_SIGN_IN_REFRESH` | `1m` | How often a node reads both files again. At most `4m`. |
| `AETHER_TOKEN_ADDR` | `:9092` | The address for backends. `off` on a node that makes no tokens. |

A node uses either this or `AETHER_AUTH_MODE=jwt`, where backends sign the tokens themselves. Settings of
the other kind are an error.

**Keep the token address off the internet.** Only your backends call it, so it has a listener of its own,
apart from the one that apps connect to. It speaks plain HTTP, and the secret travels in a header: put
TLS in front of it wherever the network between the two is not your own.

At start, a file that is missing or has a mistake stops the node. Later it changes nothing: the node
goes on with what it read last, writes an error to its log, and `aether_sign_in_file_ok` drops to 0. Put an
alert on that, because until it is fixed a secret that you marked as leaked may still be in use.

## Ask for a token

```http
POST /v1/token
Authorization: Bearer aether_sk_...

{ "participantId": "user-42", "name": "Asha", "role": "student", "rooms": ["maths-7b"], "ttlSeconds": 3600 }
```

```http
200 OK

{ "token": "eyJ...", "expiresInSeconds": 3512 }
```

| field | |
|---|---|
| `participantId` | Who it is for: your own id of the user, up to 256 bytes. It may not start with `service:`. |
| `name` | Optional. What others see. |
| `role` | `student`, `tutor` or `admin`. |
| `rooms` | The ids of the rooms it opens, up to 50. An admin can have `["*"]`, every room. |
| `ttlSeconds` | Optional: how long it lasts, 10 or more. An hour if you leave it out, or less if the secret allows less. |

A token ends up to a tenth early, at random, so that a class that signed in together does not reconnect
together. `expiresInSeconds` is what is left of it.

Any other answer has a `code` that stays the same, and a `message` for people:

| status | `code` | |
|---|---|---|
| 400 | `INVALID_REQUEST` | This can never work. A field that Aether does not know counts too. |
| 401 | `SECRET_REFUSED` | No secret, or one that is unknown, removed or leaked. |
| 403 | `NOT_ALLOWED` | A role, a room or a length above the limits of this secret. |
| 503 | `UNAVAILABLE` | Not now. Ask again. |

## Make a secret

```bash
aether-node new-secret -backend lesson-service
```

It prints the secret, once, and its entry for the list. Put the secret in the settings of that backend
and the entry in the list. Nothing keeps the secret itself.

| flag | default | |
|---|---|---|
| `-backend` | required | The backend's name: lower-case letters, digits and `-`. |
| `-roles` | `student,tutor` | The roles it may ask for. Add `admin` only for a backend that needs it. |
| `-rooms` | `*` | The ids of the rooms it may open, separated by commas, or `*` for all. |
| `-max-ttl` | `1h` | The longest token it may ask for, 10 seconds to 24 hours. |

Each backend gets a secret of its own, so that one can be replaced without touching the others. A secret
starts with `aether_sk_` and ends in a checksum, so a scanner can find one that got into code.

## The list

A JSON file that every server reads. It holds a hash of each secret, so a stolen list lets nobody in.

```json
{
  "secrets": [
    {
      "id": "k3v9x2m7q1ab",
      "backend": "lesson-service",
      "sha256": "<64 hex digits>",
      "roles": ["student", "tutor"],
      "rooms": ["*"],
      "maxTtlSeconds": 3600
    }
  ]
}
```

- The `id` names the secret in tokens and metrics. It is not secret.
- A list with a mistake is refused as a whole, and so is a field that servers do not know: a misspelled
  `leaked` must not be passed over.

### Replace a secret

1. Make a second one for the same backend, and add its entry. Both work now.
2. Give the new secret to the backend.
3. Delete the old entry once nothing uses it: its `OK` count in `aether_tokens_total` stands still on
   every node. The tokens it asked for run out by themselves.

### A secret has leaked

Add `"leaked": true` to its entry. Within 5 minutes of the change reaching them, the servers refuse the
secret and every token it asked for, and close the connections opened with them (WebSocket close code
4401), spread over a minute. Their users are back as soon as the backend has a new secret.

**Keep the entry in the list for a day**, the longest that a token can last. A server that starts later
knows about the leak only from there.

## The signing keys

```bash
aether-node new-signing-key
```

It prints an entry for the key file, a JSON file like the list:

```json
{
  "keys": [
    { "kid": "m2q8w4e1r7ty", "privateKey": "<32 bytes in base64>", "signFrom": "2027-01-01T10:15:00Z" }
  ]
}
```

Every node checks tokens with each key in the file, and signs with the newest whose `signFrom` has come.
A first key signs at once.

### Change the key

1. Make a new key, and add its entry. Its `signFrom` is 15 minutes ahead, so every node knows the key
   before any of them uses it. They change over by themselves, and nobody is dropped.
2. A day after that, when the longest token of the old key has ended, delete the old entry.

If a key itself has leaked, delete it at once instead. Nodes refuse its tokens after the next refresh, but
connections that are already open stay until their token ends. To close those as well, restart the nodes.
