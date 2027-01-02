# Sign-in

An app connects to Aether with a short-lived token. The app's own backend gets that token: it checks the
user its own way, then asks Aether, and proves itself with a **secret**. The secret stays on the backend.

This page is for whoever runs Aether's servers, and for a backend that talks to them without
[the server SDK](../packages/server/README.md).

## Turn it on

A node makes and checks these tokens with `AETHER_AUTH_MODE=secret`. It needs two files, which every node
of a cluster shares:

| variable | default | |
|---|---|---|
| `AETHER_SECRETS_FILE` | required | [The list](#the-list) of the backends' secrets. |
| `AETHER_SIGNING_KEYS_FILE` | required | [The keys](#the-signing-keys) that sign the tokens. Keep this one secret. |
| `AETHER_SIGN_IN_REFRESH` | `1m` | How often a node reads both files again. At most `4m`. |
| `AETHER_TOKEN_ADDR` | `:9092` | The address for backends: tokens, [calls](calls.md), and live rooms. `off` on a node that takes neither. |

A node uses either this or `AETHER_AUTH_MODE=jwt`, where backends sign the tokens themselves. Settings of
the other kind are an error. Nodes of one kind refuse the tokens of the other, so change a cluster over
when no class is running.

The nodes' clocks have to agree within 10 seconds: a token from a node that is further ahead is refused by
the others until then.

**Keep the token address off the internet.** Only your backends call it, so it has a listener of its own,
apart from the one that apps connect to. It speaks plain HTTP, and the secret travels in a header: put
TLS in front of it wherever the network between the two is not your own.

### Let your web app in

A browser says which page a connection comes from, and a node only takes it from a page on its own address.
Name every other one in `AETHER_ALLOWED_ORIGINS`, separated by commas:

```bash
AETHER_ALLOWED_ORIGINS=https://class.example.com,localhost:*
```

Without it the page stays at "Connecting…", and the browser does not say why. Phone apps and backends are
not asked.

### The two files

At start, a file that is missing or has a mistake stops the node. Later it changes nothing: the node
goes on with what it read last, writes an error to its log, and `aether_sign_in_file_ok` drops to 0. Put an
alert on that, because until it is fixed a secret that you marked as leaked may still be in use.

## Ask for a token

```http
POST /v1/token
Authorization: Bearer aether_sk_...

{ "participantId": "user-42", "name": "Asha", "role": "student", "rooms": ["maths-7b"], "ttlSeconds": 900 }
```

```http
200 OK

{ "token": "eyJ...", "expiresInSeconds": 871 }
```

| field | |
|---|---|
| `participantId` | Who it is for: your own id of the user, up to 256 bytes, without hidden characters. It may not start with `service:`. |
| `name` | Optional. What others see. |
| `role` | `student`, `tutor` or `admin`. |
| `rooms` | The ids of the rooms it opens, up to 50, or fewer if they are long. An admin can have `["*"]`, every room. |
| `ttlSeconds` | Optional: how long it lasts, a whole number from 10 up (`900`, not `900.0`). A quarter of an hour if you leave it out, or less if the secret allows less. |

A token ends up to a tenth early, at random, so that a class that signed in together does not come back
together. `expiresInSeconds` is what is left of it.

**An app that stays gets a new token before the old one ends**, and hands it over on the connection it has, so
nobody is dropped. The SDKs do that by themselves. Without one, send a `Refresh`
([aether.proto](../proto/aether/v1/aether.proto)). The new token has to be for the same person and let them
into every room that they are in. From then on its role and rooms count. One that is refused changes
nothing: the old one stays good until its end. Then the connection closes with code 4401, and the app signs in
again. `aether_token_refreshes_total` counts them by result.

A refusal has a `code` that stays the same, and a `message` for people:

| status | `code` | |
|---|---|---|
| 400 | `INVALID_REQUEST` | This can never work. A field that Aether does not know counts too. |
| 401 | `SECRET_REFUSED` | No secret, or one that is unknown, removed or leaked. |
| 403 | `NOT_ALLOWED` | A role, a room or a length above the limits of this secret. |
| 503 | `UNAVAILABLE` | Not now. Ask again. |

To write into a room itself, a backend asks for a token of its own: see [Calls](calls.md).

There may be new codes one day, and an answer can come without one: for a wrong path or method, or from
something in between. Then go by the status.

## Make a secret

```bash
aether-node new-secret -backend lesson-service
```

It prints the secret, once, and its entry for the list. Put the secret in the settings of that backend
and the entry in the list. Nothing keeps the secret itself. Run it on your own machine: a job in a
cluster would leave the secret in the cluster's logs.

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
- Nodes read it again every `AETHER_SIGN_IN_REFRESH`: every minute, unless you change it.
- A list with any mistake is refused as a whole, and so is a field that servers do not know or that is
  there twice: a misspelled `leaked` must not be passed over. A running node then **goes on with the last
  good list**, as above, so look at its log after each change: it says when the new one is in use.

- New limits in an entry count for the tokens asked for from then on.

### Replace a secret

1. Make a second one for the same backend, and add its entry beside the old one. Every secret has an entry
   and an `id` of its own.
2. Wait until every server has read the list: 5 minutes. Both secrets work now.
3. Give the new secret to the backend.
4. Delete the old entry once nothing uses it: its `OK` count in `aether_tokens_total` stands still on every
   node. The tokens it asked for run out by themselves.

### A secret has leaked

Add `"leaked": true` to its entry. Within 5 minutes the servers refuse the secret and every token it asked
for, and close the connections opened with them (WebSocket close code 4401), spread over a minute.

Their users are back as soon as the backend has a new secret. If you can wait the few minutes, give it
one first, as above: then they are away for seconds only. Whoever has the old secret can use it until then.

**Keep the entry in the list for two days.** A token lasts a day at most, and a server that starts later
knows about the leak only from there.

## The signing keys

```bash
aether-node new-signing-key
```

Run this one on your own machine too: whoever has the key can sign anybody in. It prints an entry for the
key file, a JSON file like the list:

```json
{
  "keys": [
    { "kid": "m2q8w4e1r7ty", "privateKey": "<32 bytes in base64>", "signFrom": "2027-01-01T10:15:00Z" }
  ]
}
```

Every node checks tokens with each key in the file, and signs with the newest whose `signFrom` has come.
An only key signs at once.

### Change the key

1. Make a new key, and add its entry beside the old one. Its `signFrom` is 15 minutes ahead. By then
   every node knows the key, they all change over by themselves, and nobody is dropped. If the file
   reaches them later than that, they wait for five refreshes before they sign with it.
2. Two days later, when every token of the old key has ended, delete the old entry.

Do not start or restart nodes in the first minutes after you changed the file: a node that starts cannot
tell that a key is new.

### A key has leaked

Put a new key **in the place of** the leaked one, in one change: a file without any key is refused, and
then the leaked one stays in use. After the next refresh the nodes refuse every token of the old key, and
sign with the new one.

Everybody then needs a new token when they next connect. For a minute, nodes that have read the file and
nodes that have not refuse each other's tokens, and the apps try again. Connections that are already open
stay until their token ends. To close those too, restart the nodes.
