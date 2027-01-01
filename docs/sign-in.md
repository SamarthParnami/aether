# Sign-in

An app connects to Aether with a short-lived token. The app's own backend gets that token: it checks the
user its own way, then asks Aether, and proves itself with a **secret**. The secret stays on the backend.

This page is for whoever runs Aether's servers. So far it covers the secrets. The address that trades a
secret for a token comes next; until then the servers check tokens that a backend signs itself
(`AETHER_AUTH_MODE=jwt`, see [the node's README](../go/cmd/aether-node/README.md)).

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

- The `id` names the secret in tokens, logs and metrics. It is not secret.
- A list with a mistake is refused as a whole, and so is a field that servers do not know: a misspelled
  `leaked` must not be passed over.

### Replace a secret

1. Make a second one for the same backend, and add its entry. Both work now.
2. Give the new secret to the backend.
3. Delete the old entry. The tokens it asked for run out by themselves.

### A secret has leaked

Add `"leaked": true` to its entry. The servers refuse the secret and every token it asked for, and close
the connections opened with them (WebSocket close code 4401), spread over a minute. Their users are back
as soon as the backend has a new secret.

**Keep the entry in the list for a day**, the longest that a token can last. A server that starts later
knows about the leak only from there.
