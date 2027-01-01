# Sign-in

An app connects to Aether with a short-lived token. The app's own backend gets that token: it checks the
user its own way, then asks Aether, and proves itself with a **secret**. The secret stays on the backend.

This page is for whoever runs Aether's servers. So far it covers the secrets, and no server reads the list
yet: the address that trades a secret for a token comes next. Until then the servers check tokens that a
backend signs itself
(`AETHER_AUTH_MODE=jwt`, see [the node's README](../go/cmd/aether-node/README.md)).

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

- The `id` names the secret in tokens, logs and metrics. It is not secret.
- Servers read it again every few minutes, within 5 at most.
- A list with any mistake is refused as a whole, and so is a field that servers do not know or that is
  there twice: a misspelled `leaked` must not be passed over. A running server then **goes on with the
  last good list and writes an error to its log**, so look there after each change.

### Replace a secret

1. Make a second one for the same backend, and add its entry beside the old one. Every secret has an entry
   and an `id` of its own.
2. Wait until every server has read the list: 5 minutes. Both secrets work now.
3. Give the new secret to the backend.
4. Delete the old entry. The tokens it asked for run out by themselves.

### A secret has leaked

Add `"leaked": true` to its entry. Within 5 minutes the servers refuse the secret and every token it asked
for, and close the connections opened with them (WebSocket close code 4401), spread over a minute.

Their users are back as soon as the backend has a new secret. If you can wait the few minutes, give it
one first, as above: then they are away for seconds only. Whoever has the old secret can use it until then.

**Keep the entry in the list for two days.** A token lasts a day at most, and a server that starts later
knows about the leak only from there.
