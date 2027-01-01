# aether-rt

Aether for your backend, on Python 3.11 or newer. For now it does one thing: it gets the tokens that sign
your users in. Your backend has a secret, trades it for short-lived tokens, and the app never sees it.

```bash
pip install aether-rt
```

<!-- runs: backend.py -->

```python
import logging
import os
from contextlib import asynccontextmanager

from aether_rt import AetherError, AsyncAether, SignInToken
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

# Once, when your server starts.
aether = AsyncAether(os.environ["AETHER_URL"], secret=os.environ["AETHER_SECRET"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with aether:
        yield


app = FastAPI(lifespan=lifespan)


class Join(BaseModel):
    roomId: str


@app.post("/aether-token")
async def aether_token(join: Join, request: Request) -> SignInToken:
    user = await require_user(request)  # yours: who is signed in, and
    await require_member(user, join.roomId)  # are they in this class? If not, both answer 403
    try:
        return await aether.tokens.create(
            participant_id=user.id,
            name=user.name,
            role="tutor" if user.teaches else "student",
            rooms=[join.roomId],
        )
    except AetherError as err:
        logging.exception("no token for Aether")  # FastAPI does not log what is behind a 503
        raise HTTPException(503) from err  # the app asks again by itself
```

The answer is a dict with `token` and `expiresInSeconds`, just what the app's `getToken` takes, so your
endpoint returns it as it is. [The first page](https://github.com/SamarthParnami/aether/blob/main/docs/sdk.md) shows the app.

`AsyncAether` belongs to one event loop. Without asyncio, or where each request has a loop of its own (Flask, or
Django under WSGI), take the plain class, which many threads can share:

<!-- runs: plain.py -->

```python
import os

from aether_rt import Aether

with Aether(os.environ["AETHER_URL"], secret=os.environ["AETHER_SECRET"]) as aether:
    token = aether.tokens.create(participant_id="user-42", role="student", rooms=["maths-7b"])
    print(token["expiresInSeconds"])
```

- **`url`** is the address where Aether answers backends. It is not the one that apps connect to, and
  should not be on the internet.
- **`secret`** comes from whoever runs Aether ([how to make one](https://github.com/SamarthParnami/aether/blob/main/docs/sign-in.md)). A secret that is
  missing or mistyped stops your server at the start, not at the first user.
- **`role`** is `student`, `tutor` or `admin`. Your secret limits the roles, the rooms and the length you may
  ask for.
- **`ttl`**, a `timedelta` of whole seconds, is how long the token lasts: 15 minutes if you leave it out. The app
  gets the next one in time and stays connected, so this is how soon somebody is out whom you stop signing in.
  Each token ends up to a tenth early, at random, so that a class does not ask all at once.

**Keep it on the server.** Whoever has the secret can sign in as anybody. The errors and objects of this
package never show it when they are printed, and it goes to no proxy that the environment names. At level
`DEBUG`, though, `httpcore` logs an answer that is not
HTTP as it came, and a wrong `url` can lead to something that sends back what it got.

## When it fails

Every error is an `AetherError` with a `code` that stays the same, and `retryable`.

| `code` | `retryable` | What to do |
|---|---|---|
| `UNAVAILABLE` | yes | Aether cannot be reached, or cannot answer now. |
| `SECRET_REFUSED` | no | Aether does not know this secret, or no longer. Put the current one in the settings. |
| `NOT_ALLOWED` | no | Your secret may not ask for that role, room or length. |
| `INVALID_REQUEST` | no | This can never work, such as an empty user id. The message says why. |
| `INVALID_OPTIONS` | no | The client got something it cannot use. |
| `UNEXPECTED_ANSWER` | no | Something answered that is not Aether. Look at `url`. |

Each call takes 4.5 seconds at most, with a second try. After `close()` a client raises a `RuntimeError`.

**Answer your app with an error too**, such as the 503 above, and let its `getToken` throw. The app then goes on trying
by itself. Only for somebody who may not come in answer 403, and let `getToken` return `null`: the room then
closes for good. [The first page](https://github.com/SamarthParnami/aether/blob/main/docs/sdk.md) has both.

While Aether is down, every browser asks for a new token about 16 times a minute, and a phone on screen up to
60 times. The package tries a call a second time only while most calls succeed, so it does not add to that.
