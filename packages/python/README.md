# aether-rt

Aether for your backend, on Python 3.11 or newer. It gets the tokens that sign your users in, and it can act in
a room, without joining it or while it stays there. Your backend has a secret, trades it for short-lived tokens, and the app never sees it.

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

## Act in a room

<!-- runs: room.py -->

```python
import os

from aether_rt import Aether

with Aether(os.environ["AETHER_URL"], secret=os.environ["AETHER_SECRET"]) as aether:
    room = aether.room("maths-7b")
    room.set_slide(deck_id="algebra-1", slide_index=0, idempotency_key=f"start-{lesson_id}")
    room.set_muted("user-42", True)
    room.set_hand("user-42", False)
    room.set_value("title", "Fractions")
    room.remove_participant("user-42")
```

With `AsyncAether` it is the same, and you `await` each. Each is one request. When it is done the room has it for
good: everybody in it sees it, and whoever joins later too. Nobody has to be there.

- **Your secret must allow the role `admin`**, and the room. One that may only sign in students and tutors
  cannot act in a room itself.
- **`idempotency_key`** makes a repeat count once: if a job runs again, or two copies of your backend do the same.
  Name what it is for. It goes by the key alone, for your backend and this room: the same key with another slide
  does nothing. Without a key every call counts.
- **After an error that is `retryable`** the call may have got through all the same. With a key you can simply make it
  again. The package's own second try never counts twice, with a key or without.
- **`remove_participant`** closes their connections at once, on every device, and the room refuses them from then on,
  whatever token they have, for as long as it exists. Their app gets a `RemovedError` and does not come back.
  `readmit_participant` lets them in again. Stop making tokens for them too, or they can still enter other rooms.
- Calls that are under way at the same time may arrive in either order. With `AsyncAether` start as many as you like:
  20 go out at a time into each room, and 50 in all. One that is still waiting after 10 seconds fails as
  `UNAVAILABLE`, so for more than about a thousand give each a key, and try those again.
- The package gets a token of its own for this, for 5 minutes, and uses it for every call.

## Stay in rooms

For a backend that wants to know what happens in a room, such as an assistant. It needs `AsyncAether`.

<!-- runs: live.py -->

```python
from aether_rt import AsyncAether, HandChanged


async def assist(aether: AsyncAether, room_id: str) -> None:
    async with aether.room(room_id).join() as live:
        await live.set_value("assistant", "listening")
        print(live.state().slide)  # how the room is now
        async for event in live.events():
            match event:
                case HandChanged(participant_id=who, raised=True):
                    print(who, "has a question")
```

Without `async with` it is `live = await aether.room(room_id).join()`, and `await live.leave()` in the end.

- **You get each event once, in order,** from your call of `events()` on, also those of a moment in which the
  connection was gone. What happened before is in `state()`. `seq` counts them, and `own` says that it was you. A few may
  be missing after a long time away, or if your loop is far too slow: then a `Reset` comes, and `state()` is right again.
- **The loop ends** when you leave, and raises an `AetherError` if Aether will not let you in any more.
- **It reconnects by itself,** and gets its next token in time. Meanwhile `live.status` is `waiting`, and what you write
  waits.
- **All rooms of one `AsyncAether` share one connection,** up to 1,000 of them. So make one, and join as many rooms as you
  need, each in a task of its own.
- **Writes are those from above,** in the order of your calls. Each counts once, so there is no `idempotency_key`.
- **Signals are left out:** where people point, and who is there. They are most of what happens in a room.
  If you need them, `join(signals=True)` and `async for signal in live.signals()`.
- **Nobody sees you** among the people in the room.
- `join()` tries for half a minute and then fails with `UNAVAILABLE`. Call it again if you still want in.

## When it fails

Every error is an `AetherError` with a `code` that stays the same, and `retryable`.

| `code` | `retryable` | What to do |
|---|---|---|
| `UNAVAILABLE` | yes | Aether cannot be reached, or cannot answer now. |
| `SECRET_REFUSED` | no | Aether does not know this secret, or no longer. Put the current one in the settings. |
| `NOT_ALLOWED` | no | Your secret may not ask for that role, room or length, or not be or act in that room. |
| `INVALID_REQUEST` | no | This can never work, such as an empty user id. The message says why. |
| `INVALID_OPTIONS` | no | The client got something it cannot use. |
| `UNEXPECTED_ANSWER` | no | Something answered that is not Aether. Look at `url`. |

`tokens.create` takes 4.5 seconds at most, with a second try. A call into a room can take longer, if it needs a new
token of its own first. After `close()` a client raises a `RuntimeError`.

**Answer your app with an error too**, such as the 503 above, and let its `getToken` throw. The app then goes on trying
by itself. Only for somebody who may not come in answer 403, and let `getToken` return `null`: the room then
closes for good. [The first page](https://github.com/SamarthParnami/aether/blob/main/docs/sdk.md) has both.

While Aether is down, every browser asks for a new token about 16 times a minute, and a phone on screen up to
60 times. The package tries a call a second time only while most calls succeed, so it does not add to that.
