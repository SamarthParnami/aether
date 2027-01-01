"""Against the real aether-node: the shared sign-in cases, and the examples of the README.

It needs the binary: ``AETHER_NODE_BIN``. Without it these tests are skipped, except in CI.
"""

import asyncio
import json
import os
import re
import secrets
import socket
import subprocess
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from websockets.sync.client import connect as open_socket

from aether_rt import Aether, AetherError, AsyncAether

from .conftest import Connect, Enter, new_secret
from .test_tokens import CASES, asked

BINARY = os.environ.get("AETHER_NODE_BIN")
if not BINARY and os.environ.get("CI"):
    pytest.fail("set AETHER_NODE_BIN to the aether-node binary", pytrace=False)
pytestmark = pytest.mark.skipif(not BINARY, reason="AETHER_NODE_BIN is not set")

SHARED = json.loads(
    (Path(__file__).parents[3] / "testdata/signin/cases.json").read_text(encoding="utf-8")
)


def command(*args: str) -> str:
    assert BINARY
    return subprocess.run([BINARY, *args], check=True, capture_output=True, text=True).stdout


def entry_in(out: str) -> dict[str, Any]:
    """The commands print the entry on a line of its own."""
    line = next(line for line in out.splitlines() if line.strip().startswith("{"))
    entry: dict[str, Any] = json.loads(line)
    return entry


@dataclass
class Node:
    url: str  # for backends
    apps: str  # for apps
    secrets: dict[str, str]  # by their name in the shared cases


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        port: int = s.getsockname()[1]
        return port


@pytest.fixture(scope="session")
def node(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Node]:
    folder = tmp_path_factory.mktemp("node")
    made, entries = {"unknown": new_secret()}, []
    for name, limits in SHARED["secrets"].items():
        out = command(
            *("new-secret", "-backend", limits["backend"], "-roles", ",".join(limits["roles"])),
            *("-rooms", ",".join(limits["rooms"]), "-max-ttl", f"{limits['maxTtlSeconds']}s"),
        )
        made[name] = re.findall(r"aether_sk_\w+", out)[0]
        state = limits.get("state")
        if state != "removed":
            entries.append({**entry_in(out), "leaked": state == "leaked"})
    files = {
        "secrets.json": json.dumps({"secrets": entries}),
        "keys.json": json.dumps({"keys": [entry_in(command("new-signing-key"))]}),
        "client-id": secrets.token_hex(32),
    }
    for name, content in files.items():
        (folder / name).write_text(content, encoding="utf-8")
    apps, backends = free_port(), free_port()
    assert BINARY
    with (folder / "log").open("w") as log:
        process = subprocess.Popen(
            [BINARY],
            stderr=log,
            env={
                "AETHER_NODE_ID": "python",
                "AETHER_HTTP_ADDR": f"127.0.0.1:{apps}",
                "AETHER_TOKEN_ADDR": f"127.0.0.1:{backends}",
                "AETHER_RPC_ADDR": "127.0.0.1:0",
                "AETHER_METRICS_ADDR": "off",
                "AETHER_ADMIN_ADDR": "off",
                "AETHER_AUTH_MODE": "secret",
                "AETHER_SECRETS_FILE": str(folder / "secrets.json"),
                "AETHER_SIGNING_KEYS_FILE": str(folder / "keys.json"),
                "AETHER_CLIENT_ID_SECRET_FILE": str(folder / "client-id"),
            },
        )
    for _ in range(200):
        try:
            if httpx.get(f"http://127.0.0.1:{apps}/readyz").is_success:
                break
        except httpx.TransportError:
            time.sleep(0.05)
    else:
        pytest.fail((folder / "log").read_text(encoding="utf-8"))
    yield Node(f"http://127.0.0.1:{backends}", f"ws://127.0.0.1:{apps}/v1/ws", made)
    process.terminate()
    process.wait()


def opens_the_door(node: Node, token: str) -> None:
    with open_socket(node.apps, additional_headers={"Authorization": f"Bearer {token}"}) as ws:
        assert ws.ping().wait(5)


@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
async def test_shared_cases(node: Node, connect: Connect, case: dict[str, Any]) -> None:
    create = connect(node.url, node.secrets[case["secret"]])
    if case["code"] != "OK":
        with pytest.raises(AetherError) as caught:
            await create(**asked(case["ask"]))
        assert (caught.value.code, caught.value.retryable) == (case["code"], False)
        return
    answer = await create(**asked(case["ask"]))
    shortest, longest = case["lasts"]
    assert shortest <= answer["expiresInSeconds"] <= longest
    opens_the_door(node, answer["token"])


def example(name: str) -> str:
    """An example of the README, by what stands above it: ``<!-- runs: backend.py -->``."""
    readme = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
    found = re.search(rf"<!-- runs: {name} -->\n\n```python\n(.*?)```", readme, re.DOTALL)
    assert found
    return found[1]


@pytest.fixture
def run_example(node: Node, monkeypatch: pytest.MonkeyPatch) -> Callable[..., dict[str, Any]]:
    """Run an example of the README as it is, with what it leaves to the reader."""
    monkeypatch.setenv("AETHER_URL", node.url)
    monkeypatch.setenv("AETHER_SECRET", node.secrets["good"])

    def run(name: str, **world: object) -> dict[str, Any]:
        names = {"__name__": name.removesuffix(".py"), **world}
        exec(compile(example(name), name, "exec", dont_inherit=True), names)
        return names

    return run


async def test_the_backend_of_the_readme(
    node: Node, run_example: Callable[..., dict[str, Any]]
) -> None:
    async def require_user(request: Any) -> SimpleNamespace:
        name = request.cookies["user"]
        return SimpleNamespace(id=f"id-{name}", name=name, teaches=name == "Tara")

    async def require_member(user: Any, room_id: str) -> None:
        assert (user.name, room_id) == ("Tara", "maths-7b")

    app = run_example("backend.py", require_user=require_user, require_member=require_member)["app"]
    transport = httpx.ASGITransport(app)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=transport, base_url="http://school", cookies={"user": "Tara"}
        ) as browser,
    ):
        response = await browser.post("/aether-token", json={"roomId": "maths-7b"})
    assert response.status_code == 200, response.text
    assert set(response.json()) == {"token", "expiresInSeconds"}
    opens_the_door(node, response.json()["token"])


def test_the_plain_example_of_the_readme(
    run_example: Callable[..., dict[str, Any]], capsys: pytest.CaptureFixture[str]
) -> None:
    run_example("plain.py")
    assert 809 <= int(capsys.readouterr().out) <= 900


def next_seq(node: Node, room_id: str) -> int:
    """Write one more event into the room, and say which one it is in the room's log."""
    url, secret = node.url, node.secrets["admin"]
    own = httpx.post(f"{url}/v1/service-token", headers={"Authorization": f"Bearer {secret}"})
    call = {"roomId": room_id, "event": {"kvSet": {"key": "probe"}}}
    headers = {"Authorization": f"Bearer {own.json()['token']}"}
    seq: int = httpx.post(f"{url}/v1/commit", json=call, headers=headers).json()["roomSeq"]
    return seq


async def test_acts_in_a_room_and_a_repeat_counts_once(node: Node, enter: Enter) -> None:
    room_id = f"calls-{secrets.token_hex(4)}"  # one for each kind of client
    for _ in range(2):  # two copies of the backend
        room = enter(node.url, node.secrets["admin"])(room_id)
        for _ in range(3):
            await room.set_slide(deck_id="algebra-1", slide_index=1, idempotency_key="start")
    await room.set_muted("user-42", True)
    await room.set_hand("user-42", True)
    await room.set_value("title", "Brüche")
    await room.set_value("title", "Brüche")
    assert next_seq(node, room_id) == 6


async def test_mutes_a_whole_school_at_once(node: Node) -> None:
    room_id = f"school-{secrets.token_hex(4)}"
    async with AsyncAether(node.url, secret=node.secrets["admin"]) as aether:
        room = aether.room(room_id)
        await asyncio.gather(*(room.set_muted(f"user-{n}", True) for n in range(300)))
    assert next_seq(node, room_id) == 301


@pytest.mark.parametrize(
    ("secret", "room_id", "code"),
    [
        ("good", "maths-7b", "NOT_ALLOWED"),  # for students and tutors
        ("one-room-admin", "physics-101", "NOT_ALLOWED"),
        ("admin", "not a room", "INVALID_REQUEST"),
        ("removed", "maths-7b", "SECRET_REFUSED"),
        ("leaked", "maths-7b", "SECRET_REFUSED"),
    ],
)
async def test_calls_that_are_refused(
    node: Node, enter: Enter, secret: str, room_id: str, code: str
) -> None:
    with pytest.raises(AetherError) as caught:
        await enter(node.url, node.secrets[secret])(room_id).set_hand("user-42", False)
    assert (caught.value.code, caught.value.retryable) == (code, False)


def test_the_room_example_of_the_readme(
    node: Node, run_example: Callable[..., dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AETHER_SECRET", node.secrets["admin"])
    before = next_seq(node, "maths-7b")
    run_example("room.py", lesson_id=secrets.token_hex(4))
    assert next_seq(node, "maths-7b") == before + 6


def test_one_plain_client_for_many_threads(node: Node) -> None:
    from concurrent.futures import ThreadPoolExecutor

    with Aether(node.url, secret=node.secrets["good"]) as aether, ThreadPoolExecutor(16) as pool:
        tokens = pool.map(
            lambda n: aether.tokens.create(
                participant_id=f"user-{n}", role="student", rooms=["maths-7b"]
            )["token"],
            range(200),
        )
        assert len(set(tokens)) == 200
