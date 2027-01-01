import asyncio
import contextlib
import json
import random
import string
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from aether_rt import Aether, AsyncAether, AsyncRoom, AsyncTokens
from aether_rt._secret import checksum


def new_secret() -> str:
    """Made while the test runs, like every secret here: this repo is public."""
    body = "aether_sk_" + "".join(random.choices(string.ascii_letters + string.digits, k=43))
    return body + checksum(body)


@dataclass
class Call:
    method: str
    path: str
    authorization: str | None
    cookie: str | None
    body: Any


Answer = Callable[[BaseHTTPRequestHandler], None]


@dataclass
class FakeAether:
    """Stands in for Aether's address for backends.

    It gives its answers in turn, and repeats the last. Without any, it goes by the path: 200 and
    that, or 503.
    """

    url: str = ""
    calls: list[Call] = field(default_factory=list)
    answers: list[Answer] = field(default_factory=list)
    by_path: dict[str, object] = field(default_factory=dict)

    def says(
        self, status: int, body: object, headers: dict[str, str] | None = None
    ) -> "FakeAether":
        data = (body if isinstance(body, str) else json.dumps(body)).encode()

        def answer(handler: BaseHTTPRequestHandler) -> None:
            handler.send_response(status)
            for name, value in {"Content-Length": str(len(data)), **(headers or {})}.items():
                handler.send_header(name, value)
            handler.end_headers()
            handler.wfile.write(data)

        self.answers.append(answer)
        return self

    def says_raw(self, data: bytes) -> "FakeAether":
        def answer(handler: BaseHTTPRequestHandler) -> None:
            handler.connection.sendall(data)
            handler.close_connection = True

        self.answers.append(answer)
        return self

    def says_slowly(self, seconds: float) -> "FakeAether":
        """Answer a byte at a time, so that each read gets something in time."""

        def answer(handler: BaseHTTPRequestHandler) -> None:
            data = b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" + b" " * 1000
            until = time.monotonic() + seconds
            with contextlib.suppress(OSError):  # whoever asked has gone
                for byte in data:
                    handler.connection.sendall(bytes([byte]))
                    time.sleep(0.1)
                    if time.monotonic() > until:
                        break
            handler.close_connection = True

        self.answers.append(answer)
        return self

    def hangs_up(self) -> "FakeAether":
        self.answers.append(lambda handler: handler.connection.close())
        return self

    def never_answers(self) -> "FakeAether":
        self.answers.append(lambda _: time.sleep(3))
        return self


@pytest.fixture
def fake() -> Iterator[FakeAether]:
    it = FakeAether()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            it.calls.append(
                Call(
                    self.command,
                    self.path,
                    self.headers["Authorization"],
                    self.headers["Cookie"],
                    json.loads(body),
                )
            )
            if not it.answers:
                known = self.path in it.by_path
                it.says(200 if known else 503, it.by_path.get(self.path, {}))
                answer = it.answers.pop()
            else:
                answer = it.answers.pop(0) if len(it.answers) > 1 else it.answers[0]
            answer(self)
            if self.connection.fileno() == -1:
                self.close_connection = True

        def finish(self) -> None:
            if self.connection.fileno() != -1:
                super().finish()

        def log_message(self, *_: object) -> None: ...

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, *_: object) -> None: ...  # whoever hung up has its reasons

    server = Server(("127.0.0.1", 0), Handler)
    it.url = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    yield it
    server.shutdown()
    server.server_close()
    thread.join()


@pytest.fixture
def secret() -> str:
    return new_secret()


Client = AsyncAether | Aether
Create = Callable[..., Any]
Connect = Callable[..., Create]
Enter = Callable[[str, str], Callable[[str], Any]]


@pytest.fixture(params=["AsyncAether", "Aether"])
async def make(request: pytest.FixtureRequest) -> AsyncIterator[Callable[[str, str], Client]]:
    """Make clients of either kind, and close them in the end."""
    made: list[Client] = []

    def make(url: str, secret: str) -> Client:
        kind = AsyncAether if request.param == "AsyncAether" else Aether
        made.append(kind(url, secret=secret))
        return made[-1]

    yield make
    for client in made:
        if isinstance(client, AsyncAether):
            await client.aclose()
        else:
            client.close()


@pytest.fixture
def connect(make: Callable[[str, str], Client]) -> Connect:
    """Make a client of either kind, and return its ``tokens.create`` to be awaited."""
    return lambda url, secret: to_be_awaited(make(url, secret).tokens).create


@pytest.fixture
def enter(make: Callable[[str, str], Client]) -> Enter:
    """Make a client of either kind, and return its ``room``, whose calls are to be awaited."""

    def enter(url: str, secret: str) -> Callable[[str], Any]:
        client = make(url, secret)
        return lambda room_id: to_be_awaited(client.room(room_id))

    return enter


def to_be_awaited(thing: Any) -> Any:
    """Put each call of the plain client into a thread, so that one test does for both."""
    if isinstance(thing, AsyncTokens | AsyncRoom):
        return thing

    class InThreads:
        def __getattr__(self, name: str) -> Callable[..., Any]:
            return lambda *args, **kwargs: asyncio.to_thread(getattr(thing, name), *args, **kwargs)

    return InThreads()
