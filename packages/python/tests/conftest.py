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
from typing import Any, cast

import pytest

from aether_rt import Aether, AsyncAether, SignInToken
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
    """Stands in for Aether's token address. It gives its answers in turn, and repeats the last."""

    url: str = ""
    calls: list[Call] = field(default_factory=list)
    answers: list[Answer] = field(default_factory=list)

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


Create = Callable[..., Any]
Connect = Callable[..., Create]


@pytest.fixture(params=["AsyncAether", "Aether"])
async def connect(request: pytest.FixtureRequest) -> AsyncIterator[Connect]:
    """Make a client of either kind, and return its ``tokens.create`` to be awaited."""
    made: list[AsyncAether | Aether] = []

    def make(url: str, secret: str) -> Create:
        if request.param == "AsyncAether":
            client = AsyncAether(url, secret=secret)
            made.append(client)
            return client.tokens.create
        plain = Aether(url, secret=secret)
        made.append(plain)

        async def create(**ask: Any) -> SignInToken:
            return cast("SignInToken", await asyncio.to_thread(plain.tokens.create, **ask))

        return create

    yield make
    for client in made:
        if isinstance(client, AsyncAether):
            await client.aclose()
        else:
            client.close()
