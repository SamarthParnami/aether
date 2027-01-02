"""The real aether-node, as a process of its own.

It needs the binary: ``AETHER_NODE_BIN``. Without it these tests are skipped, except in CI.
"""

import json
import os
import re
import secrets
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from .conftest import new_secret

BINARY = os.environ.get("AETHER_NODE_BIN")
if not BINARY and os.environ.get("CI"):
    pytest.fail("set AETHER_NODE_BIN to the aether-node binary", pytrace=False)
needs_the_node = pytest.mark.skipif(not BINARY, reason="AETHER_NODE_BIN is not set")


def command(*args: str) -> str:
    assert BINARY
    return subprocess.run([BINARY, *args], check=True, capture_output=True, text=True).stdout


def entry_in(out: str) -> dict[str, Any]:
    """The commands print the entry on a line of its own."""
    line = next(line for line in out.splitlines() if line.strip().startswith("{"))
    entry: dict[str, Any] = json.loads(line)
    return entry


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        port: int = s.getsockname()[1]
        return port


class Node:
    """Its secrets, by name, and its limits for each, are made when it is."""

    def __init__(self, folder: Path, limits: dict[str, dict[str, Any]]) -> None:
        self.secrets, entries = {"unknown": new_secret()}, []
        for name, its in limits.items():
            out = command(
                *("new-secret", "-backend", its["backend"], "-roles", ",".join(its["roles"])),
                *("-rooms", ",".join(its["rooms"]), "-max-ttl", f"{its['maxTtlSeconds']}s"),
            )
            self.secrets[name] = re.findall(r"aether_sk_\w+", out)[0]
            state = its.get("state")
            if state != "removed":
                entries.append({**entry_in(out), "leaked": state == "leaked"})
        files = {
            "secrets.json": json.dumps({"secrets": entries}),
            "keys.json": json.dumps({"keys": [entry_in(command("new-signing-key"))]}),
            "client-id": secrets.token_hex(32),
        }
        for name, content in files.items():
            (folder / name).write_text(content, encoding="utf-8")
        self._folder = folder
        self._ports = free_port(), free_port()
        self.url = f"http://127.0.0.1:{self._ports[1]}"  # for backends
        self.apps = f"ws://127.0.0.1:{self._ports[0]}/v1/ws"  # for apps
        self.start()

    def start(self) -> None:
        """Start it, or start it again: everything that was in its rooms is gone then."""
        assert BINARY
        apps, backends = self._ports
        with (self._folder / "log").open("w") as log:
            self._process = subprocess.Popen(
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
                    "AETHER_SECRETS_FILE": str(self._folder / "secrets.json"),
                    "AETHER_SIGNING_KEYS_FILE": str(self._folder / "keys.json"),
                    "AETHER_CLIENT_ID_SECRET_FILE": str(self._folder / "client-id"),
                },
            )
        for _ in range(200):
            try:
                if httpx.get(f"http://127.0.0.1:{apps}/readyz").is_success:
                    return
            except httpx.TransportError:
                time.sleep(0.05)
        pytest.fail((self._folder / "log").read_text(encoding="utf-8"))

    def kill(self) -> None:
        self._process.kill()
        self._process.wait()
