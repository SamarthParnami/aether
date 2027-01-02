"""The messages as Google's own Protobuf reads them from ``proto/``, to hold ours against."""

import subprocess
from functools import cache
from pathlib import Path
from typing import Any

from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory

ROOT = Path(__file__).parents[3]


@cache
def _pool() -> descriptor_pool.DescriptorPool:
    """Needs ``buf``, as everything here that is made from ``proto/``."""
    out = subprocess.run(
        ["buf", "build", "--as-file-descriptor-set", "-o", "-"],
        cwd=ROOT,
        check=True,
        capture_output=True,
    ).stdout
    pool = descriptor_pool.DescriptorPool()
    for file in descriptor_pb2.FileDescriptorSet.FromString(out).file:
        pool.Add(file)
    return pool


@cache
def theirs(name: str) -> Any:
    """Return the class of ``aether.v1.<name>``."""
    found = _pool().FindMessageTypeByName(f"aether.v1.{name}")
    return message_factory.GetMessageClass(found)


def to_bytes(name: str, json: dict[str, Any]) -> bytes:
    message = json_format.ParseDict(json, theirs(name)(), descriptor_pool=_pool())
    return bytes(message.SerializeToString())


def to_json(name: str, data: bytes) -> dict[str, Any]:
    message = theirs(name).FromString(data)
    return dict(json_format.MessageToDict(message, descriptor_pool=_pool()))
