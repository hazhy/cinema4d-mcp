"""A stdio process represents one editor. All editors share the plugin's queue."""

import asyncio
import json
import uuid
import os
from pathlib import Path

from .config import C4D_HOST, C4D_PORT

_revision = None
_lock = asyncio.Lock()


async def request(command):
    global _revision
    async with _lock:
        if C4D_HOST not in ("127.0.0.1", "localhost"):
            raise ValueError("Only local Cinema 4D is supported")
        directory = Path(
            os.getenv("C4D_TOKEN_DIR", Path.home() / ".config" / "cinema4d-mcp")
        )
        try:
            token = (directory / f"{C4D_PORT}.token").read_text()
        except FileNotFoundError:
            raise RuntimeError("Start the matching Cinema 4D plugin first") from None
        operation = uuid.uuid4().hex
        payload = dict(
            command,
            token=token,
            request_id=operation,
            revision=command.get("revision", _revision),
        )
        data = json.dumps(payload, allow_nan=False).encode() + b"\n"
        if len(data) > 4 << 20:
            raise ValueError("Request exceeds 4 MiB")
        async with asyncio.timeout(310):
            reader, writer = await asyncio.open_connection(
                C4D_HOST, C4D_PORT, limit=32 << 20
            )
            try:
                writer.write(data)
                await writer.drain()
                line = await reader.readline()
                if not line:
                    raise RuntimeError(
                        f"Lost connection during {operation}. Check scene before retry."
                    )
                reply = json.loads(line)
            finally:
                writer.close()
                await writer.wait_closed()
        if reply.get("request_id") != operation:
            raise RuntimeError("Incompatible Cinema 4D plugin or mismatched response")
        if reply.get("error") or reply.get("status") == "error":
            raise RuntimeError(
                reply.get("error") or reply.get("message", "Command failed")
            )
        _revision = reply["revision"]
        return reply
