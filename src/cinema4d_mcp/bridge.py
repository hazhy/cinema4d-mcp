"""A stdio process represents one editor. All editors share the plugin's queue."""

import asyncio
import json
import os
import uuid
from contextvars import ContextVar
from pathlib import Path

from mcp.server.mcpserver.exceptions import ToolError

from .config import C4D_HOST, C4D_PORT

_revision = None
_session_id = uuid.uuid4().hex
_lock = asyncio.Lock()
_client = ContextVar("client", default="MCP")


async def identify_client(ctx, call_next):
    # Display label only. Never use a client-supplied name as authorization.
    params = ctx.session.client_params
    info = getattr(params, "client_info", None)
    label = os.getenv("C4D_CLIENT_NAME") or getattr(info, "name", None) or "MCP"
    token = _client.set(" ".join(label.split())[:48])
    try:
        return await call_next(ctx)
    finally:
        _client.reset(token)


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
            raise ToolError("Start the matching Cinema 4D plugin first") from None
        operation = uuid.uuid4().hex
        payload = dict(
            command,
            token=token,
            client_name=_client.get(),
            session_id=_session_id,
            request_id=operation,
            studio_run=os.environ.get("C4D_STUDIO_RUN", ""),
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
                    raise ToolError(
                        f"Lost connection during {operation}. Check scene before retry."
                    )
                reply = json.loads(line)
            finally:
                writer.close()
                await writer.wait_closed()
        if reply.get("request_id") != operation:
            raise ToolError("Incompatible Cinema 4D plugin or mismatched response")
        if reply.get("error") or reply.get("status") == "error":
            raise ToolError(
                reply.get("error") or reply.get("message", "Command failed")
            )
        # Polling progress or moving the view must never bless a stale edit plan.
        if command["command"] not in (
            "studio_focus",
            "studio_changes",
            "get_selection",
            "scene_health",
            "diagnostic_view",
            "mesh_read",
            "material_audit",
            "scene_compare",
            "scene_checkpoint",
        ):
            _revision = reply["revision"]
        # Keep correlation IDs on the transport. They are not scene identifiers.
        reply.pop("request_id", None)
        if command["command"] == "studio_changes":
            for key in ("tasks", "has_more", "history_truncated"):
                if not reply.get(key) and (
                    key != "tasks" or not command.get("include_tasks")
                ):
                    reply.pop(key, None)
            reply.pop("revision", None)
        return reply
