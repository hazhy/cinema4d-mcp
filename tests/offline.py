"""Run the real socket plugin with a minimal in-memory document, no Maxon runtime."""

import asyncio
import os
import queue
import sys
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

from mcp import Client, StdioServerParameters, types

from tests.test_plugin import c4d, plugin


class Object:
    def __init__(self, index, sibling):
        self.index, self.sibling, self.position = index, sibling, None

    def GetTags(self):
        return []

    def GetUp(self):
        return None

    def GetMg(self):
        from types import SimpleNamespace

        v = SimpleNamespace(x=0, y=0, z=0)
        return SimpleNamespace(off=v, v1=v, v2=v, v3=v)

    def GetName(self):
        return f"Item {self.index}"

    def GetTypeName(self):
        return "Cube"

    def GetGUID(self):
        return self.index

    def GetNext(self):
        return self.sibling

    def GetDown(self):
        return None

    def GetType(self):
        return 1

    def SetRelPos(self, value):
        self.position = value


class Document:
    def __init__(self, count):
        self.first = None
        for i in reversed(range(count)):
            self.first = Object(i, self.first)

    def GetActiveObjects(self, flags):
        return []

    def GetFirstObject(self):
        return self.first

    def GetDocumentName(self):
        return "fixture"

    def GetMaterials(self):
        return []

    def GetFps(self):
        return 30

    def GetHDirty(self, flags):
        return 0

    def GetDirty(self, flags):
        return 0

    def GetTime(self):
        return self

    GetMinTime = GetMaxTime = GetTime

    def GetFrame(self, fps):
        return 0

    def StartUndo(self):
        pass

    def AddUndo(self, *args):
        pass

    def EndUndo(self):
        pass


@asynccontextmanager
async def fixture(count):
    doc = Document(count)
    ready = asyncio.Event()
    loop = asyncio.get_running_loop()
    server = plugin["C4DSocketServer"](queue.Queue(), port=0)

    submit = server.submit

    def observe(command, deadline):
        doc.client_name = command.get("client_name")
        return submit(command, deadline)

    server.submit = observe

    def notify(*args):
        loop.call_soon_threadsafe(server.pump)
        loop.call_soon_threadsafe(ready.set)

    c4d.documents.GetActiveDocument.return_value = doc
    c4d.Opolygon = 5
    c4d.SpecialEventAdd.side_effect = notify
    c4d.Vector.side_effect = lambda *xyz: xyz
    temp = tempfile.TemporaryDirectory()
    server.token_dir = Path(temp.name)
    server.start()
    try:
        await asyncio.wait_for(ready.wait(), 3)
        port = server.socket.getsockname()[1]
        doc.port = port
        params = StdioServerParameters(
            command=sys.executable,
            args=["main.py"],
            env={
                **os.environ,
                "C4D_TOKEN_DIR": temp.name,
                "C4D_HOST": "127.0.0.1",
                "C4D_PORT": str(port),
            },
        )
        async with Client(
            params,
            mode="2026-07-28",
            client_info=types.Implementation(name="claude-code", version="1"),
            raise_exceptions=True,
        ) as client:
            await client.call_tool("get_scene_info")
            yield client, doc
    finally:
        server.stop()
        await asyncio.to_thread(server.join, 2)
        c4d.SpecialEventAdd.side_effect = None
        temp.cleanup()
