"""Run the real socket plugin with a minimal in-memory document, no Maxon runtime."""

import asyncio
import os
import queue
import tempfile
from pathlib import Path
import sys
from contextlib import asynccontextmanager

from mcp import Client, StdioServerParameters
from tests.test_plugin import plugin, c4d


class Object:
    def __init__(self, index, sibling):
        self.index, self.sibling, self.position = index, sibling, None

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

    def GetFirstObject(self):
        return self.first

    def GetDocumentName(self):
        return "fixture"

    def GetMaterials(self):
        return []

    def GetFps(self):
        return 30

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
        async with Client(params, mode="2026-07-28", raise_exceptions=True) as client:
            await client.call_tool("get_scene_info")
            yield client, doc
    finally:
        server.stop()
        await asyncio.to_thread(server.join, 2)
        c4d.SpecialEventAdd.side_effect = None
        temp.cleanup()
