"""Public MCP boundary tests with a deterministic stand-in for the renderer."""

import base64
import io
import unittest
from unittest.mock import AsyncMock

from mcp import Client
from mcp.server import MCPServer
from PIL import Image

from cinema4d_mcp.diagnostic_views import register


class DiagnosticViews(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        server = MCPServer(name="views")
        pixels = io.BytesIO()
        Image.new("RGB", (128, 64), "black").save(pixels, "PNG")
        self.render = AsyncMock(
            return_value={"image_base64": base64.b64encode(pixels.getvalue()).decode()}
        )
        register(server, self.render)
        self.server = server

    async def call(self, **args):
        async with Client(self.server, mode="2026-07-28") as client:
            return await client.call_tool(
                "diagnostic_view", {"width": 128, "height": 64, **args}
            )

    async def test_renders_named_camera_and_rejects_oversized_bitmap(self):
        args = {
            "camera": "Front",
            "mode": "wire",
            "width": 128,
            "height": 64,
            "frame": 2,
        }
        response = await self.call(**args)
        self.assertFalse(response.is_error, response.content)
        self.assertEqual(response.content[0].type, "image")
        self.render.assert_awaited_once_with({"command": "diagnostic_view", **args})
        error = await self.call(width=50000)
        self.assertTrue(error.is_error)
        self.assertEqual(self.render.await_count, 1)

    async def test_compare_reference_and_send_only_the_requested_detail(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as root:
            ref = Path(root) / "drawing.png"
            Image.new("RGB", (256, 128), "white").save(ref)
            args = {"reference": str(ref), "crop": [10, 12, 16, 18], "opacity": 0.5}
            response = await self.call(**args)
            self.assertFalse(response.is_error, response.content)
            img = Image.open(io.BytesIO(base64.b64decode(response.content[0].data)))
            self.assertEqual(img.size, (16, 18))
            self.assertIn(img.getpixel((0, 0))[0], (127, 128))
            summary = await self.call(**args, metrics_only=True)
            self.assertEqual(len(summary.content), 1)
            self.assertEqual(
                json.loads(summary.content[0].text)["mean_abs_rgb_0_255"], 255
            )
            for invalid in (
                {"crop": [110, 0, 20, 10]},
                {"reference": "/missing.png"},
                {"metrics_only": True},
            ):
                self.assertTrue((await self.call(**invalid)).is_error)
            self.assertEqual(self.render.await_count, 2)

    async def test_failed_render_leaves_source_untouched(self):
        from unittest.mock import MagicMock

        from c4d_plugin.diagnostic_views import handle

        api, server, scene = MagicMock(), MagicMock(), MagicMock()
        clone = scene.GetClone.return_value
        api.documents.RenderDocument.return_value = 3
        api.RENDERRESULT_OK = 0
        with self.assertRaisesRegex(RuntimeError, "Render failed"):
            handle(
                api,
                server,
                scene,
                {
                    "mode": "beauty",
                    "camera": "Front",
                    "frame": 11,
                    "width": 128,
                    "height": 64,
                },
            )
        self.assertEqual([call[0] for call in scene.method_calls], ["GetClone"])
        self.assertIs(api.documents.RenderDocument.call_args.args[0], clone)
        self.assertIs(server.find_object_by_name.call_args.args[0], clone)
        clone.GetRenderBaseDraw.return_value.SetSceneCamera.assert_called_once()

    async def test_bad_reference_returns_actionable_error_before_render(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as root:
            ref = Path(root) / "corrupt.png"
            ref.write_text("bad")
            response = await self.call(reference=str(ref))
            self.assertTrue(response.is_error)
            self.assertIn("PNG or JPEG", response.content[0].text)
            self.render.assert_not_awaited()

    async def test_wire_shows_the_mesh_of_a_perfect_sphere(self):
        from unittest.mock import MagicMock

        from c4d_plugin.diagnostic_views import handle

        api, server, scene = MagicMock(), MagicMock(), MagicMock()
        sphere = MagicMock()
        sphere.GetType.return_value = api.Osphere
        server._iter_scene_objects.return_value = [sphere]
        api.documents.RenderDocument.return_value = api.RENDERRESULT_OK
        output = api.storage.MemoryFileStruct.return_value
        output.GetData.return_value = (b"test", 4)
        api.bitmaps.BaseBitmap.return_value.Save.return_value = api.IMAGERESULT_OK
        handle(api, server, scene, {"mode": "wire"})
        sphere.__setitem__.assert_called_once_with(api.PRIM_SPHERE_PERFECT, False)

    async def test_original_camera_id_selects_the_right_duplicate_on_the_clone(self):
        from unittest.mock import MagicMock

        from c4d_plugin.diagnostic_views import handle

        api, server, scene = MagicMock(), MagicMock(), MagicMock()
        clone = scene.GetClone.return_value
        source, copy = [MagicMock(), MagicMock()], [MagicMock(), MagicMock()]
        for i, camera in enumerate(source + copy):
            camera.GetName.return_value = "Camera"
            camera.GetType.return_value = 5103
            camera.GetGUID.return_value = 101 + i
        server.find_object_by_name.side_effect = lambda doc, key, use_guid=False: (
            source[1] if doc is scene and key == "102" and use_guid else None
        )
        server._iter_scene_objects.side_effect = lambda root: (
            source if root is scene.GetFirstObject() else copy
        )
        api.documents.RenderDocument.return_value = 3
        api.RENDERRESULT_OK = 0
        cmd = {"camera": "id:102", "mode": "beauty"}
        with self.assertRaisesRegex(RuntimeError, "Render failed"):
            handle(api, server, scene, cmd)
        clone.GetRenderBaseDraw.return_value.SetSceneCamera.assert_called_once_with(
            copy[1]
        )
        copy[1].GetType.return_value = 12
        with self.assertRaisesRegex(ValueError, "clone"):
            handle(api, server, scene, cmd)
        copy[1].GetType.return_value = 5103
        copy[1].GetName.return_value = "Wrong camera"
        with self.assertRaisesRegex(ValueError, "clone"):
            handle(api, server, scene, cmd)
        api.documents.RenderDocument.assert_called_once()
