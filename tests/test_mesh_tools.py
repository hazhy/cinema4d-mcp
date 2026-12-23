"""Exercise geometry tools through MCP and the plugin's main-thread queue."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock

from mcp import Client
from mcp.server import MCPServer

from cinema4d_mcp.mesh_tools import register

QUAD = "v 0 0 0\nv 2 0 0\nv 2 1 0\nv 0 1 0\nf -4/2 -3/3 -2/4 -1/1\n"


class MeshTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / "panel.obj"
        self.path.write_text(QUAD)
        self.bridge = AsyncMock()
        server = MCPServer(name="Cinema4D")
        register(server, self.bridge)
        self.server = server

    async def call(self, name, params):
        async with Client(self.server, mode="2026-07-28") as client:
            return await client.call_tool(name, params)

    async def test_check_obj_without_opening_cinema(self):
        result = await self.call("mesh_check", {"file_path": str(self.path)})
        self.assertFalse(result.is_error, result.content)
        report = result.structured_content
        self.assertEqual(report["quads"], 1)
        self.assertEqual(report["triangles"], 0)
        self.assertEqual(report["size"], [2, 1, 0])
        self.assertEqual(report["boundary_edges"], 4)
        self.assertEqual(report["surface_area"], 2)
        self.bridge.assert_not_awaited()

    async def test_geometry_issues_and_corresponding_vertex_delta(self):
        ref = self.root / "reference.obj"
        ref.write_text(QUAD)
        self.path.write_text(QUAD.replace("v 2 1 0", "v 2 1 2"))
        result = await self.call(
            "mesh_check", {"file_path": str(self.path), "reference_path": str(ref)}
        )
        self.assertFalse(result.is_error, result.content)
        delta = result.structured_content["comparison"]
        self.assertEqual(delta["max_distance"], 2)
        self.assertEqual(delta["rms_distance"], 1)
        self.assertEqual(delta["worst_vertex"], 3)
        self.path.write_text(QUAD + "f 1 2 3\nf 1 2 3\nf 2 2 2\n")
        report = (
            await self.call(
                "mesh_check", {"file_path": str(self.path), "reference_path": str(ref)}
            )
        ).structured_content
        self.assertFalse(report["comparison"]["same_indexed_faces"])
        self.assertNotIn("rms_distance", report["comparison"])
        self.assertEqual(report["duplicate_faces"], 1)
        self.assertEqual(report["degenerate_faces"], 1)
        self.assertGreater(report["nonmanifold_edges"], 0)

    async def test_export_preserves_quad_without_overwriting_existing_file(self):
        self.bridge.return_value = {
            "points": [[0, 0, 0], [2, 0, 0], [2, 1, 0], [0, 1, 0]],
            "faces": [[0, 1, 2, 3]],
            "revision": "r",
        }
        output = self.root / "export.obj"
        report = await self.call(
            "mesh_export", {"object_id": "42", "file_path": str(output)}
        )
        self.assertFalse(report.is_error, report.content)
        self.assertIn("f 1 2 3 4", output.read_text())
        self.assertNotIn("points", report.structured_content)
        check = await self.call(
            "mesh_check", {"object_id": "42", "reference_path": str(output)}
        )
        self.assertEqual(check.structured_content["comparison"]["max_distance"], 0)
        existing = await self.call(
            "mesh_export", {"object_id": "42", "file_path": str(self.path)}
        )
        self.assertTrue(existing.is_error)
        self.assertEqual(self.path.read_text(), QUAD)

    async def test_import_rejects_bad_geometry_before_native_work(self):
        for bad in (
            "v inf 0 0",
            "f 0 2 3",
            "f 1 3 8",
            "f 1 2 3 4 1",
            "f 1 2 2",
            "f 4 3 2 1",
        ):
            self.path.write_text(QUAD + bad + "\n")
            result = await self.call("mesh_import", {"file_path": str(self.path)})
            self.assertTrue(result.is_error, bad)
        self.bridge.assert_not_awaited()
        self.path.write_text(QUAD)
        self.bridge.return_value = {"object": {"guid": "42"}, "revision": "new"}
        result = await self.call("mesh_import", {"file_path": str(self.path)})
        self.assertFalse(result.is_error, result.content)
        self.assertEqual(result.structured_content["object"]["guid"], "42")
        self.assertEqual(result.structured_content["quads"], 1)

    async def test_native_import_undo_and_world_space_quad(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch

        from tests.offline import c4d, fixture

        def vector(x, y, z):
            return SimpleNamespace(x=x, y=y, z=z)

        def face(a, b, c, d):
            return SimpleNamespace(a=a, b=b, c=c, d=d)

        class Offset:
            def Mul(self, v):
                return vector(v.x + 1, v.y, v.z)

        mesh = Mock()
        mesh.GetGUID.return_value = 10
        mesh.GetDown.return_value = mesh.GetNext.return_value = None
        mesh.GetName.return_value = "Panel"
        mesh.GetPointCount.return_value = 4
        mesh.GetPolygonCount.return_value = 1
        mesh.GetAllPoints.side_effect = lambda: mesh.SetAllPoints.call_args.args[0]
        mesh.GetAllPolygons.side_effect = lambda: [mesh.SetPolygon.call_args.args[1]]
        mesh.GetMg.return_value = Offset()
        async with fixture(0) as (client, doc):
            doc.StartUndo = Mock(return_value=True)
            doc.InsertObject = Mock(side_effect=lambda obj: setattr(doc, "first", obj))
            doc.AddUndo = Mock(return_value=True)
            doc.EndUndo = Mock()
            with patch.multiple(
                c4d, Vector=vector, CPolygon=face, PolygonObject=Mock(return_value=mesh)
            ):
                result = await client.call_tool(
                    "mesh_import", {"file_path": str(self.path)}
                )
                self.assertFalse(result.is_error, result.content)
                doc.InsertObject.assert_called_once_with(mesh)
                doc.AddUndo.assert_called_once_with(c4d.UNDOTYPE_NEWOBJ, mesh)
                doc.EndUndo.assert_called_once()
                check = await client.call_tool(
                    "mesh_check", {"object_id": "10", "reference_path": str(self.path)}
                )
                self.assertFalse(check.is_error, check.content)
                self.assertEqual(
                    check.structured_content["comparison"]["rms_distance"], 1
                )
                self.assertEqual(
                    result.structured_content["revision"],
                    check.structured_content["revision"],
                )
                doc.StartUndo.assert_called_once()

    async def test_reject_crossed_panel_and_preserve_concave_panel(self):
        self.path.write_text("v 0 0 0\nv 1 1 0\nv 0 1 0\nv 1 0 0\nf 1 2 3 4\n")
        args = {"file_path": str(self.path)}
        report = (await self.call("mesh_check", args)).structured_content
        self.assertEqual(report["crossed_or_folded_quads"], 1)
        self.assertEqual(report["crossed_face_examples"], [1])
        self.assertTrue((await self.call("mesh_import", args)).is_error)
        self.bridge.assert_not_awaited()
        self.path.write_text("v 0 0 0\nv 0.25 0.5 0\nv 1 1 0\nv 0 1 0\nf 1 2 3 4\n")
        report = (await self.call("mesh_check", args)).structured_content
        self.assertEqual(report["crossed_or_folded_quads"], 0)
        self.assertAlmostEqual(report["surface_area"], 0.375)

    async def test_winding_and_boundary_counts_ignore_collapsed_faces(self):
        self.path.write_text(QUAD + "v 3 0 0\nv 3 1 0\nf 2 3 6 5\nf 2 2 2\n")
        report = (
            await self.call("mesh_check", {"file_path": str(self.path)})
        ).structured_content
        self.assertEqual(report["boundary_edges"], 6)
        self.assertEqual(report["winding_conflicts"], 1)
        self.assertEqual(report["nonmanifold_edges"], 0)

    async def test_world_sections(self):
        self.bridge.return_value = {
            "revision": "r",
            "points": [[0, 0, 0], [2, 0, 1], [2, 2, 1], [0, 1, 0]],
            "faces": [[0, 1, 2, 3]],
        }
        r = await self.call(
            "mesh_sections", {"object_id": "1", "axis": "x", "stations": [0, 1, 3]}
        )
        self.assertEqual(
            r.structured_content["sections"],
            [[0, 0, 1, 0, 0], [1, 0, 1.5, 0.5, 0.5], [3, None, None, None, None]],
        )

    async def test_cached_mesh_revalidates_before_reusing_geometry(self):
        data = {
            "revision": "a",
            "mesh_key": "a:4",
            "points": [[0, 0, 0], [1, 0, 0], [0, 1, 0]],
            "faces": [[0, 1, 2]],
        }
        self.bridge.side_effect = [
            data,
            {"unchanged": True, "revision": "a"},
            dict(
                data,
                revision="b",
                mesh_key="b:5",
                points=[[0, 0, 0], [5, 0, 0], [0, 1, 0]],
            ),
        ]
        await self.call("mesh_check", {"object_id": "42"})
        second = await self.call(
            "mesh_sections", {"object_id": "42", "axis": "x", "stations": [0]}
        )
        self.assertFalse(second.is_error)
        self.assertEqual(self.bridge.call_args.args[0]["if_unchanged"], "a:4")
        changed = await self.call("mesh_check", {"object_id": "42"})
        self.assertEqual(changed.structured_content["size"][0], 5)
