import queue
import runpy
import sys
import time
import unittest
from unittest.mock import Mock, patch

c4d = Mock()
c4d.gui.GeDialog = c4d.plugins.CommandData = object
c4d.GetC4DVersion.return_value = 2024200
with patch.dict(sys.modules, c4d=c4d):
    plugin = runpy.run_path("c4d_plugin/mcp_server_plugin.pyp")


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.server = plugin["C4DSocketServer"](queue.Queue(), port=0)
        self.server.running = True
        self.doc = Mock()
        c4d.documents.GetActiveDocument.return_value = self.doc
        self.doc.GetDirty.return_value = 0

    def test_expired_or_cancelled_never_runs(self):
        for deadline in (0, time.monotonic() + 10):
            job = self.server.submit({"command": "get_scene_info"}, deadline)
            if deadline:
                job.cancel()
            self.server.pump()
            self.assertTrue(job.done())
            self.doc.GetFirstObject.assert_not_called()

    def call(self, **data):
        job = self.server.submit(data, time.monotonic() + 5)
        self.server.pump()
        return job.result(timeout=1)

    def test_two_editors_cannot_commit_the_same_revision(self):
        self.doc.GetFirstObject.return_value = None
        self.doc.GetMaterials.return_value = []
        version = self.call(command="get_scene_info")["revision"]
        self.obj = Mock()
        self.obj.GetGUID.return_value = 17
        self.obj.GetDown.return_value = self.obj.GetNext.return_value = None
        self.doc.GetFirstObject.return_value = self.obj
        edit = {
            "command": "batch_transform",
            "revision": version,
            "updates": [{"id": "17", "position": [1, 2, 3]}],
        }
        self.assertEqual(self.call(**edit)["updated"], 1)
        self.assertIn("conflict", self.call(**edit)["error"])
        self.obj.SetRelPos.assert_called_once()
        self.doc.EndUndo.assert_called_once()

    def test_script_returns_output_without_dumping_locals(self):
        self.doc.GetFirstObject.return_value = None
        self.doc.GetMaterials.return_value = []
        version = self.call(command="get_scene_info")["revision"]
        result = self.call(
            command="execute_python",
            revision=version,
            script="points = list(range(10000))\nprint(len(points))",
        )
        self.assertIn("10000", result["output"])
        self.assertLess(len(str(result)), 1024)

    def test_script_read_does_not_claim_edit(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from c4d_plugin import agent_studio

        root = Path(self.enterContext(TemporaryDirectory()))
        with patch.multiple(agent_studio, DATA=root, HISTORY=root / "history.json"):
            self.doc.GetDocumentName.return_value = "Read.c4d"
            self.doc.GetActiveObjects.return_value = []
            st = agent_studio.Studio(c4d, self.server)
            st.submit("Check", reserve=False)
            j = st.selected
            j.update(run="r", state="Running")
            st.runs["r"] = Mock()
            with patch.object(self.server, "_execute", return_value={"success": True}):
                rev = self.call(command="get_scene_info")["revision"]
                self.call(command="execute_python", revision=rev, studio_run="r")
                self.assertFalse(j.get("edits"))
                self.doc.GetDirty.side_effect = [0, 1, 1]
                self.call(
                    command="execute_python",
                    revision=self.server.revision,
                    studio_run="r",
                )
                self.assertEqual(j["edits"], 1)

    def test_script_revision_uses_hierarchy_and_rejects_stale_writes(self):
        self.doc.GetFirstObject.return_value = None
        self.doc.GetMaterials.return_value = []
        self.doc.GetHDirty.return_value = 1
        rev = self.call(command="get_scene_info")["revision"]
        for _ in range(2):
            result = self.call(
                command="execute_python",
                revision=rev,
                script="print(doc.GetFirstObject())",
            )
            self.assertEqual(result["revision"], rev)
        self.doc.GetHDirty.return_value = 2
        self.assertIn(
            "conflict",
            self.call(command="execute_python", revision=rev, script="print(0)")[
                "error"
            ],
        )
        fresh = self.call(command="get_scene_info")["revision"]
        self.doc.GetHDirty.side_effect = [2, 3]
        result = self.call(
            command="execute_python",
            revision=fresh,
            script="raise ValueError('partial')",
        )
        self.assertIn("partial", result["error"])
        self.assertNotEqual(result["revision"], fresh)

    def test_undo_only_original_client_can_reverse_last_batch(self):
        from tests.offline import Document

        doc = Document(1)
        c4d.documents.GetActiveDocument.return_value = doc
        doc.first.GetRelPos = lambda: c4d.Vector(9, 8, 7)
        c4d.Vector.side_effect = lambda x, y, z: Mock(x=x, y=y, z=z)
        self.addCleanup(setattr, c4d.Vector, "side_effect", None)
        rev = self.call(command="get_scene_info")["revision"]
        r = self.call(
            command="batch_transform",
            session_id="A",
            revision=rev,
            updates=[{"id": "0", "position": [1, 2, 3]}],
        )
        cmd = {
            "command": "undo_step",
            "revision": r["revision"],
            "step_id": r["undo_id"],
        }
        self.assertIn("error", self.call(**cmd, session_id="B"))
        self.assertEqual(self.call(**cmd, session_id="A")["updated"], 1)
        self.assertEqual(doc.first.position.x, 9)
        self.assertIn("error", self.call(**cmd, session_id="A"))

    def test_checkpoint_detects_rename_and_releases(self):
        from tests.offline import Document

        doc = Document(2)
        c4d.documents.GetActiveDocument.return_value = doc
        doc.GetClone = lambda: Document(2)
        rev = self.call(command="get_scene_info")["revision"]
        checkpoint = self.call(command="scene_checkpoint", revision=rev)[
            "checkpoint_id"
        ]
        doc.first.GetName = lambda: "Door"
        r = self.call(command="scene_compare", checkpoint_id=checkpoint)
        self.assertEqual(r["counts"]["changed"], 1)
        self.assertEqual(r["changes"][0]["fields"], ["name"])
        self.call(command="scene_compare", checkpoint_id=checkpoint, release=True)
        self.assertIn(
            "error", self.call(command="scene_compare", checkpoint_id=checkpoint)
        )

    def test_stale_page_must_restart(self):
        from tests.offline import Document

        doc = Document(3)
        c4d.documents.GetActiveDocument.return_value = doc
        page = self.call(command="list_objects", page=True, limit=1)
        doc.GetHDirty = lambda flags: 1
        err = self.call(
            command="list_objects",
            page=True,
            limit=1,
            offset=page["next_offset"],
            revision=page["revision"],
        )
        self.assertIn("Restart", err["error"])

    def test_material_audit_counts_distinct_objects_not_tags_or_names(self):
        from tests.offline import Document

        doc = Document(2)
        c4d.documents.GetActiveDocument.return_value = doc
        m1, m2 = Mock(), Mock()
        for mat in (m1, m2):
            mat.GetName.return_value = "Paint"
            mat.GetTypeName.return_value = "Custom"
            mat.GetType.return_value = 2
        doc.GetMaterials = lambda: [m1, m2]
        tag = Mock()
        tag.GetType.return_value = c4d.Ttexture
        tag.GetMaterial.return_value = m1
        missing = Mock()
        missing.GetType.return_value = c4d.Ttexture
        missing.GetMaterial.return_value = None
        doc.first.GetTags = lambda: [tag, tag, missing]
        version = self.call(command="get_scene_info")["revision"]
        report = self.call(command="material_audit", query="PAINT")
        self.assertEqual(report["revision"], version)
        self.assertEqual(report["missing_links"], 1)
        self.assertEqual([m["objects"] for m in report["materials"]], [1, 0])
        self.assertEqual(report["materials"][0]["examples"], ["Item 0"])
