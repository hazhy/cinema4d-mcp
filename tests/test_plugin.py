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
        edit = dict(
            command="batch_transform",
            revision=version,
            updates=[{"id": "17", "position": [1, 2, 3]}],
        )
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
