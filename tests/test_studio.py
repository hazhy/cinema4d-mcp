import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from c4d_plugin import agent_studio as studio
from c4d_plugin.agent_studio import next_jobs, role_for


class Scheduler(unittest.TestCase):
    def test_conflicting_objects_and_dependencies_wait(self):
        jobs = [
            {
                "id": str(i),
                "state": "Queued",
                "role": role,
                "targets": targets,
                "after": after,
            }
            for i, (role, targets, after) in enumerate(
                [
                    ("Geometry", ["a"], ""),
                    ("Lighting", ["a"], ""),
                    ("Materials", ["b"], ""),
                    ("Animation", [], "0"),
                ]
            )
        ]
        self.assertEqual([j["id"] for j in next_jobs(jobs, 3)], ["0", "2"])
        self.assertEqual(len(next_jobs(jobs, 1)), 1)
        jobs[0]["state"] = "Complete"
        self.assertEqual([j["id"] for j in next_jobs(jobs, 3)], ["1", "2", "3"])
        self.assertEqual(role_for("Create a softbox light"), "Lighting")


class StudioTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(
            patch.multiple(studio, DATA=root, HISTORY=root / "history.json")
        )
        self.api = Mock()
        self.doc = self.api.documents.GetActiveDocument.return_value
        self.doc.GetDocumentName.return_value = "Test.c4d"
        obj = Mock()
        obj.GetGUID.return_value = 42
        obj.GetName.return_value = "模型"
        self.doc.GetActiveObjects.return_value = [obj]
        self.server = Mock(running=False)
        self.st = studio.Studio(self.api, self.server)

    def test_no_replay_on_restart(self):
        self.st.submit("Agent’s pass")
        restored = studio.Studio(self.api, self.server)
        self.assertEqual(restored.selected["names"], ["模型"])
        self.assertEqual(restored.selected["state"], "Interrupted")
        with self.assertRaises(ValueError):
            restored.action("resume")

    def test_protection_and_paused_reservations(self):
        self.st.submit("Build")
        self.st.action("pause")
        command = {"command": "batch_transform", "updates": [{"id": "42"}]}
        with self.assertRaisesRegex(ValueError, "Reserved"):
            self.st.authorize(command, None, self.doc)
        self.st.action("cancel")
        self.st.authorize(command, None, self.doc)
        self.st.protection(self.doc).add("42")
        with self.assertRaisesRegex(ValueError, "Protected"):
            self.st.authorize(command, None, self.doc)
        with self.assertRaisesRegex(ValueError, "Exclusive"):
            self.st.authorize({"command": "execute_python"}, None, self.doc)

    def test_failed_dependency_and_late_calls(self):
        self.st.submit("Build\nLight", chain=True)
        self.st.finish(self.st.jobs[0], "Failed", "test")
        self.st.tick()
        self.assertEqual(self.st.selected["state"], "Blocked")
        with self.assertRaisesRegex(ValueError, "no longer running"):
            self.st.get_job({"studio_run": "old"}, self.doc)

    def test_closed_document(self):
        class Closed:
            def __eq__(self, other):
                raise ReferenceError()

        self.assertFalse(studio.same(Closed(), self.doc))

    def test_follow_reuses_live_targets_and_discards_deleted_ones(self):
        obj = self.doc.GetActiveObjects()[0]
        obj.GetDocument.return_value = self.doc
        self.st.follow_cache = None
        self.server._iter_scene_objects.side_effect = [[obj], []]
        focus = (self.doc, {"42"})
        self.assertEqual(self.st.focus_objects(self.doc, focus), [obj])
        self.assertEqual(self.st.focus_objects(self.doc, focus), [obj])
        self.server._iter_scene_objects.assert_called_once()
        obj.GetDocument.side_effect = ReferenceError()
        self.assertEqual(self.st.focus_objects(self.doc, focus), [])
