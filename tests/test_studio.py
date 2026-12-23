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

    def test_cycle_ignores_other_documents_and_toggle_keeps_role(self):
        self.doc.GetActiveBaseDraw().HasCameraLink.return_value = False
        self.doc.GetActiveBaseDraw().GetProjection.return_value = self.api.Pperspective
        self.st.focuses = {
            "Geometry": (self.doc, {"42"}),
            "Lighting": (self.doc, {"65"}),
            "Materials": (Mock(), {"73"}),
        }
        self.st.viewport("next")
        self.assertEqual(self.st.follow, "Geometry")
        self.st.viewport("next")
        self.assertEqual(self.st.follow, "Lighting")
        self.st.viewport("follow")
        self.assertIsNone(self.st.follow)
        self.st.viewport("follow")
        self.assertEqual(self.st.follow, "Lighting")
        self.st.viewport("next")
        self.assertEqual(self.st.follow, "Geometry")

    def test_camera_never_moves_the_scene_camera(self):
        draw = self.doc.GetActiveBaseDraw()
        draw.HasCameraLink.return_value = False
        draw.GetProjection.return_value = self.api.Pperspective
        target = self.doc.GetActiveObject()
        target.GetName.return_value = "Test Camera"
        target.GetDocument.return_value = self.doc
        editor = draw.GetEditorCamera()
        start = editor.GetMg.return_value

        class Axis:
            def __init__(self, v):
                self.v = v

            def __sub__(self, b):
                return Axis(self.v - b.v)

            def GetLength(self):
                return abs(self.v)

        start.v1 = start.v3 = start.off = Axis(0)
        target.GetMg.return_value.off = Axis(10)
        self.st.viewport("camera")
        self.st.move(self.doc)
        editor.SetMg.assert_called_once_with(target.GetMg.return_value)
        self.st.viewport("restore")
        editor.SetMg.assert_called_with(start)
        target.SetMg.assert_not_called()
        draw.HasCameraLink.return_value = True
        self.st.viewport("camera")
        self.assertIsNone(self.st.follow)

    def test_activity_title(self):
        from tests.test_plugin import plugin

        badge = plugin["badge"]
        self.assertEqual(badge([]), "Agent Studio")
        self.assertEqual(
            badge([{"state": s} for s in ["Running", "Queued", "Failed", "Complete"]]),
            "Agent Studio  ● 1  +1  !1",
        )

    def test_hud_icons_and_commands(self):
        from tests.test_plugin import c4d, plugin

        class Bitmap:
            def Init(self, *args):
                self.ink = 0

            def AddChannel(self, *args):
                return object()

            def SetAlphaPixel(self, channel, x, y, value):
                if value:
                    self.ink += 1

            def SetPixel(self, *args):
                pass

        with patch.object(c4d.bitmaps, "BaseBitmap", Bitmap):
            self.assertEqual(len({item[0] for item in plugin["VIEWS"]}), 4)
            for name in plugin["ART"]:
                self.assertGreater(plugin["draw_icon"](name).ink, 50)
            plugin["BITMAPS"].clear()
        st = Mock(follow="Lighting", camera_target=None)
        self.assertTrue(plugin["checked"](st, "follow"))
        st.camera_target = object()
        self.assertTrue(plugin["checked"](st, "camera"))
        self.assertFalse(plugin["checked"](st, "follow"))

    def test_reservation_matches_native_resolution(self):
        from tests.test_plugin import plugin

        obj = self.doc.GetActiveObjects()[0]
        self.server._iter_scene_objects.return_value = [obj]
        self.server.find_object_by_name = plugin[
            "C4DSocketServer"
        ].find_object_by_name.__get__(self.server)
        self.st.submit("Build")
        self.st.action("pause")
        for fields in ({"object_name": " 模型 "}, {"guid": " 42 "}):
            with self.assertRaisesRegex(ValueError, "Reserved"):
                self.st.authorize(
                    dict(command="modify_object", **fields), None, self.doc
                )

    def test_pause_preserves_prerequisite(self):
        self.st.submit("Build\nLight", chain=True, reserve=False)
        self.st.action("pause")
        self.st.action("resume")
        self.assertEqual(next_jobs(self.st.jobs, 3), self.st.jobs[:1])
        self.assertEqual(self.st.limit, 1)

    def test_no_false_completions(self):
        self.st.submit("test")
        j = self.st.selected
        for name in (
            "snapshot_scene",
            "render_preview",
            "render_frame",
            "save_scene",
            "modify_object",
        ):
            self.st.activity(
                {"command": name}, j, self.doc, {"object": {"modified_properties": {}}}
            )
        self.assertFalse(j.get("edits"))
        self.st.activity(
            {"command": "add_primitive"}, j, self.doc, {"object": {"guid": "14"}}
        )
        j.update(run="r", state="Running")
        self.st.runs["r"] = Mock()
        self.st.events.put(("r", "tool_failed", "apply_material"))
        self.st.events.put(("r", "Complete", "completed"))
        self.st.tick()
        task = self.st.read({"command": "studio_changes"}, self.doc, None)["tasks"][0]
        self.assertEqual(task["state"], "Review")
        self.assertEqual(task["edits"], 1)
        self.assertIn("apply_material", task["summary"])

    def test_access_is_scoped_to_task(self):
        self.st.submit("Build", access="full")
        j = self.st.selected
        self.assertEqual(
            studio.worker_policy(j),
            {"approvalPolicy": "never", "sandbox": "danger-full-access"},
        )
        j.update(thread="abc", state="Complete")
        self.st.action("steer", "edit\nmore")
        self.assertEqual(len(self.st.jobs), 2)
        self.assertEqual(self.st.selected["access"], "full")
        self.st.submit("Light")
        self.assertEqual(
            studio.worker_policy(self.st.selected),
            {"approvalPolicy": "on-request", "sandbox": "read-only"},
        )
        self.assertEqual(
            studio.worker_policy({"access": "scene"}),
            {"approvalPolicy": "never", "sandbox": "read-only"},
        )
        with self.assertRaises(ValueError):
            self.st.submit("Bad", access="unknown")

    def test_inspect_preserves_live_role_focus(self):
        self.st.submit("First\nSecond", role="Geometry")
        first, second = self.st.jobs
        first["touched"] = ["42"]
        second["state"] = "Running"
        self.server._iter_scene_objects.return_value = self.doc.GetActiveObjects()
        self.st.activity(
            {"command": "add_primitive"}, second, self.doc, {"object": {"guid": "55"}}
        )
        self.st.inspect(first)
        self.assertEqual(self.st.focuses["Geometry"][1], {"55"})

    def test_approval_does_not_block_dispatch_or_leak_to_retries(self):
        self.st.submit("Build")
        j = self.st.selected
        j.update(run="r", state="Running")
        run = self.st.runs["r"] = Mock()
        self.st.events.put(("r", "approval", (8, "Allow script?")))
        self.st.events.put(("r", "approval", (9, "Allow render?")))
        self.st.tick()
        self.api.gui.QuestionDialog.assert_not_called()
        self.assertEqual(self.st.pending(j), "Allow script?")
        run.mail.put.assert_not_called()
        self.st.answer(j, True)
        run.mail.put.assert_called_once_with((8, True))
        self.assertEqual(self.st.pending(j), "Allow render?")
        self.st.action("pause")
        self.assertFalse(self.st.pending(j))
        with self.assertRaises(ValueError):
            self.st.answer(j, True)

    def test_access_change_requires_stopped_worker(self):
        self.st.submit("One\nTwo")
        self.st.selected["state"] = "Running"
        with self.assertRaisesRegex(ValueError, "Pause"):
            self.st.action("access", "full")
        self.st.action("pause")
        self.st.action("access", "full")
        self.st.action("resume")
        self.assertEqual([j["access"] for j in self.st.jobs], ["ask", "full"])

    def test_panel_new_chat_and_inline_approval(self):
        from tests.test_plugin import plugin

        panel = plugin["AgentPanel"]
        ns = panel.Command.__globals__
        self.enterContext(
            patch.dict(ns, studio=self.st, c4d=self.api, gui=self.api.gui)
        )
        ui = Mock()
        ui.icons = {}
        ui.approval = None
        ui.GetString.return_value = "Inspect mesh"
        ui.GetInt32.side_effect = lambda uid: {232: 1, 255: 3}[uid]
        ui.refresh.side_effect = lambda: panel.refresh(ui)
        self.api.gui.QuestionDialog.return_value = False
        panel.Command(ui, 255, None)
        ui.SetInt32.assert_any_call(255, 1)
        self.api.gui.QuestionDialog.return_value = True
        panel.Command(ui, 255, None)
        panel.Command(ui, 236, None)
        j = self.st.selected
        self.assertEqual(j["access"], "full")
        self.st.submit("Build")
        j = self.st.selected
        j.update(run="worker", state="Running")
        worker = self.st.runs["worker"] = Mock()
        self.st.events.put(("worker", "approval", (42, "Allow tool?")))
        self.st.tick()
        ui.refresh()
        ui.HideElement.assert_any_call(256, False)
        panel.Command(ui, 257, None)
        worker.mail.put.assert_called_once_with((42, True))
        ui.HideElement.assert_called_with(256, True)
        self.api.gui.MessageDialog.assert_not_called()

    def test_incremental_history_uses_client_names_and_no_skipped_page(self):
        self.st.submit("Build")
        for i in range(6):
            self.st.activity(
                {"command": "add_primitive", "client_name": "claude-code"},
                None,
                self.doc,
                {"guid": str(i)},
            )
        first = self.st.read(
            {"command": "studio_changes", "limit": 2, "since": 0}, self.doc, None
        )
        self.assertEqual(first["cursor"], 2)
        self.assertEqual(first["changes"][0]["agent"], "Claude")
        second = self.st.read(
            {
                "command": "studio_changes",
                "limit": 2,
                "since": 2,
                "include_tasks": False,
            },
            self.doc,
            None,
        )
        self.assertEqual([r["seq"] for r in second["changes"]], [3, 4])
        self.assertEqual(second["tasks"], [])

    def test_failed_script_records_warning_without_confirmed_edit(self):
        self.st.submit("Inspect")
        j = self.st.selected
        self.st.activity(
            {"command": "execute_python"},
            j,
            self.doc,
            {"error": "private script contents", "partial_edits_possible": True},
        )
        changes = self.st.read({"command": "studio_changes"}, self.doc, None)["changes"]
        self.assertEqual(len(changes), 1)
        self.assertIn("partial", changes[0]["action"])
        self.assertNotIn("private", str(changes))
        self.assertFalse(j.get("edits"))

    def test_live_monitor_collapses_reads_without_storing_payloads(self):
        for _ in range(5):
            self.st.record_call(
                self.doc,
                {
                    "command": "get_scene_info",
                    "client_name": "claude-code",
                    "token": "SECRET",
                },
                0.002,
                False,
            )
        self.st.record_call(
            self.doc, {"command": "execute_python", "script": "SECRET"}, 0.005, True
        )
        report = self.st.live_report(self.doc)
        self.assertIn("Claude", report)
        self.assertIn("×5", report)
        self.assertIn("Failed", report)
        self.assertNotIn("SECRET", report)
        self.assertNotIn("×5", self.st.live_report(Mock()))
        self.assertEqual(self.st.seq, 0)

    def test_task_list_is_scoped_to_document(self):
        self.st.submit("Original")
        other = Mock()
        self.api.documents.GetActiveDocument.return_value = other
        other.GetDocumentName.return_value = "Other.c4d"
        self.st.submit("Other", reserve=False)
        self.assertEqual(
            [j["prompt"] for j in self.st.visible_jobs(self.doc)], ["Original"]
        )
        self.assertEqual(len(self.st.visible_jobs(other, True)), 2)

    def test_external_tasks_remain_scoped_and_expire(self):
        report = {
            "command": "studio_focus",
            "client_name": "claude-code",
            "session_id": "client1",
            "activity": "Refining the wheel arches",
        }
        with patch.object(studio.time, "monotonic", return_value=1):
            self.st.record_call(self.doc, report, 0.002, False)
            self.st.record_call(
                self.doc,
                dict(
                    report,
                    session_id="client2",
                    client_name="codex",
                    activity="Checking panel gaps",
                ),
                0.001,
                False,
            )
            self.st.record_call(
                self.doc,
                {
                    "command": "get_scene_info",
                    "session_id": "client1",
                    "client_name": "claude-code",
                },
                0.001,
                False,
            )
            work = self.st.working(self.doc)
            self.assertEqual(len(work), 2)
            self.assertIn(("Claude", "Refining the wheel arches"), work)
            self.assertIn(("Codex", "Checking panel gaps"), work)
            self.assertEqual(self.st.working(Mock()), [])
            self.st.record_call(self.doc, dict(report, state="done"), 0.001, False)
            self.assertEqual(
                self.st.working(self.doc), [("Codex", "Checking panel gaps")]
            )
        with patch.object(studio.time, "monotonic", return_value=200):
            self.assertEqual(self.st.working(self.doc), [])

    def test_task_labels_do_not_expose_code_or_paths(self):
        self.st.record_call(
            self.doc,
            {
                "command": "execute_python",
                "client_name": "claude-code",
                "script": "SECRET",
                "path": "secret-path",
            },
            0.007,
            False,
        )
        self.assertEqual(
            self.st.working(self.doc), [("Claude", "Running a scene script")]
        )
        self.st.submit("Adjust mirror", role="Geometry")
        self.st.selected.update(run="R", state="Running")
        self.assertIn(("Codex · Geometry", "Adjust mirror"), self.st.working(self.doc))
