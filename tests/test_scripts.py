"""Script results at the plugin queue boundary."""

import queue
import time
import unittest
from unittest.mock import patch

from tests.offline import Document
from tests.test_plugin import c4d, plugin


class ScriptTests(unittest.TestCase):
    def setUp(self):
        self.server = plugin["C4DSocketServer"](queue.Queue(), port=0)
        self.server.running = True
        self.doc = Document(1)
        self.enterContext(
            patch.object(c4d.documents, "GetActiveDocument", return_value=self.doc)
        )

    def call(self, **command):
        job = self.server.submit(command, time.monotonic() + 5)
        self.server.pump()
        return job.result(timeout=1)

    def execute(self, script):
        revision = self.call(command="get_scene_info")["revision"]
        return self.call(command="execute_python", revision=revision, script=script)

    def test_failure_after_scene_edit_warns_before_retry(self):
        reply = self.execute(
            "doc.GetFirstObject().SetRelPos((1, 2, 3))\n"
            "print('wheel moved')\n"
            "raise ValueError('missing rim')"
        )
        self.assertEqual(self.doc.first.position, (1, 2, 3))
        self.assertIn("line 3", reply["error"])
        self.assertIn("wheel moved", reply["error"])
        self.assertIn("missing rim", reply["error"])
        self.assertIn("not rolled back", reply["error"])
        self.assertTrue(reply["execution_started"])
        self.assertTrue(reply["partial_edits_possible"])
        self.assertIsNone(reply["scene_changed"])

    def test_filter_distinguishes_source_from_text_and_rejects_before_execution(self):
        reply = self.execute(
            "# import os is not needed\n"
            "subprocess_count = 3\n"
            "print('exec( eval( os.system from os import', subprocess_count)"
        )
        self.assertEqual(reply["output"], "exec( eval( os.system from os import 3\n")
        for statement in (
            "import os",
            "import importlib; importlib.import_module('subprocess')",
            "import math, subprocess as sp",
            "from os.path import join",
            "os.system('')",
            "exec ('pass')",
            "eval ('1')",
            "if (",
            "return 1",
        ):
            with self.subTest(statement=statement):
                reply = self.execute(
                    "doc.GetFirstObject().SetRelPos((1, 2, 3))\n" + statement
                )
                self.assertIn("line 2", reply["error"])
                self.assertFalse(reply["execution_started"])
                self.assertFalse(reply["partial_edits_possible"])
                self.assertIsNone(self.doc.first.position)

    def test_helper_prints_follow_current_script_and_unrelated_threads_keep_console(
        self,
    ):
        import io
        import sys
        from contextlib import redirect_stdout
        from pathlib import Path
        from tempfile import TemporaryDirectory

        helper = Path(self.enterContext(TemporaryDirectory())) / "mesh_helper.py"
        helper.write_text(
            "import threading\n"
            "print('helper', end=' ')\n"
            "thread = threading.Thread(target=lambda: print('background'))\n"
            "thread.start()\nthread.join()\n"
            "raise RuntimeError('mesh error')\n"
        )
        with redirect_stdout(io.StringIO()) as console:
            reply = self.execute(
                f"import runpy\nprint('start')\nrunpy.run_path({str(helper)!r})"
            )
            self.assertIs(sys.stdout, console)
            self.assertEqual(console.getvalue(), "background\n")
            self.assertEqual(reply["output"], "start\nhelper ")
            self.assertIn("mesh_helper.py, line 6", reply["error"])
            self.assertNotIn(str(helper.parent), reply["error"])
            helper.write_text("print('x'*100000)")
            reply = self.execute(f"import runpy\nrunpy.run_path({str(helper)!r})")
            self.assertEqual(reply["output"], "x" * 65536)
            self.assertTrue(reply["truncated"])
            self.assertIs(sys.stdout, console)
