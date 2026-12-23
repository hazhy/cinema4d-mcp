import sys
import unittest

from mcp import Client, StdioServerParameters, types


class Protocol(unittest.IsolatedAsyncioTestCase):
    async def test_stdio(self):
        self.assertEqual(types.LATEST_PROTOCOL_VERSION, "2026-07-28")
        params = StdioServerParameters(command=sys.executable, args=["main.py"])
        async with Client(params, mode="2026-07-28") as client:
            tools = (await client.list_tools()).tools
            self.assertGreaterEqual(len(tools), 26)
            self.assertTrue(
                {
                    "batch_transform",
                    "studio_focus",
                    "get_selection",
                    "studio_changes",
                    "scene_health",
                    "execute_steps",
                    "assign_layer",
                    "create_take",
                }
                <= {tool.name for tool in tools}
            )
            exposed = {t.name: t for t in tools}
            self.assertTrue(
                {
                    "mesh_import",
                    "mesh_export",
                    "mesh_sections",
                    "mesh_check",
                    "diagnostic_view",
                    "scene_compare",
                    "scene_checkpoint",
                    "undo_step",
                    "recover_step",
                }
                <= exposed.keys()
            )
            self.assertTrue(exposed["list_objects"].annotations.read_only_hint)
            for tool in tools:
                self.assertNotIn("ctx", tool.input_schema.get("properties", {}))

    async def test_roundtrip(self):
        from tests.offline import fixture

        async with fixture(2) as (client, doc):
            revision = (await client.call_tool("get_scene_info")).structured_content[
                "revision"
            ]
            result = await client.call_tool(
                "batch_transform",
                {
                    "revision": revision,
                    "updates": [
                        {"id": "0", "position": [1, 2, 3]},
                        {"id": "1", "position": [3, 4, 5]},
                    ],
                },
            )
            self.assertEqual(result.structured_content["updated"], 2)
            self.assertEqual(doc.first.position, (1, 2, 3))
            self.assertEqual(doc.first.sibling.position, (3, 4, 5))

    async def test_legacy_client_discovery(self):
        params = StdioServerParameters(command=sys.executable, args=["main.py"])
        async with Client(params, mode="legacy") as client:
            self.assertIn(
                "get_scene_info",
                {tool.name for tool in (await client.list_tools()).tools},
            )

    async def test_unauthorized_socket_is_rejected(self):
        import asyncio
        import json

        from tests.offline import fixture

        async with fixture(1) as (_client, doc):
            reader, writer = await asyncio.open_connection("127.0.0.1", doc.port)
            try:
                writer.write(b'{"command":"get_scene_info","request_id":"x"}\n')
                await writer.drain()
                reply = json.loads(await reader.readline())
                self.assertEqual(reply["error"], "Unauthorized")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_filtered_page_and_script_reads(self):
        from tests.offline import fixture

        async with fixture(40) as (client, doc):
            r = (
                await client.call_tool(
                    "list_objects",
                    {"query": "ITEM 1", "limit": 2, "offset": 1, "compact": True},
                )
            ).structured_content
            self.assertEqual([o["id"] for o in r["objects"]], ["10", "11"])
            self.assertEqual(r["next_offset"], 3)
            self.assertLess(len(str(r)), 500)
            self.assertEqual(doc.client_name, "claude-code")
            for _ in range(2):
                read = (
                    await client.call_tool(
                        "execute_python_script", {"script": "print(doc.GetFps())"}
                    )
                ).structured_content
                self.assertEqual(read["revision"], r["revision"])

    async def test_brief_revalidation_and_script_budget(self):
        from tests.offline import fixture

        async with fixture(80) as (client, _doc):
            first = (
                await client.call_tool("scene_brief", {"query": "Item 1", "limit": 2})
            ).structured_content
            self.assertEqual(first["matches"], 11)
            self.assertEqual(len(first["objects"]), 2)
            self.assertNotIn("request_id", first)
            again = (
                await client.call_tool(
                    "scene_brief",
                    {"query": "Item 1", "limit": 2, "if_unchanged": first["key"]},
                )
            ).structured_content
            self.assertEqual(again, {"unchanged": True, "revision": first["revision"]})
            changed = (
                await client.call_tool(
                    "scene_brief", {"query": "Item 2", "if_unchanged": first["key"]}
                )
            ).structured_content
            self.assertEqual(changed["objects"][0]["name"], "Item 2")
            out = (
                await client.call_tool(
                    "execute_python_script",
                    {"script": "print('A'*10000+'tail')", "max_chars": 100},
                )
            ).structured_content
            self.assertTrue(out["truncated"])
            self.assertLessEqual(len(out["output"]), 100)
            self.assertTrue(out["output"].endswith("tail\n"))
            self.assertNotIn("request_id", out)
