# Cinema 4D MCP

An experimental fork of [ttiimmaacc/cinema4d-mcp](https://github.com/ttiimmaacc/cinema4d-mcp) for local, multi-client editing. Includes Cinema 4D 2024.2 compatibility changes. The stdio server uses the official Python SDK 2.4.0 and targets [MCP 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28). Legacy discovery is tested too.

**Offline validation only.** Test on disposable scenes before production use. Native Python scripts and rendering can block or crash the host. Keep backups. A snapshot is an in-memory object list and preview. Use `save_scene` with an explicit path for a scene file.

## Run locally

1. Install uv and run `uv sync --locked` in this checkout. The external server needs Python 3.11 or newer. Cinema 4D uses its own interpreter.
2. With Cinema 4D closed, back up the original plugin outside its plugin directories. Put `c4d_plugin/mcp_server_plugin.pyp` in the preferences plugins directory. Load only one copy. Both versions use the same plugin ID.
3. Restart Cinema 4D, open Socket Server Control and start the listener. The new plugin uses loopback port 5556. The paired server and plugin must run as the same OS user. Each listener start replaces the key in `~/.config/cinema4d-mcp/5556.token`. Never share that file. Any process with access to the key can execute trusted Python inside Cinema 4D.
4. Point the MCP client at the checkout. For example, adjust these absolute paths in Codex configuration.

```toml
[mcp_servers.cinema4d]
command = "/absolute/path/cinema4d-mcp/.venv/bin/python"
args = ["/absolute/path/cinema4d-mcp/main.py"]
tool_timeout_sec = 320
```

To roll back, close Cinema 4D and restore the old plugin and matching MCP configuration together. The original [README](docs/UPSTREAM.md) and [usage guide](docs/USAGE_GUIDE.md) describe the upstream version.

## Editing with multiple agents

Run one stdio server process per independent editor. Use `list_objects` to get IDs and a revision. Calls return structured results, except `render_preview`, which returns MCP image content. Pass the revision with a batch of 1–4096 relative positions.

```json
{
  "revision": "<from list_objects>",
  "updates": [{"id": "<object id>", "position": [10, 20, 30]}]
}
```

The plugin validates all targets before changing positions, traverses the scene once, and groups the edits for undo. A native failure mid-write can still leave partial changes. Other tools use the last revision seen by their stdio process. Read the scene before the first write and replan after conflicts. Sharing a process also shares its implicit revision.

All live handlers run through a bounded UI queue. The dispatcher yields between jobs after 8 ms. It serializes writes across clients and rejects stale revisions. Document changes and the document data dirty flag also invalidate revisions. These checks cannot detect every manual scene change or enforce object ownership. A Python script can access the entire scene. Use only trusted clients.

Queued jobs expire after 30 seconds. The listener checks for disconnected callers while waiting. Cancellation can race with dispatch. Running native operations cannot be forcibly interrupted. The bridge stops waiting after 310 seconds. Inspect the scene before retrying any uncertain result. Python tools capture up to 65,536 characters of ordinary print output and omit script locals.

## Verify without Cinema 4D

```sh
uv run --locked python -m unittest discover -s tests -t .
uv run --locked python -m tests.benchmark
```

The benchmark runs a real stdio client, SDK server, local socket and plugin queue with an in-memory document. It compares 1,000 single-item calls with one 1,000-item call to the same tool. Both paths verify all final positions. A representative local median of three runs was 1.035 s versus 7.3 ms, about 141×. This measures batching in the fork, not an upstream comparison or native rendering. The second check compares modeled legacy variable serialization with measured structured output for a million-element intermediate list. Byte savings do not measure elapsed time.

The MIT license and original attribution are preserved in [LICENSE](LICENSE).
