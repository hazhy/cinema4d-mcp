# Cinema 4D MCP

An experimental fork of [ttiimmaacc/cinema4d-mcp](https://github.com/ttiimmaacc/cinema4d-mcp) for local, multi-client editing. Includes Cinema 4D 2024.2 compatibility changes. The stdio server uses the official Python SDK 2.4.0 and targets [MCP 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28). Legacy discovery is tested too.

**Experimental.** Tested on macOS with Cinema 4D 2024.2. Test on disposable scenes before production use. Native Python scripts and rendering can block or crash the host. Keep backups. A snapshot is an in-memory object list and preview. Use `save_scene` with an explicit path for a scene file.

## Run locally

1. Install uv and run `uv sync --locked` in this checkout. The external server needs Python 3.11 or newer. Cinema 4D uses its own interpreter.
2. With Cinema 4D closed, back up the original plugin outside its plugin directories. Copy all five files from `c4d_plugin/` into the same preferences plugins directory. Keep `mcp_server_plugin.pyp`, `agent_studio.py`, `scene_steps.py`, `mesh_tools.py` and `diagnostic_views.py` together. Load only one copy. Both versions use the same plugin ID.
3. Restart Cinema 4D. The listener starts automatically. Open **Extensions → Agent Studio** to control it. The new plugin uses loopback port 5556. The paired server and plugin must run as the same OS user. Each listener start replaces the key in `~/.config/cinema4d-mcp/5556.token`. Never share that file. Any process with access to the key can execute trusted Python inside Cinema 4D.
4. Point the MCP client at the checkout. For example, adjust these absolute paths in Codex configuration.

```toml
[mcp_servers.cinema4d]
command = "/absolute/path/cinema4d-mcp/.venv/bin/python"
args = ["/absolute/path/cinema4d-mcp/main.py"]
tool_timeout_sec = 320
```

To roll back, close Cinema 4D and restore the old plugin and matching MCP configuration together. The original [README](docs/UPSTREAM.md) and [usage guide](docs/USAGE_GUIDE.md) describe the upstream version.

## Agent Studio for macOS

Install the Codex CLI and sign in. Run this from the synced checkout to point the panel at the same server. The panel uses the local Codex app server and your account. Prompts, scene data and tool results may be sent to the model. Parallel tasks consume separate turns.

```sh
uv run --locked python - <<'PYTHON'
from pathlib import Path
import json, shutil, sys
base = Path.home() / "Library/Application Support/Cinema4D-Agent-Studio"
base.mkdir(parents=True, exist_ok=True, mode=0o700)
codex = shutil.which("codex")
assert codex, "Install Codex CLI first"
(base / "runtime.json").write_text(json.dumps(dict(
    python=sys.executable, main=str(Path("main.py").resolve()), codex=codex
)))
PYTHON
```

Drag the panel handle beside **Objects** and **Takes** until the tab insertion marker appears. Use the sliders icon for queue, scene and connection options. The title and status line show ● running, + queued and ! needing review. **New chat** starts a separate Studio worker for each nonempty line. **Reply** continues the selected worker and keeps multiple lines together. Neither action forwards a message to an external Codex desktop thread. Auto assignment uses keywords. **Serial** defaults to one active worker. **Parallel** lets up to three different roles plan at once. Choose **Wait for previous** for a dependency chain. Reserved selections and paused work hold their target IDs. Shared or destructive operations such as scripts require exclusive access. Protection is advisory for indirect edits, shared materials and ambiguous names.

### Worker permissions

Choose access above **New chat**. The choice applies to new workers until changed or the panel is initialized again. Replies and retries retain their worker's setting. To change an existing worker, pause it, choose an access level and use **Apply new chat permissions** in the sliders menu, then resume. This also works on queued tasks. Each launch sets its own [Codex app-server policy](https://developers.openai.com/codex/app-server/). Studio leaves your global Codex settings alone.

| Choice | Codex approval / sandbox | Behavior |
| --- | --- | --- |
| Standard | on-request / read-only | Common editing tools are preapproved. Select a worker marked Approval and use Allow once or Decline in the panel. |
| Always allow C4D | never / read-only | Preapproves additional Studio tools including scripts and rendering. Worker shell stays off. |
| Full access | never / danger-full-access | Enables shell and unsandboxed files and network. Select this only for trusted work. |

Cinema 4D Python runs in the host application and can access files independently of the Codex sandbox. Treat script permission as powerful. Unrelated MCP services and apps remain disabled. The two elevated modes do not automatically accept arbitrary interactive questions. Unsupported interactions fail. Managed policies, OS permissions and Studio reservation checks still apply. Studio blocks worker document save and load tools. A worker with unrestricted machine access is fully trusted and can operate outside those tools.

Choose a role in the upper menu for its latest edit, or Codex for external edits. In a Perspective editor view with Default Camera, use the icons from left to right. To add them directly to the viewport, drag each command from the [Command Manager](https://help.maxon.net/c4d/2024/en-us/Content/html/5224.html) into the editor as a HUD command. Placement and layout saving are manual.

| Icon | Command | Effect |
| --- | --- | --- |
| Target | Follow Agent | Track the selected role or release the editor view. |
| Double arrow | Next Agent | Cycle running roles and recent targets in this document. |
| Camera | Agent Camera | Mirror the pose of a selected camera or the role’s latest created or animated camera. Click again for object tracking. Lens settings stay unchanged. |
| Return | Restore Agent View | Return to the original editor pose. |

Manual navigation suspends tracking. Focus updates arrive at tool boundaries. A long native command can still freeze the viewport.

Select a task to review events or use the reply arrow to steer or continue its thread. Pause interrupts the turn. Resume starts another turn against the current scene. Cancellation leaves existing edits intact. Changing documents pauses running tasks. After restarting Cinema 4D, old tasks are history only. A completed turn with no recorded edit or any reported failed C4D tool is flagged for review, even if the agent later retries. Previews and snapshots do not count as edits. Scripts use the document and hierarchy dirty counters plus the frame. These signals can miss changes. Review the actual result before retrying blocked dependents. The original synchronous Python compatibility client still targets the legacy listener on port 5555 unless C4D_PORT is set.

Use **Preview copy** to work in a duplicate before assigning tasks. **Checkpoint** saves a clone under the application support folder in `jobs`. **Open latest copy** opens the latest checkpoint across all documents. These are scene files, without external assets. Prompt history is stored locally in `jobs/history.json`. Clearing the panel leaves checkpoints and Codex sessions intact.

This build uses local command and message IDs. Obtain unique Maxon IDs before wider distribution.

## Editing with multiple agents

Run one stdio server process per independent editor. Use `list_objects` to get IDs and a revision. Calls return structured results, except `render_preview`, which returns MCP image content. Pass the revision with a batch of 1–4096 relative positions.

```json
{
  "revision": "<from list_objects>",
  "updates": [{"id": "<object id>", "position": [10, 20, 30]}]
}
```

The plugin validates all targets before changing positions, traverses the scene once, and groups the edits for undo. A native failure mid-write can still leave partial changes. Other tools use the last revision seen by their stdio process. Read the scene before the first write and replan after conflicts. Sharing a process also shares its implicit revision.

All live handlers run through a bounded UI queue. The dispatcher yields between jobs after 8 ms. It serializes writes across clients and rejects stale revisions. Document switches, frame changes and data or hierarchy dirty counters also invalidate revisions. These checks cannot detect every manual scene change or enforce object ownership. A Python script can access the entire scene. Use only trusted clients.

Queued jobs expire after 30 seconds. The listener checks for disconnected callers while waiting. Cancellation can race with dispatch. Running native operations cannot be forcibly interrupted. The bridge stops waiting after 310 seconds. Inspect the scene before retrying any uncertain result. Python tools capture up to 65,536 characters of ordinary print output and omit script locals.

## Verify without Cinema 4D

```sh
uv run --locked python -m unittest discover -s tests -t .
uv run --locked python -m tests.benchmark
```

The benchmark runs a real stdio client, SDK server, local socket and plugin queue with an in-memory document. It compares 1,000 single-item calls with one 1,000-item call to the same tool. Both paths verify all final positions. A representative local median of three runs was 1.035 s versus 7.3 ms, about 141×. This measures batching in the fork, not an upstream comparison or native rendering. The second check compares modeled legacy variable serialization with measured structured output for a million-element intermediate list. Byte savings do not measure elapsed time.

The MIT license and original attribution are preserved in [LICENSE](LICENSE).


## 0.5 live tasks and compact reads

Agent Studio shows active work across tabs. **Tasks** shows this document’s jobs by default. **Live** lists concurrent tasks and recent tool timings, grouped by repeated operation. **Inspect** searches objects and materials without a model call.

Studio workers show their submitted prompts. For external clients, start with `scene_brief(query="door", task="Check door clearances")` or send `studio_focus(activity="Check door clearances")`. You can also set `task` on a script call. Finish with `studio_focus(activity="Clearances checked", state="done")` or use `blocked`. A client’s label expires after 90 seconds without activity. Without a label, the panel shows the recent operation for 10 seconds. Change polling does not prolong either. Use short public labels. The panel cannot see external chats.

- Pass the previous brief’s `key` as `if_unchanged` on the same query to skip repeated results. Use `material_audit` for direct texture tag usage. Inheritance and shader graphs need separate checks.
- Mesh analysis revalidates the last mesh before reusing geometry. Each bridge keeps its own cache.
- Script output defaults to 2,048 characters. Set `max_chars` to zero to silence it or up to 65,536 for diagnostics. Multi-step output defaults to 4,096 characters overall. Request IDs stay inside the transport. Treat absent optional change flags as false.

## 0.4 modeling workflow

Use a fresh stdio session after upgrading both halves. A client name from MCP initialization or an optional C4D_CLIENT_NAME environment override identifies external edits in the log. It is a display label only. Studio tasks still use their roles.

1. Start with `get_scene_info` or `list_objects(query="door", limit=10)`. Version 0.4 defaults to a compact 50-object page. Use `kind`, `ids`, or `compact=false` for filtered transforms and editable counts. Pass `next_offset` as `offset` until null. Restart after scene changes. For the old full list with MoGraph detail use `limit=0, compact=false` without filters.
2. Use `mesh_sections(object_id="…", axis="z", stations=[-100,0,100])` to measure world-space width and height limits along a body. The tool samples polygon edges on an editable mesh. Empty sections have null limits. It does not evaluate generators.
3. Use `mesh_check` with one editable object ID or an absolute local OBJ path. Check open edges, nonmanifold edges, winding, crossed panels and triangle counts. Add `reference_path` for vertex errors when indexed faces match. `mesh_export` writes a new world-space OBJ. `mesh_import` creates one editable polygon object with native undo. Geometry only, triangles and quads, no UVs, textures or normals. Limits are 150,000 points and faces each, 16 MiB OBJ and 4 MiB serialized import request. Split oversized parts. File reads and analysis run on the bridge.
4. For a visual check, call `diagnostic_view` with mode `clay`, `wire`, `stripes` or `beauty`. Choose a unique camera name or `id:123` and optional frame. Rendering runs on a detached clone and can still occupy the main thread. Use an aligned PNG or JPEG of the same aspect ratio as `reference`, set `opacity` and crop to [left, top, width, height]. `metrics_only=true` compares pixels against the reference without returning an image. Pixel differences include lighting and framing. This is an output overlay, not a persistent viewport change.
5. Save a `scene_checkpoint` before risky work. The two plugin-wide in-memory slots expire after 30 minutes and are reclaimed upon the next checkpoint operation. Use `scene_compare` with the checkpoint ID to count additions, removals, renames, parenting, world transforms and editable geometry differences. It omits materials, procedural settings and animation curves. Use `release=true` to discard the copy. `recover_step` activates a fresh unsaved copy while keeping the current document open. External assets may need relinking. No automatic rollback or durable backup.
6. Use `batch_transform` and keep its `undo_id`. In the same connection, call `undo_step(step_id=...)` before another edit to reverse that batch. Other commands do not use this inverse history. Script errors include location and possible partial edits. Reinspect before retrying. Normal successful script reads with unchanged dirty counters preserve the revision, but arbitrary Python is still exclusive. Prefer structured read tools alongside other workers.
7. `studio_changes` defaults to 20 events without task summaries. Pass `cursor` back as `since`; continue while `has_more`. If history was truncated, refresh your scene. For the previous larger window use `limit=200, include_tasks=true`.
