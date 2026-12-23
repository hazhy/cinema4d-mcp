"""
Cinema 4D MCP Server Plugin
Studio bridge 0.5.0 with Cinema 4D 2024.2 compatibility
"""

import c4d
from c4d import gui
import socket
import select
import uuid
import secrets
import tempfile
from pathlib import Path
from concurrent.futures import Future, CancelledError, TimeoutError
from collections import deque
import threading
import json
import time
import math
import queue
import os
import sys
import base64
import traceback

PLUGIN_ID = 1057843  # Unique plugin ID for SpecialEventAdd

# Check Cinema 4D version and log compatibility info
C4D_VERSION = c4d.GetC4DVersion()
C4D_VERSION_MAJOR = C4D_VERSION // 1000
C4D_VERSION_MINOR = (C4D_VERSION // 100) % 10
print(f"[C4D MCP] Running on Cinema 4D R{C4D_VERSION_MAJOR}{C4D_VERSION_MINOR}")
print(f"[C4D MCP] Python version: {sys.version}")

# Warn if using unsupported version
if C4D_VERSION_MAJOR < 20:
    print(
        "[C4D MCP] ## Warning ##: This plugin is in development for Cinema 4D 2025 or later with plans to futher support earlier versions. Some features may not work correctly."
    )


class C4DSocketServer(threading.Thread):
    """Socket Server running in a background thread, sending logs & status via queue."""

    def __init__(self, msg_queue, host="127.0.0.1", port=5556):
        super(C4DSocketServer, self).__init__()
        self.token = secrets.token_hex(32)
        self.token_dir = Path.home() / ".config" / "cinema4d-mcp"
        self.jobs = queue.Queue(maxsize=16)
        self.logs = deque(maxlen=100)
        self.busy = False
        self.stopped = threading.Event()
        self.slots = threading.BoundedSemaphore(16)
        self.document = self.dirty = None
        self.host = host
        self.port = port
        self.socket = None
        self.running = False
        self.msg_queue = msg_queue  # Queue to communicate with UI
        self.daemon = True  # Ensures cleanup on shutdown

        # --- ADDED FOR CONTEXT AWARENESS ---
        self._object_name_registry = (
            {}
        )  # OLDs? --Maps GUID -> requested_name AND requested_name -> GUID (less robust)

        self._name_to_guid_registry = (
            {}
        )  # Maps requested_name.lower() or actual_name.lower() -> guid
        self._guid_to_name_registry = (
            {}
        )  # Maps guid -> {'requested_name': str, 'actual_name': str}

    def log(self, message):
        # The timer flushes diagnostics in batches. Never echo scripts or payloads.
        if "error" in message.lower() or "warning" in message.lower():
            self.logs.append(message[:512])

    def update_status(self, status):
        self.msg_queue.put(("STATUS", status))
        c4d.SpecialEventAdd(PLUGIN_ID)

    def submit(self, command, deadline):
        job = Future()
        self.jobs.put_nowait((job, command, deadline))
        c4d.SpecialEventAdd(PLUGIN_ID)
        return job

    def pump(self):
        """Drain ready work on the UI thread, yielding between expensive jobs."""
        if self.busy:
            return
        self.busy = True
        start = time.monotonic()
        try:
            while time.monotonic() - start < 0.008:
                try:
                    job, command, deadline = self.jobs.get_nowait()
                except queue.Empty:
                    break
                if not job.set_running_or_notify_cancel():
                    continue
                if not self.running or time.monotonic() >= deadline:
                    job.set_result({"error": "Expired before execution"})
                    continue
                started = time.perf_counter()
                try:
                    result = self.dispatch(command)
                except Exception as exc:
                    result = {"error": str(exc) or type(exc).__name__}
                job.set_result(result)
                runtime = getattr(self, "studio", None)
                if runtime and command.get("command") != "studio_changes":
                    try:
                        runtime.record_call(
                            self.document,
                            command,
                            time.perf_counter() - started,
                            bool(
                                result.get("error") or result.get("status") == "error"
                            ),
                        )
                    except Exception:
                        record_error()
        finally:
            self.busy = False
            if not self.jobs.empty():
                c4d.SpecialEventAdd(PLUGIN_ID)

    def execute_on_main_thread(self, func, args=None, kwargs=None, _timeout=None):
        # Legacy handlers are already inside pump. Never enqueue recursively.
        return func(*(args or ()), **(kwargs or {}))

    def run(self):
        try:
            with socket.socket() as listener:
                self.socket = listener
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind((self.host, self.port))
                listener.listen(16)
                self.token_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=self.token_dir, delete=False, mode="w") as key:
                    key.write(self.token)
                os.replace(key.name, self.token_dir / f"{listener.getsockname()[1]}.token")
                listener.settimeout(0.5)
                self.running = True
                self.update_status("Online")
                while not self.stopped.is_set():
                    try:
                        client, _ = listener.accept()
                    except socket.timeout:
                        continue
                    if not self.slots.acquire(False):
                        client.close()
                        continue
                    threading.Thread(target=self.handle_client, args=(client,), daemon=True).start()
        except OSError as exc:
            if not self.stopped.is_set():
                self.log(f"Error starting listener: {exc}")
        finally:
            self.running = False
            self.update_status("Offline")

    def handle_client(self, client):
        job = None
        try:
            with client:
                client.settimeout(5)
                with client.makefile("rb") as stream:
                    line = stream.readline(4 << 20)
                if not line.endswith(b"\n"):
                    return
                command = json.loads(line)
                key = command["request_id"]
                if not secrets.compare_digest(command.pop("token", ""), self.token):
                    client.sendall(json.dumps({"request_id": key, "error": "Unauthorized"}).encode() + b"\n")
                    return
                deadline = time.monotonic() + 30
                try:
                    job = self.submit(command, deadline)
                except queue.Full:
                    result = {"error": "Queue full"}
                else:
                    while True:
                        try:
                            result = job.result(timeout=0.1)
                            break
                        except TimeoutError:
                            if select.select([client], [], [], 0)[0]:
                                job.cancel()
                                return
                            if time.monotonic() >= deadline and job.cancel():
                                result = {"error": "Expired before execution"}
                                break
                packet = json.dumps(dict(result, request_id=key), default=str, allow_nan=False).encode()
                if len(packet) > 30 << 20:
                    packet = json.dumps({"request_id": key, "error": "Result too large. Check scene before retry."}).encode()
                client.sendall(packet + b"\n")
        except (OSError, ValueError, TypeError, KeyError, CancelledError) as exc:
            self.log(f"Client error: {exc}")
        finally:
            if job is not None:
                job.cancel()
            self.slots.release()

    def stop(self):
        self.stopped.set()
        self.running = False
        if self.socket:
            self.socket.close()
        while not self.jobs.empty():
            self.jobs.get_nowait()[0].cancel()

    def same_doc(self,a,b):
        try:
            return a is not None and a==b
        except (ReferenceError,RuntimeError):
            return False

    def scene_stamp(self, doc):
        # GetDirty(DATA) alone misses child transforms, renames and mesh changes.
        hierarchy = (
            doc.GetHDirty(c4d.HDIRTYFLAGS_ALL) if hasattr(doc, "GetHDirty") else None
        )
        return (
            doc.GetDirty(c4d.DIRTYFLAGS_DATA),
            hierarchy,
            doc.GetTime().GetFrame(doc.GetFps()),
        )

    def extension(self, name):
        # Maxon loads .pyp files outside a package. Resolve siblings explicitly.
        import importlib.util

        if not hasattr(self, "_extensions"):
            self._extensions = {}
        if name not in self._extensions:
            spec = importlib.util.spec_from_file_location(
                name, Path(__file__).with_name(name + ".py")
            )
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            self._extensions[name] = module
        return self._extensions[name]

    def dispatch(self, command):
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            raise ValueError("No active document")
        stamp = self.scene_stamp(doc)
        if not self.same_doc(self.document, doc) or stamp != self.dirty:
            self.document, self.dirty = doc, stamp
            self.revision = uuid.uuid4().hex
            self._guid_to_name_registry.clear()
            self._name_to_guid_registry.clear()
            self._briefs={}
        runtime = getattr(self, "studio", None)
        task = None
        op = command["command"]
        if runtime:
            task = runtime.get_job(command, doc)
            info = runtime.read(command, doc, task)
            if info is not None:
                return dict(info, revision=self.revision)
        write = op not in (
            "get_scene_info",
            "scene_brief",
            "material_audit",
            "list_objects",
            "inspect_redshift_materials",
            "mesh_read",
            "diagnostic_view",
            "scene_compare",
            "scene_checkpoint",
        )
        before = self.revision
        if (
            op == "list_objects"
            and command.get("offset")
            and command.get("revision") != before
        ):
            raise ValueError("Scene changed during pagination. Restart from offset 0.")
        if op == "undo_step":
            step = getattr(self, "_last_batch", None)
            if not step or step[:3] != (
                before,
                command.get("session_id"),
                command.get("step_id"),
            ):
                raise ValueError(
                    "Only the original connection can undo its latest unchanged batch"
                )
            command = dict(command, command="batch_transform", updates=step[3])
        if write:
            if command.get("revision") != before:
                raise ValueError(
                    "Scene conflict. Read get_scene_info or list_objects and replan."
                )
            if runtime:
                runtime.authorize(command, task, doc)
            # Invalidate before execution. Restore only for demonstrably unchanged scripts.
            self.revision = uuid.uuid4().hex
            c4d.StopAllThreads()
        if runtime and op in ("create_take", "assign_layer"):
            result = runtime.variant(doc, command)
        elif op in ("mesh_read", "mesh_import"):
            result = self.extension("mesh_tools").handle(c4d, self, doc, command)
        elif op == "diagnostic_view":
            result = self.extension("diagnostic_views").handle(c4d, self, doc, command)
        elif op in ("scene_compare", "scene_checkpoint", "recover_step"):
            result = self.extension("scene_steps").handle(c4d, self, doc, command)
        elif op == "material_audit":
            result = self.material_audit(doc, command)
        elif op == "scene_brief":
            result = self.brief(doc, command)
        elif op == "list_objects" and command.get("page"):
            result = self.object_page(doc, command)
        else:
            result = self._execute(command)
        if self.same_doc(doc, c4d.documents.GetActiveDocument()):
            self.dirty = self.scene_stamp(doc)
            if not write and stamp != self.dirty:
                self.revision = uuid.uuid4().hex
            if (
                op == "execute_python"
                and self.dirty == stamp
                and stamp[1] is not None
                and not result.get("partial_edits_possible")
            ):
                self.revision = before
            if write and runtime and self.revision != before:
                try:
                    runtime.activity(command, task, doc, result)
                except Exception:
                    record_error()
        else:
            self.document = None
        if op == "execute_python":
            result["scene_changed"] = self.revision != before
            if result.get("partial_edits_possible") and stamp == self.dirty:
                result["scene_changed"] = None
            if result.get("error") and result["scene_changed"]:
                result["error"] = (
                    "Scene changed before failure. Inspect before retry. "
                    + result["error"]
                )
        inverse = result.pop("_inverse", None)
        if op == "batch_transform" and inverse and command.get("session_id"):
            result["undo_id"] = uuid.uuid4().hex
            self._last_batch = (
                self.revision,
                command["session_id"],
                result["undo_id"],
                inverse,
            )
        return dict(result, revision=self.revision)

    def material_audit(self, doc, command):
        # Use native material identity. Separate materials may share a name.
        query = command.get("query", "").strip().casefold()
        limit = command.get("limit", 12)
        rows = {}
        count = 0
        for index, m in enumerate(doc.GetMaterials()):
            if query not in m.GetName().casefold():
                continue
            count += 1
            if len(rows) >= limit:
                continue
            item = {
                "index": index,
                "name": m.GetName()[:120],
                "type": m.GetTypeName(),
                "objects": 0,
                "examples": [],
            }
            if m.GetType() == c4d.Mmaterial:
                if m[c4d.MATERIAL_USE_COLOR]:
                    color = m[c4d.MATERIAL_COLOR_COLOR]
                    item["color"] = [round(x, 4) for x in (color.x, color.y, color.z)]
                item["channels"] = [
                    name
                    for name in (
                        "reflection",
                        "bump",
                        "alpha",
                        "transparency",
                        "luminance",
                        "normal",
                        "displacement",
                    )
                    if m[getattr(c4d, "MATERIAL_USE_" + name.upper())]
                ]
            rows[m] = item
        missing = 0
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            seen = set()
            for tag in obj.GetTags():
                if tag.GetType() != c4d.Ttexture:
                    continue
                mat = tag.GetMaterial()
                if mat is None:
                    missing += 1
                elif mat in rows and mat not in seen:
                    seen.add(mat)
                    rows[mat]["objects"] += 1
                    if len(rows[mat]["examples"]) < 3:
                        rows[mat]["examples"].append(obj.GetName()[:80])
        return {
            "matches": count,
            "missing_links": missing,
            "materials": list(rows.values()),
        }

    def brief(self, doc, command):
        # Cache scalar summaries only. Never retain object wrappers for lookup across edits.
        limit = command.get("limit", 8)
        query = command.get("query", "").strip().casefold()
        selected = tuple(str(o.GetGUID()) for o in doc.GetActiveObjects(0))
        selection = set(selected)
        selected_only = command.get("selected_only", False)
        signature = (
            self.revision,
            doc.GetDocumentName(),
            query,
            selected,
            selected_only,
            limit,
        )
        cached = self.__dict__.setdefault("_briefs", {})
        if signature in cached:
            data = cached[signature]
        else:
            rows = []
            cameras = []
            matches = count = polygons = 0
            for obj in self._iter_scene_objects(doc.GetFirstObject()):
                count += 1
                typ = obj.GetType()
                polygon = typ == c4d.Opolygon
                if polygon:
                    polygons += obj.GetPolygonCount()
                if typ == c4d.Ocamera and len(cameras) < 8:
                    cameras.append(obj.GetName()[:80])
                if query and query not in obj.GetName().casefold():
                    continue
                if selected_only and str(obj.GetGUID()) not in selection:
                    continue
                matches += 1
                if len(rows) >= limit:
                    continue
                row = {
                    "id": str(obj.GetGUID()),
                    "name": obj.GetName()[:128],
                    "type": obj.GetTypeName(),
                }
                if polygon:
                    row.update(points=obj.GetPointCount(), faces=obj.GetPolygonCount())
                materials = []
                for tag in obj.GetTags():
                    if tag.GetType() == c4d.Ttexture:
                        mat = tag.GetMaterial()
                        materials.append(mat.GetName()[:80] if mat else None)
                        if len(materials) == 6:
                            break
                if materials:
                    row["materials"] = materials
                rows.append(row)
            mats = doc.GetMaterials()
            data = {
                "key": uuid.uuid4().hex[:16],
                "scene": doc.GetDocumentName(),
                "frame": doc.GetTime().GetFrame(doc.GetFps()),
                "object_count": count,
                "editable_faces": polygons,
                "material_count": len(mats),
                "materials": [m.GetName()[:80] for m in mats[:10]],
                "cameras": cameras,
                "selected_count": len(selected),
                "selected_ids": selected[:8],
                "matches": matches,
                "objects": rows,
            }
            if len(cached) >= 6:
                cached.pop(next(iter(cached)))
            cached[signature] = data
        if command.get("if_unchanged") == data["key"]:
            return {"unchanged": True}
        return data

    def object_page(self, doc, command):
        query = command.get("query", "").casefold()
        kind = command.get("kind", "").casefold()
        ids = set(command.get("ids") or [])
        offset, limit = command.get("offset", 0), command.get("limit", 50)
        rows = []
        skipped = 0
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            if query and query not in obj.GetName().casefold():
                continue
            if ids and str(obj.GetGUID()) not in ids:
                continue
            if kind and kind not in obj.GetTypeName().casefold():
                continue
            if skipped < offset:
                skipped += 1
                continue
            if limit and len(rows) == limit:
                return {"objects": rows, "next_offset": offset + limit}
            row = {
                "id": str(obj.GetGUID()),
                "name": obj.GetName(),
                "type": obj.GetTypeName(),
            }
            if not command.get("compact", True):
                row.update(
                    type_id=obj.GetType(),
                    parent_id=str(obj.GetUp().GetGUID()) if obj.GetUp() else None,
                )
                for key, vec in (
                    ("position", obj.GetAbsPos()),
                    ("rotation", obj.GetRelRot()),
                    ("scale", obj.GetAbsScale()),
                ):
                    row[key] = [
                        round(math.degrees(v) if key == "rotation" else v, 6)
                        for v in (vec.x, vec.y, vec.z)
                    ]
                if obj.GetType() == c4d.Opolygon:
                    row.update(
                        points=obj.GetPointCount(), polygons=obj.GetPolygonCount()
                    )
            rows.append(row)
        return {"objects": rows, "next_offset": None}

    def batch_transform(self, updates):
        """Validate every target before touching any object. One traversal, one undo."""
        if not isinstance(updates, list) or not 1 <= len(updates) <= 4096:
            raise ValueError("Expected 1 to 4096 updates")
        changes = {}
        for update in updates:
            key, xyz = update["id"], update["position"]
            if (
                key in changes
                or len(xyz) != 3
                or not all(math.isfinite(v) for v in xyz)
            ):
                raise ValueError("Duplicate ID or invalid coordinates")
            changes[key] = c4d.Vector(*xyz)
        doc = self.document
        targets = {}
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            key = str(obj.GetGUID())
            if key in changes:
                if key in targets:
                    raise ValueError("Ambiguous object ID")
                targets[key] = obj
        if targets.keys() != changes.keys():
            raise ValueError("Missing object. Refresh list_objects.")
        inverse = []
        if all(hasattr(obj, "GetRelPos") for obj in targets.values()):
            for key, obj in targets.items():
                pos=obj.GetRelPos()
                inverse.append({"id":key,"position":[pos.x,pos.y,pos.z]})
        if doc.StartUndo() is False:
            raise RuntimeError("Could not start transform undo")
        try:
            for key, obj in targets.items():
                if doc.AddUndo(c4d.UNDOTYPE_CHANGE, obj) is False:
                    raise RuntimeError("Undo registration failed. Earlier transforms may remain")
                obj.SetRelPos(changes[key])
        finally:
            doc.EndUndo()
            c4d.EventAdd()
        return {"updated": len(targets), "_inverse":inverse}

    def _execute(self, command):
        if command["command"] == "batch_transform":
            return self.batch_transform(command["updates"])
        command_type = command["command"]
        if command_type == "get_scene_info":
            response = self.handle_get_scene_info()
        elif command_type == "list_objects":
            response = self.handle_list_objects()
        elif command_type == "group_objects":
            response = self.handle_group_objects(command)
        elif command_type == "execute_python":
            response = self.handle_execute_python(command)
        elif command_type == "save_scene":
            response = self.handle_save_scene(command)
        elif command_type == "load_scene":
            response = self.handle_load_scene(command)
        elif command_type == "set_keyframe":
            response = self.handle_set_keyframe(command)
        # Object creation & modification
        elif command_type == "add_primitive":
            response = self.handle_add_primitive(command)
        elif command_type == "modify_object":
            response = self.handle_modify_object(command)
        elif command_type == "create_abstract_shape":
            response = self.handle_create_abstract_shape(command)
        # Materials & shaders
        elif command_type == "create_material":
            response = self.handle_create_material(command)
        elif command_type == "apply_material":
            response = self.handle_apply_material(command)
        elif command_type == "apply_shader":
            response = self.handle_apply_shader(command)
        elif command_type == "inspect_redshift_materials":
            response = self.handle_inspect_redshift_materials(command)
        elif command_type == "validate_redshift_materials":
            response = self.handle_validate_redshift_materials(command)
        # Rendering & preview
        elif command_type == "render_frame":
            response = self.handle_render_frame(command)
        elif command_type == "render_preview":
            frame = command.get("frame", self.document.GetTime().GetFrame(self.document.GetFps()))
            response = self.handle_render_preview_base64(frame, command.get("width", 640), command.get("height", 360))
        elif command_type == "snapshot_scene":
            response = self.handle_snapshot_scene(command)
        # Camera & light handling
        elif command_type == "create_camera":
            response = self.handle_create_camera(command)
        elif command_type == "animate_camera":
            response = self.handle_animate_camera(command)
        elif command_type == "create_light":
            response = self.handle_create_light(command)
        # MoGraph/dynamics
        elif command_type == "create_mograph_cloner":
            response = self.handle_create_mograph_cloner(command)
        elif command_type == "add_effector":
            response = self.handle_add_effector(command)
        elif command_type == "apply_mograph_fields":
            response = self.handle_apply_mograph_fields(command)
        elif command_type == "create_soft_body":
            response = self.handle_create_soft_body(command)
        elif command_type == "apply_dynamics":
            response = self.handle_apply_dynamics(command)
        else:
            response = {"error": f"Unknown command: {command_type}"}

        return response

    # Basic commands
    def handle_get_scene_info(self):
        """Handle get_scene_info command."""
        doc = c4d.documents.GetActiveDocument()

        count=polygons=0
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            count+=1
            if obj.GetType()==c4d.Opolygon:
                polygons+=obj.GetPolygonCount()
        scene_info = {
            "filename": doc.GetDocumentName() or "Untitled",
            "object_count": count,
            "polygon_count": polygons,
            "material_count": len(doc.GetMaterials()),
            "current_frame": doc.GetTime().GetFrame(doc.GetFps()),
            "fps": doc.GetFps(),
            "frame_start": doc.GetMinTime().GetFrame(doc.GetFps()),
            "frame_end": doc.GetMaxTime().GetFrame(doc.GetFps()),
        }

        return {"scene_info": scene_info}

    def count_objects(self, doc):
        """Count all objects in the document."""
        return sum(1 for _ in self._iter_scene_objects(doc.GetFirstObject()))

    def count_polygons(self, doc):
        return sum(obj.GetPolygonCount() for obj in self._iter_scene_objects(doc.GetFirstObject())
                   if obj.GetType() == c4d.Opolygon)

    def get_object_type_name(self, obj):
        """Get a human-readable object type name."""
        type_id = obj.GetType()

        # Expanded type map including MoGraph objects
        type_map = {
            c4d.Ocube: "Cube",
            c4d.Osphere: "Sphere",
            c4d.Ocone: "Cone",
            c4d.Ocylinder: "Cylinder",
            c4d.Odisc: "Disc",
            c4d.Ocapsule: "Capsule",
            c4d.Otorus: "Torus",
            c4d.Otube: "Tube",
            c4d.Oplane: "Plane",
            c4d.Olight: "Light",
            c4d.Ocamera: "Camera",
            c4d.Onull: "Null",
            c4d.Opolygon: "Polygon Object",
            c4d.Ospline: "Spline",
            c4d.Omgcloner: "MoGraph Cloner",  # MoGraph Cloner
        }

        # Check for MoGraph objects using ranges
        if 1018544 <= type_id <= 1019544:  # MoGraph objects general range
            if type_id == c4d.Omgcloner:
                return "MoGraph Cloner"
            elif type_id == c4d.Omgtext:
                return "MoGraph Text"
            elif type_id == c4d.Omgtracer:
                return "MoGraph Tracer"
            elif type_id == c4d.Omgmatrix:
                return "MoGraph Matrix"
            else:
                return "MoGraph Object"

        # MoGraph Effectors
        if 1019544 <= type_id <= 1019644:
            if type_id == c4d.Omgrandom:
                return "Random Effector"
            elif type_id == c4d.Omgstep:
                return "Step Effector"
            elif type_id == c4d.Omgformula:
                return "Formula Effector"
            else:
                return "MoGraph Effector"

        # Fields (newer Cinema 4D versions)
        if 1039384 <= type_id <= 1039484:
            field_types = {
                1039384: "Spherical Field",
                1039385: "Box Field",
                1039386: "Cylindrical Field",
                1039387: "Torus Field",
                1039388: "Cone Field",
                1039389: "Linear Field",
                1039390: "Radial Field",
                1039394: "Noise Field",
            }
            return field_types.get(type_id, "Field")

        return type_map.get(type_id, f"Object (Type: {type_id})")

    def find_object_by_name(self, doc, name_or_guid, use_guid=False):
        """Find object by GUID (preferred) or name, using local registry first. FIX for recursion and GUID format check."""
        if not name_or_guid:
            self.log("[C4D FIND] Cannot find object: No name or GUID provided.")
            return None
        if not doc:
            self.log("[C4D FIND] ## Error ##: No document provided for search.")
            return None
        if not hasattr(self, "_name_to_guid_registry"):
            self._name_to_guid_registry = {}
        if not hasattr(self, "_guid_to_name_registry"):
            self._guid_to_name_registry = {}

        search_term = str(name_or_guid).strip()
        self.log(
            f"[C4D FIND] Attempting to find: '{search_term}' (Treat as GUID: {use_guid})"
        )

        # Live writes must never fall back to a different, similarly named object.
        matches = []
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            value = str(obj.GetGUID()) if use_guid else obj.GetName().strip()
            if value == search_term:
                matches.append(obj)
                if len(matches) > 1:
                    raise ValueError("Ambiguous object name or ID")
        return matches[0] if matches else None

    def _get_all_objects(self, doc):
        """Recursively collects all objects in the scene into a flat list."""
        result = []

        def collect_recursive(obj):
            while obj:
                result.append(obj)
                if obj.GetDown():
                    collect_recursive(obj.GetDown())
                obj = obj.GetNext()

        first_obj = doc.GetFirstObject()
        if first_obj:
            collect_recursive(first_obj)

        return result

    def get_all_objects_comprehensive(self, doc):
        """Get all objects in the document using multiple methods to ensure complete coverage.

        This method is specifically designed to catch objects that might be missed by
        standard GetFirstObject()/GetNext() iteration, particularly MoGraph objects.

        Args:
            doc: The Cinema 4D document to search

        Returns:
            List of all objects found
        """
        all_objects = []
        found_ids = set()

        # Method 1: Standard traversal using GetFirstObject/GetNext/GetDown
        self.log("[C4D] Comprehensive search - using standard traversal")

        def traverse_hierarchy(obj):
            while obj:
                try:
                    obj_id = str(obj.GetGUID())
                    if obj_id not in found_ids:
                        all_objects.append(obj)
                        found_ids.add(obj_id)

                        # Check children
                        child = obj.GetDown()
                        if child:
                            traverse_hierarchy(child)
                except Exception as e:
                    self.log(f"[**ERROR**] Error in hierarchy traversal: {str(e)}")

                # Move to next sibling
                obj = obj.GetNext()

        # Start traversal from the first object
        first_obj = doc.GetFirstObject()
        if first_obj:
            traverse_hierarchy(first_obj)

        # Method 2: Use GetObjects() for flat list (catches some objects)
        try:
            self.log("[C4D] Comprehensive search - using GetObjects()")
            flat_objects = doc.GetObjects()
            for obj in flat_objects:
                obj_id = str(obj.GetGUID())
                if obj_id not in found_ids:
                    all_objects.append(obj)
                    found_ids.add(obj_id)
        except Exception as e:
            self.log(f"[**ERROR**] Error in GetObjects search: {str(e)}")

        # Method 3: Special handling for MoGraph objects
        try:
            self.log("[C4D] Comprehensive search - direct access for MoGraph")

            # Direct check for Cloners
            if hasattr(c4d, "Omgcloner"):
                # Try using FindObjects if available (R20+)
                if hasattr(c4d.BaseObject, "FindObjects"):
                    cloners = c4d.BaseObject.FindObjects(doc, c4d.Omgcloner)
                    for cloner in cloners:
                        obj_id = str(cloner.GetGUID())
                        if obj_id not in found_ids:
                            all_objects.append(cloner)
                            found_ids.add(obj_id)
                            self.log(
                                f"[C4D] Found cloner using FindObjects: {cloner.GetName()}"
                            )

            # Check for other MoGraph objects if needed
            # (Add specific searches here if certain objects are still missed)

        except Exception as e:
            self.log(f"[**ERROR**] Error in MoGraph direct search: {str(e)}")

        self.log(
            f"[C4D] Comprehensive object search complete, found {len(all_objects)} objects"
        )
        return all_objects

    def handle_group_objects(self, command):
        """Handle group_objects command with GUID support."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        requested_group_name = command.get("group_name", "Group")
        object_identifiers = command.get("object_names", [])
        position = command.get("position", None)
        center = command.get("center", False)
        keep_world_pos = command.get("keep_world_position", True)

        objects_to_group = []
        identifiers_found_guids = set()
        identifiers_not_found = []

        if object_identifiers:
            self.log(f"[GROUP] Received identifiers: {object_identifiers}")
            for identifier in object_identifiers:
                if not identifier:
                    continue

                identifier_str = str(identifier).strip()
                # --- REVISED: Detect GUID format correctly ---
                use_current_id_as_guid = False
                if "-" in identifier_str and len(identifier_str) > 30:
                    use_current_id_as_guid = True
                elif identifier_str.isdigit() or (
                    identifier_str.startswith("-") and identifier_str[1:].isdigit()
                ):
                    if len(identifier_str) > 10:
                        use_current_id_as_guid = True
                # --- END REVISED ---

                self.log(
                    f"[GROUP] Finding object by identifier: '{identifier_str}' (Treat as GUID: {use_current_id_as_guid})"
                )
                # --- Pass the correct flag to find_object_by_name ---
                obj = self.find_object_by_name(
                    doc, identifier_str, use_guid=use_current_id_as_guid
                )

                if obj:
                    obj_guid = str(obj.GetGUID())
                    if obj_guid not in identifiers_found_guids:
                        objects_to_group.append(obj)
                        identifiers_found_guids.add(obj_guid)
                        self.log(
                            f"[GROUP] Found object: '{obj.GetName()}' (GUID: {obj_guid})"
                        )
                    else:
                        self.log(
                            f"[GROUP] Info: Object '{obj.GetName()}' (GUID: {obj_guid}) already added."
                        )
                else:
                    self.log(
                        f"[GROUP] ## Warning ##: Object identifier not found: '{identifier_str}' (Searched as GUID: {use_current_id_as_guid})"
                    )
                    identifiers_not_found.append(identifier_str)
        else:
            objects_to_group = doc.GetActiveObjects(
                c4d.GETACTIVEOBJECTFLAGS_SELECTIONORDER
                | c4d.GETACTIVEOBJECTFLAGS_TOPLEVEL
            )
            if not objects_to_group:
                return {
                    "error": "No objects selected (top-level) or specified via 'object_names'."
                }
            self.log(
                f"[GROUP] Fallback: Grouping {len(objects_to_group)} selected top-level objects."
            )

        if not objects_to_group:
            error_msg = "No valid objects found to group."
            if identifiers_not_found:
                error_msg += f" Identifiers not found: {identifiers_not_found}"
            return {"error": error_msg}

        # --- Grouping Logic ---
        group_null = None
        try:
            doc.StartUndo()
            group_null = c4d.BaseObject(c4d.Onull)
            group_null.SetName(requested_group_name)
            doc.InsertObject(group_null, None, None)
            doc.AddUndo(c4d.UNDOTYPE_NEW, group_null)

            grouped_actual_names = []
            grouped_guids = []
            original_matrices = {}

            # Calculate center
            group_center_pos = c4d.Vector(0)
            # ... (keep centering logic as before) ...
            if center:
                min_vec, max_vec = c4d.Vector(float("inf")), c4d.Vector(float("-inf"))
                count = 0
                for obj in objects_to_group:
                    try:
                        rad, mp = obj.GetRad(), obj.GetMp()
                        min_vec.x, min_vec.y, min_vec.z = (
                            min(min_vec.x, mp.x - rad.x),
                            min(min_vec.y, mp.y - rad.y),
                            min(min_vec.z, mp.z - rad.z),
                        )
                        max_vec.x, max_vec.y, max_vec.z = (
                            max(max_vec.x, mp.x + rad.x),
                            max(max_vec.y, mp.y + rad.y),
                            max(max_vec.z, mp.z + rad.z),
                        )
                        count += 1
                    except Exception as e_bounds:
                        self.log(
                            f"[GROUP] Warning: Error getting bounds for '{obj.GetName()}': {e_bounds}"
                        )
                if count > 0:
                    group_center_pos = (min_vec + max_vec) * 0.5
                    self.log(f"[GROUP] Calculated center for null: {group_center_pos}")
                else:
                    center = False
                    self.log(
                        "[GROUP] Warning: Could not calculate center, disabling centering."
                    )

            # Reparent
            for obj in reversed(objects_to_group):
                try:
                    obj_name = obj.GetName()
                    obj_guid = str(obj.GetGUID())
                    grouped_actual_names.append(obj_name)
                    grouped_guids.append(obj_guid)
                    if keep_world_pos:
                        original_matrices[obj_guid] = obj.GetMg()
                    obj.Remove()
                    obj.InsertUnder(group_null)
                    doc.AddUndo(c4d.UNDOTYPE_CHANGE, obj)
                except Exception as e_reparent:
                    self.log(
                        f"[**ERROR**] Failed to reparent object '{obj_name}': {e_reparent}"
                    )

            # Set Position
            if isinstance(position, list) and len(position) == 3:
                try:
                    target_pos = c4d.Vector(
                        float(position[0]), float(position[1]), float(position[2])
                    )
                    group_null.SetAbsPos(target_pos)
                    doc.AddUndo(c4d.UNDOTYPE_CHANGE, group_null)
                except (ValueError, TypeError) as e_pos:
                    self.log(
                        f"[GROUP] Warning: Invalid position value '{position}': {e_pos}"
                    )
            elif center:
                group_null.SetAbsPos(group_center_pos)
                doc.AddUndo(c4d.UNDOTYPE_CHANGE, group_null)

            # Adjust children
            if keep_world_pos:
                null_mg_inv = ~group_null.GetMg()
                for child in group_null.GetChildren():
                    child_guid = str(child.GetGUID())
                    if child_guid in original_matrices:
                        new_ml = null_mg_inv * original_matrices[child_guid]
                        child.SetMl(new_ml)
                        doc.AddUndo(c4d.UNDOTYPE_CHANGE, child)
                    else:
                        self.log(
                            f"[GROUP] ## Warning ## Original matrix not found for child '{child.GetName()}'."
                        )

            doc.EndUndo()
            c4d.EventAdd()

            # --- Contextual Return ---
            actual_group_name = group_null.GetName()
            group_guid = str(group_null.GetGUID())
            pos_vector = group_null.GetAbsPos()
            self.register_object_name(group_null, requested_group_name)
            response = {
                "group": {
                    "requested_name": requested_group_name,
                    "actual_name": actual_group_name,
                    "guid": group_guid,
                    "children_actual_names": grouped_actual_names,
                    "children_guids": grouped_guids,
                    "position": [pos_vector.x, pos_vector.y, pos_vector.z],
                    "centered": center,
                    "kept_world_position": keep_world_pos,
                }
            }
            if identifiers_not_found:
                response["warnings"] = [
                    f"Object identifier not found: '{idf}'"
                    for idf in identifiers_not_found
                ]
            return response

        except Exception as e:
            doc.EndUndo()
            error_msg = f"Error during grouping: {str(e)}"
            self.log(f"[**ERROR**] {error_msg}\n{traceback.format_exc()}")
            if group_null and group_null.GetDown() is None:
                try:
                    doc.AddUndo(c4d.UNDOTYPE_DELETE, group_null)
                    group_null.Remove()
                except:
                    pass
            return {"error": error_msg, "traceback": traceback.format_exc()}

    def handle_add_primitive(self, command):
        """Handle add_primitive command."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}  # Added check

        primitive_type = command.get("primitive_type") or command.get("type") or "cube"
        primitive_type = primitive_type.lower()

        # Use provided name or generate one
        requested_name = (
            command.get("name")
            or command.get("object_name")
            or f"MCP_{primitive_type.capitalize()}_{int(time.time()) % 1000}"  # Generate unique name
        )

        position_list = command.get("position", [0, 0, 0])
        size_list = command.get("size", [50, 50, 50])  # Default size

        # --- Safely parse position and size ---
        position = [0.0, 0.0, 0.0]
        if isinstance(position_list, list) and len(position_list) >= 3:
            try:
                position = [float(p) for p in position_list[:3]]
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid position data {position_list}")
        else:
            self.log(f"Warning: Position data not a list of 3: {position_list}")

        size = [50.0, 50.0, 50.0]
        if isinstance(size_list, list) and len(size_list) > 0:
            try:
                size_raw = [float(s) for s in size_list if s is not None]
                if not size_raw:
                    raise ValueError("Empty size list after filtering None")
                sx = size_raw[0]
                sy = size_raw[1] if len(size_raw) > 1 else sx
                sz = size_raw[2] if len(size_raw) > 2 else sx
                size = [sx, sy, sz]
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid size data {size_list}")
        elif isinstance(size_list, (int, float)):  # Allow single size value
            size = [float(size_list)] * 3
        else:
            self.log(f"Warning: Size data not a list or number: {size_list}")
        # --- End safe parse ---

        obj = None
        try:  # Wrap object creation/setting in try-except
            # Create the appropriate primitive object
            if primitive_type == "cube":
                obj = c4d.BaseObject(c4d.Ocube)
                obj[c4d.PRIM_CUBE_LEN] = c4d.Vector(*size)
            elif primitive_type == "sphere":
                obj = c4d.BaseObject(c4d.Osphere)
                obj[c4d.PRIM_SPHERE_RAD] = size[0] / 2.0  # Use float division
            elif primitive_type == "cone":
                obj = c4d.BaseObject(c4d.Ocone)
                obj[c4d.PRIM_CONE_TRAD] = 0
                obj[c4d.PRIM_CONE_BRAD] = size[0] / 2.0
                obj[c4d.PRIM_CONE_HEIGHT] = size[1]
            elif primitive_type == "cylinder":
                obj = c4d.BaseObject(c4d.Ocylinder)
                obj[c4d.PRIM_CYLINDER_RADIUS] = size[0] / 2.0
                obj[c4d.PRIM_CYLINDER_HEIGHT] = size[1]
            elif primitive_type == "plane":
                obj = c4d.BaseObject(c4d.Oplane)
                obj[c4d.PRIM_PLANE_WIDTH] = size[0]
                obj[c4d.PRIM_PLANE_HEIGHT] = size[1]
            elif primitive_type == "pyramid":
                obj = c4d.BaseObject(c4d.Opyramid)
                if hasattr(c4d, "PRIM_PYRAMID_LEN"):
                    obj[c4d.PRIM_PYRAMID_LEN] = c4d.Vector(*size)
                else:
                    if hasattr(c4d, "PRIM_PYRAMID_WIDTH"):
                        obj[c4d.PRIM_PYRAMID_WIDTH] = size[0]
                    if hasattr(c4d, "PRIM_PYRAMID_HEIGHT"):
                        obj[c4d.PRIM_PYRAMID_HEIGHT] = size[1]
                    if hasattr(c4d, "PRIM_PYRAMID_DEPTH"):
                        obj[c4d.PRIM_PYRAMID_DEPTH] = size[2]
            elif primitive_type == "disc":
                obj = c4d.BaseObject(c4d.Odisc)
                # Use ORAD/IRAD for disc
                obj[c4d.PRIM_DISC_ORAD] = size[0] / 2.0
                obj[c4d.PRIM_DISC_IRAD] = 0  # Default inner radius
            elif primitive_type == "tube":
                obj = c4d.BaseObject(c4d.Otube)
                obj[c4d.PRIM_TUBE_RADIUS] = size[0] / 2.0
                obj[c4d.PRIM_TUBE_IRADIUS] = size[1] / 2.0
                obj[c4d.PRIM_TUBE_HEIGHT] = size[2]
            elif primitive_type == "torus":
                obj = c4d.BaseObject(c4d.Otorus)
                # Use RINGRAD/PIPERAD for Torus
                obj[c4d.PRIM_TORUS_RINGRAD] = size[0] / 2.0
                obj[c4d.PRIM_TORUS_PIPERAD] = size[1] / 2.0
            elif primitive_type == "platonic":
                obj = c4d.BaseObject(c4d.Oplatonic)
                obj[c4d.PRIM_PLATONIC_TYPE] = c4d.PRIM_PLATONIC_TYPE_TETRA
                obj[c4d.PRIM_PLATONIC_RAD] = size[0] / 2.0
            else:
                self.log(
                    f"Unknown primitive_type: {primitive_type}, defaulting to cube."
                )
                obj = c4d.BaseObject(c4d.Ocube)
                obj[c4d.PRIM_CUBE_LEN] = c4d.Vector(*size)

            if obj is None:  # Check if object creation failed
                return {
                    "error": f"Failed to create base object for type '{primitive_type}'"
                }

            # Set common properties
            obj.SetName(requested_name)
            obj.SetAbsPos(c4d.Vector(*position))

            # Add to doc and finalize
            doc.InsertObject(obj)
            doc.AddUndo(c4d.UNDOTYPE_NEW, obj)  # Add Undo step
            doc.SetActiveObject(obj)  # Make it active
            c4d.EventAdd()

            # --- MODIFIED FOR CONTEXT ---
            actual_name = obj.GetName()
            guid = str(obj.GetGUID())
            pos_vec = obj.GetAbsPos()
            obj_type_name = self.get_object_type_name(obj)

            # Register the object
            self.register_object_name(obj, requested_name)

            # Return contextual information
            return {
                "object": {
                    "requested_name": requested_name,
                    "actual_name": actual_name,
                    "guid": guid,
                    "type": obj_type_name,
                    "type_id": obj.GetType(),
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            # Catch errors during object creation or property setting
            self.log(
                f"[**ERROR**] Error adding primitive '{requested_name}': {str(e)}\n{traceback.format_exc()}"
            )
            # Clean up object if created but not inserted
            if obj and not obj.GetDocument():
                try:
                    obj.Remove()
                except:
                    pass
            return {
                "error": f"Failed to add primitive: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def register_object_name(self, obj, requested_name):
        """Register object GUID, actual name, and requested name for context tracking."""
        if not obj or not isinstance(obj, c4d.BaseObject):
            self.log("[C4D REG] Invalid object provided for registration.")
            return
        # Ensure registries exist (redundant if __init__ is correct, but safe)
        if not hasattr(self, "_name_to_guid_registry"):
            self._name_to_guid_registry = {}
        if not hasattr(self, "_guid_to_name_registry"):
            self._guid_to_name_registry = {}
        # Keep original for compatibility if needed
        if not hasattr(self, "_object_name_registry"):
            self._object_name_registry = {}

        try:
            # Ensure the object is part of a document before getting GUID
            if not obj.GetDocument():
                self.log(
                    f"[C4D REG] ## Warning ##: Object '{obj.GetName()}' not in document, cannot get reliable GUID."
                )
                return  # Skip registration if not in doc

            obj_id = str(obj.GetGUID())
            actual_name = obj.GetName()

            if not obj_id or len(obj_id) < 10:  # Basic check for non-empty GUID
                self.log(
                    f"[C4D REG] ## Warning ##: Got potentially invalid GUID '{obj_id}' for object '{actual_name}'. Cannot register."
                )
                return

            if not requested_name:
                self.log(
                    f"[C4D REG] ## Warning ## Empty requested name provided for '{actual_name}', using actual name."
                )
                requested_name = actual_name

            # Prepare names for registry check (lower case)
            req_name_lower = requested_name.lower()
            act_name_lower = actual_name.lower()

            # Clean up potentially stale entries for these names in _name_to_guid_registry
            for name_lower in {req_name_lower, act_name_lower}:
                old_guid = self._name_to_guid_registry.pop(name_lower, None)
                if old_guid and old_guid != obj_id:
                    self.log(
                        f"[C4D REG] Cleaning old name->guid mapping: '{name_lower}' pointed to {old_guid}, now points to {obj_id}"
                    )
                    # Also remove the reverse mapping for the old GUID if it exists
                    old_reg_entry = self._guid_to_name_registry.get(old_guid)
                    if old_reg_entry:
                        old_req_lower_check = old_reg_entry.get(
                            "requested_name", ""
                        ).lower()
                        old_act_lower_check = old_reg_entry.get(
                            "actual_name", ""
                        ).lower()
                        if (
                            old_req_lower_check == name_lower
                            or old_act_lower_check == name_lower
                        ):
                            self._guid_to_name_registry.pop(old_guid, None)
                            self.log(
                                f"[C4D REG] Removed stale guid->name entry for {old_guid}"
                            )

            # Clean up potentially stale entry for this GUID in _guid_to_name_registry
            old_name_entry = self._guid_to_name_registry.pop(obj_id, None)
            if old_name_entry:
                # Remove old name mappings associated with this GUID from _name_to_guid_registry
                self._name_to_guid_registry.pop(
                    old_name_entry.get("requested_name", "").lower(), None
                )
                self._name_to_guid_registry.pop(
                    old_name_entry.get("actual_name", "").lower(), None
                )
                self.log(
                    f"[C4D REG] Cleaning old guid->name mapping for {obj_id} (was pointing to '{old_name_entry.get('actual_name')}')."
                )

            # Add the new mappings to the *new* registries
            self._name_to_guid_registry[req_name_lower] = obj_id
            if (
                act_name_lower != req_name_lower
            ):  # Avoid duplicate key if names are same
                self._name_to_guid_registry[act_name_lower] = obj_id

            self._guid_to_name_registry[obj_id] = {
                "requested_name": requested_name,
                "actual_name": actual_name,
            }

            # --- Keep Original Registry Logic (Optional - for strict backward compatibility) ---
            # If you need the old registry structure for some reason, keep these lines.
            # Otherwise, they can be removed once find_object_by_name is fully updated.
            self._object_name_registry[obj_id] = requested_name
            self._object_name_registry[requested_name] = obj_id
            # --- End Optional Original Registry ---

            self.log(
                f"[C4D REG] Registered: Req='{requested_name}', Act='{actual_name}', GUID={obj_id}"
            )

            # User Data part from original (keep as is)
            try:
                has_tag = False
                userdata = obj.GetUserDataContainer()
                if userdata:
                    for data_index in range(len(userdata)):
                        desc_entry = userdata[data_index]
                        # Check if it's a valid description element before accessing DESC_NAME
                        if (
                            isinstance(desc_entry, tuple)
                            and len(desc_entry) > c4d.DESC_NAME
                        ):  # Handle tuple structure
                            if desc_entry[c4d.DESC_NAME] == "mcp_original_name":
                                has_tag = True
                                break
                        elif hasattr(desc_entry, "__getitem__") and c4d.DESC_NAME < len(
                            desc_entry
                        ):  # Handle potential sequence access
                            if desc_entry[c4d.DESC_NAME] == "mcp_original_name":
                                has_tag = True
                                break

                if not has_tag:
                    bc = c4d.GetCustomDataTypeDefault(c4d.DTYPE_STRING)
                    if bc:
                        bc[c4d.DESC_NAME] = "mcp_original_name"
                        bc[c4d.DESC_SHORT_NAME] = "MCP Name"
                        element = obj.AddUserData(bc)
                        if element:
                            # Make sure element is a DescID before using it as an index
                            if isinstance(element, c4d.DescID):
                                obj[element] = requested_name
                                self.log(
                                    f"[C4D] Stored original name '{requested_name}' in object user data"
                                )
                            else:
                                # Handle case where AddUserData returns index directly (older C4D?)
                                try:
                                    descid_from_index = obj.GetUserDataContainer()[
                                        element
                                    ][c4d.DESC_ID]
                                    obj[descid_from_index] = requested_name
                                    self.log(
                                        f"[C4D] Stored original name '{requested_name}' in object user data (via index)"
                                    )
                                except Exception as e_ud_index:
                                    self.log(
                                        f"[C4D] ## Warning ##: AddUserData returned unexpected value '{element}', cannot set user data: {e_ud_index}"
                                    )

            except Exception as e:
                # Catch potential errors during GetUserDataContainer or AddUserData
                self.log(
                    f"[C4D] ## Warning ##: Could not add/check user data for original name: {str(e)}\n{traceback.format_exc()}"
                )

        except Exception as e:
            # Catch potential errors during GetGUID, GetName etc.
            failed_name = requested_name or (obj.GetName() if obj else "UnknownObject")
            self.log(
                f"[**ERROR**] Failed to register object '{failed_name}': {e}\n{traceback.format_exc()}"
            )

    def handle_render_preview_base64(self, frame=0, width=640, height=360):
        """SDK 2025-compliant base64 renderer with error resolution"""
        import c4d
        import base64
        import traceback

        def _execute_render():
            try:
                doc = c4d.documents.GetActiveDocument()
                if not doc:
                    return {"error": "No active document"}

                # 1. Camera Validation (Critical Fix)
                if not doc.GetActiveBaseDraw().GetSceneCamera(doc):
                    return {"error": "No active camera (create camera first)"}

                # 2. RenderData Protocol Fix (SDK §9.1.3)
                original_rd = doc.GetActiveRenderData()
                if not original_rd:
                    return {"error": "No render settings configured"}

                rd_clone = original_rd.GetClone(c4d.COPYFLAGS_NONE)
                if not rd_clone:
                    return {"error": "RenderData clone failed"}

                previous_time = doc.GetTime()
                try:
                    doc.InsertRenderData(rd_clone)
                    doc.SetActiveRenderData(rd_clone)  # Required activation

                    # 3. 2025-Specific Configuration
                    settings = rd_clone.GetData()
                    settings[c4d.RDATA_XRES] = width
                    settings[c4d.RDATA_YRES] = height
                    settings[c4d.RDATA_FRAMESEQUENCE] = (
                        c4d.RDATA_FRAMESEQUENCE_CURRENTFRAME
                    )

                    render_flags = c4d.RENDERFLAGS_EXTERNAL

                    # 5. Bitmap Initialization (SDK §11.2.3)
                    bmp = c4d.bitmaps.MultipassBitmap(width, height, c4d.COLORMODE_RGB)
                    bmp.AddChannel(True, True)  # Required alpha

                    # 6. Frame Synchronization
                    doc.SetTime(c4d.BaseTime(frame, doc.GetFps()))
                    doc.ExecutePasses(None, True, True, True, c4d.BUILDFLAGS_NONE)

                    # 7. Core Render Execution
                    result = c4d.documents.RenderDocument(
                        doc, settings, bmp, render_flags
                    )
                    if result != c4d.RENDERRESULT_OK:
                        return {
                            "error": f"Render failed: {self._render_code_to_str(result)}"
                        }

                    # 8. MemoryFile Handling Fix
                    mem_file = c4d.storage.MemoryFileStruct()
                    mem_file.SetMemoryWriteMode()
                    if bmp.Save(mem_file, c4d.FILTER_PNG) != c4d.IMAGERESULT_OK:
                        return {"error": "PNG encoding failed"}

                    data, _ = mem_file.GetData()
                    return {
                        "success": True,
                        "image_base64": f"data:image/png;base64,{base64.b64encode(data).decode()}",
                    }

                finally:
                    doc.SetTime(previous_time)
                    doc.SetActiveRenderData(original_rd)
                    # 9. Correct Resource Cleanup (SDK §9.1.4)
                    if rd_clone:
                        rd_clone.Remove()  # Fixed removal method
                    if "bmp" in locals():
                        bmp.FlushAll()
                    c4d.EventAdd()

            except Exception as e:
                return {"error": f"Render failure: {str(e)}"}

        return self.execute_on_main_thread(_execute_render, _timeout=120)

    def _render_code_to_str(self, code):
        """Convert Cinema4D render result codes to human-readable strings"""
        codes = {
            0: "Success",
            1: "Out of memory",
            2: "Command canceled",
            3: "Missing assets",
            4: "Rendering in progress",
            5: "Invalid document",
            6: "Version mismatch",
            7: "Network error",
            8: "Invalid parameters",
            9: "IO error",
        }
        return codes.get(code, f"Unknown error ({code})")

    def handle_modify_object(self, command):
        """Handle modify_object command with full property support, GUID option, and Camera params."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        properties = command.get("properties", {})
        if not properties:
            return {"error": "No properties provided to modify."}

        # --- Identifier Detection ---
        identifier = None
        use_guid = False
        if command.get("guid"):
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[MODIFY] Using GUID identifier: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            identifier_str = str(identifier)
            if "-" in identifier_str and len(identifier_str) > 30:
                use_guid = True
                self.log(f"[MODIFY] Identifier '{identifier}' looks like GUID.")
            else:
                use_guid = False
                self.log(f"[MODIFY] Using Name identifier: '{identifier}'")
        elif command.get("name"):
            identifier = command.get("name")
            use_guid = False
            self.log(f"[MODIFY] Using 'name' key as Name identifier: '{identifier}'")
        else:
            return {
                "error": "No object identifier ('guid', 'object_name', or 'name') provided."
            }

        # Find the object using the determined identifier and flag
        obj = self.find_object_by_name(doc, identifier, use_guid=use_guid)
        if obj is None:
            search_type = "GUID" if use_guid else "Name"
            return {
                "error": f"Object '{identifier}' (searched by {search_type}) not found."
            }

        # Apply modifications
        modified = {}
        name_before = obj.GetName()
        something_changed = False
        obj_type = obj.GetType()  # Get type for specific param handling

        try:
            doc.StartUndo()  # Start undo block

            # Position
            pos_val = properties.get("position")
            if isinstance(pos_val, list) and len(pos_val) >= 3:
                try:
                    new_pos = c4d.Vector(
                        float(pos_val[0]), float(pos_val[1]), float(pos_val[2])
                    )
                    if obj.GetAbsPos() != new_pos:
                        obj.SetAbsPos(new_pos)
                        modified["position"] = [new_pos.x, new_pos.y, new_pos.z]
                        something_changed = True
                except (ValueError, TypeError) as e:
                    self.log(f"Warning: Invalid position value '{pos_val}': {e}")

            # Rotation
            rot_val = properties.get("rotation")
            if isinstance(rot_val, list) and len(rot_val) >= 3:
                try:
                    new_rot_deg = [float(r) for r in rot_val[:3]]
                    new_rot_rad = c4d.Vector(
                        *[c4d.utils.DegToRad(r) for r in new_rot_deg]
                    )
                    obj.SetAbsRot(new_rot_rad)
                    modified["rotation"] = new_rot_deg
                    something_changed = True
                except (ValueError, TypeError) as e:
                    self.log(f"Warning: Invalid rotation value '{rot_val}': {e}")

            # Scale
            scale_val = properties.get("scale")
            if isinstance(scale_val, list) and len(scale_val) >= 3:
                try:
                    new_scale = c4d.Vector(
                        float(scale_val[0]), float(scale_val[1]), float(scale_val[2])
                    )
                    if obj.GetAbsScale() != new_scale:
                        obj.SetAbsScale(new_scale)
                        modified["scale"] = [new_scale.x, new_scale.y, new_scale.z]
                        something_changed = True
                except (ValueError, TypeError) as e:
                    self.log(f"Warning: Invalid scale value '{scale_val}': {e}")

            # Color
            color_val = properties.get("color")
            if isinstance(color_val, list) and len(color_val) >= 3:
                try:
                    new_color = c4d.Vector(
                        max(0.0, min(1.0, float(color_val[0]))),
                        max(0.0, min(1.0, float(color_val[1]))),
                        max(0.0, min(1.0, float(color_val[2]))),
                    )
                    if (
                        obj.IsCorrectType(c4d.Opoint)
                        or obj.IsCorrectType(c4d.Opolygon)
                        or obj.IsCorrectType(c4d.Ospline)
                        or obj.IsCorrectType(c4d.Onull)
                    ):
                        if (
                            obj.GetParameter(c4d.DescID(c4d.ID_BASEOBJECT_COLOR))[1]
                            != new_color
                        ):  # Safer comparison
                            obj[c4d.ID_BASEOBJECT_USECOLOR] = (
                                c4d.ID_BASEOBJECT_USECOLOR_ON
                            )
                            obj[c4d.ID_BASEOBJECT_COLOR] = new_color
                            modified["color"] = [new_color.x, new_color.y, new_color.z]
                            something_changed = True
                    else:
                        self.log(
                            f"Warning: Cannot set display color for object type {obj.GetType()} ('{name_before}')"
                        )
                except (ValueError, TypeError, AttributeError) as e:
                    self.log(f"Warning: Error setting color for '{name_before}': {e}")

            # Primitive Size
            size = properties.get("size")
            if isinstance(size, list) and len(size) > 0:
                obj_type = obj.GetType()
                size_applied = False
                new_size_applied = []
                try:
                    safe_size = [float(s) for s in size if s is not None]
                    if not safe_size:
                        raise ValueError("No valid numeric sizes")
                    sx, sy, sz = (
                        safe_size[0],
                        safe_size[1] if len(safe_size) > 1 else safe_size[0],
                        safe_size[2] if len(safe_size) > 2 else safe_size[0],
                    )

                    if obj_type == c4d.Ocube:
                        new_val = c4d.Vector(sx, sy, sz)
                        current = obj[c4d.PRIM_CUBE_LEN]
                        setter = lambda v: obj.SetParameter(
                            c4d.DescID(c4d.PRIM_CUBE_LEN), v, c4d.DESCFLAGS_SET_NONE
                        )
                        params = [sx, sy, sz]

                    elif obj_type == c4d.Osphere:
                        new_val = sx / 2.0
                        current = obj[c4d.PRIM_SPHERE_RAD]
                        setter = lambda v: obj.SetParameter(
                            c4d.DescID(c4d.PRIM_SPHERE_RAD), v, c4d.DESCFLAGS_SET_NONE
                        )
                        params = [sx]

                    elif obj_type == c4d.Ocone:
                        new_val = (sx / 2.0, sy)
                        current = (obj[c4d.PRIM_CONE_BRAD], obj[c4d.PRIM_CONE_HEIGHT])
                        setter = lambda v: obj.SetParameters(
                            {
                                c4d.DescID(c4d.PRIM_CONE_BRAD): v[0],
                                c4d.DescID(c4d.PRIM_CONE_HEIGHT): v[1],
                            }
                        )
                        params = [sx, sy]

                    elif obj_type == c4d.Ocylinder:
                        new_val = (sx / 2.0, sy)
                        current = (
                            obj[c4d.PRIM_CYLINDER_RADIUS],
                            obj[c4d.PRIM_CYLINDER_HEIGHT],
                        )
                        setter = lambda v: obj.SetParameters(
                            {
                                c4d.DescID(c4d.PRIM_CYLINDER_RADIUS): v[0],
                                c4d.DescID(c4d.PRIM_CYLINDER_HEIGHT): v[1],
                            }
                        )
                        params = [sx, sy]

                    elif obj_type == c4d.Oplane:
                        new_val = (sx, sy)
                        current = (
                            obj[c4d.PRIM_PLANE_WIDTH],
                            obj[c4d.PRIM_PLANE_HEIGHT],
                        )
                        setter = lambda v: obj.SetParameters(
                            {
                                c4d.DescID(c4d.PRIM_PLANE_WIDTH): v[0],
                                c4d.DescID(c4d.PRIM_PLANE_HEIGHT): v[1],
                            }
                        )
                        params = [sx, sy]
                    # Add other primitives here if needed...
                    else:
                        new_val = None
                        current = None
                        setter = None
                        params = None  # Indicate not applicable

                    if setter and new_val is not None and current != new_val:
                        setter(new_val)
                        size_applied = True
                        new_size_applied = params

                    if size_applied:
                        modified["size"] = new_size_applied
                        something_changed = True
                    elif size:
                        self.log(
                            f"Info: 'size' prop not applicable to type {obj_type} ('{name_before}')"
                        )
                except Exception as e_size:
                    self.log(
                        f"Warning: Error modifying size for {name_before}: {e_size}"
                    )

            # --- NEW: Camera Specific Properties ---
            elif obj_type == c4d.Ocamera:
                bc = obj.GetDataInstance()
                if bc:
                    focal_length = properties.get("focal_length")
                    if focal_length is not None:
                        try:
                            val = float(focal_length)
                            focus_id = getattr(
                                c4d, "CAMERAOBJECT_FOCUS", c4d.CAMERA_FOCUS
                            )
                            if bc[focus_id] != val:
                                bc[focus_id] = val
                                modified["focal_length"] = val
                                something_changed = True
                        except (ValueError, TypeError, AttributeError) as e:
                            self.log(
                                f"Warning: Failed to set focal_length '{focal_length}': {e}"
                            )

                    focus_distance = properties.get("focus_distance")
                    if focus_distance is not None:
                        try:
                            val = float(focus_distance)
                            dist_id = getattr(
                                c4d, "CAMERAOBJECT_TARGETDISTANCE", None
                            )  # ID for focus distance
                            if dist_id and bc[dist_id] != val:
                                bc[dist_id] = val
                                modified["focus_distance"] = val
                                something_changed = True
                            elif not dist_id:
                                self.log(
                                    "Warning: CAMERAOBJECT_TARGETDISTANCE parameter not found."
                                )
                        except (ValueError, TypeError, AttributeError) as e:
                            self.log(
                                f"Warning: Failed to set focus_distance '{focus_distance}': {e}"
                            )
                else:
                    self.log(
                        f"Warning: Could not get BaseContainer for camera '{name_before}'"
                    )

            # Rename - process *after* other properties in case identifier was 'name'
            requested_new_name = properties.get("name")
            if isinstance(requested_new_name, str):
                new_name_stripped = requested_new_name.strip()
                if new_name_stripped and new_name_stripped != name_before:
                    self.log(
                        f"[MODIFY] Renaming '{name_before}' to '{new_name_stripped}'"
                    )
                    obj.SetName(new_name_stripped)
                    name_after_rename = obj.GetName()
                    modified["name"] = {
                        "from": name_before,
                        "requested": new_name_stripped,
                        "to": name_after_rename,
                    }
                    something_changed = True
                    self.register_object_name(
                        obj, new_name_stripped
                    )  # Register with requested new name

            # Finalize
            if something_changed:
                doc.AddUndo(c4d.UNDOTYPE_CHANGE, obj)
                c4d.EventAdd()
            else:
                self.log(f"No modifications applied to '{name_before}'")

            doc.EndUndo()  # End undo block

            # Contextual Return
            final_name = obj.GetName()
            guid = str(obj.GetGUID())
            pos_vec = obj.GetAbsPos()
            rot_vec_rad = obj.GetAbsRot()
            scale_vec = obj.GetAbsScale()

            if "name" not in modified and final_name != name_before:
                self.log(
                    f"Warning: Object name changed unexpectedly from '{name_before}' to '{final_name}'. Updating registry."
                )
                self.register_object_name(obj, name_before)

            return {
                "object": {
                    "requested_identifier": identifier,
                    "was_guid": use_guid,
                    "actual_name": final_name,
                    "guid": guid,
                    "name_before": name_before,
                    "modified_properties": modified,
                    "current_position": [pos_vec.x, pos_vec.y, pos_vec.z],
                    "current_rotation": [
                        c4d.utils.RadToDeg(r)
                        for r in [rot_vec_rad.x, rot_vec_rad.y, rot_vec_rad.z]
                    ],
                    "current_scale": [scale_vec.x, scale_vec.y, scale_vec.z],
                }
            }

        except Exception as e:
            if doc and doc.IsUndoEnabled():
                doc.EndUndo()  # Ensure undo ended
            error_msg = f"Unexpected error modifying object '{name_before}': {str(e)}"
            self.log(f"[**ERROR**] {error_msg}\n{traceback.format_exc()}")
            return {"error": error_msg, "traceback": traceback.format_exc()}

    def handle_apply_material(self, command):
        """Handle apply_material command with GUID support."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        material_name = command.get("material_name", "")
        identifier = None
        use_guid = False

        # --- GUID Detection Improved ---
        if command.get("guid"):
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[APPLY MAT] Using GUID identifier: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            if "-" in str(identifier) and len(str(identifier)) > 30:
                self.log(
                    f"[APPLY MAT] Identifier '{identifier}' looks like GUID, treating as GUID."
                )
                use_guid = True
            else:
                use_guid = False
                self.log(f"[APPLY MAT] Using Name identifier: '{identifier}'")
        else:
            return {"error": "No object identifier ('guid' or 'object_name') provided."}

        # Find object
        obj = self.find_object_by_name(doc, identifier, use_guid=use_guid)
        if obj is None:
            search_type = "GUID" if use_guid else "Name"
            return {
                "error": f"Object '{identifier}' (searched by {search_type}) not found."
            }

        # Find material
        mat = self._find_material_by_name(doc, material_name)
        if mat is None:
            return {"error": f"Material not found: {material_name}"}

        material_type = command.get("material_type", "standard").lower()
        projection_type = command.get("projection_type", "cubic").lower()
        auto_uv = command.get("auto_uv", False)
        procedural = command.get("procedural", False)

        try:
            doc.StartUndo()

            # Create and configure texture tag
            tag = c4d.TextureTag()
            if not tag:
                raise RuntimeError("Failed to create TextureTag")
            tag.SetMaterial(mat)

            proj_map = {
                "cubic": c4d.TEXTURETAG_PROJECTION_CUBIC,
                "spherical": c4d.TEXTURETAG_PROJECTION_SPHERICAL,
                "flat": c4d.TEXTURETAG_PROJECTION_FLAT,
                "cylindrical": c4d.TEXTURETAG_PROJECTION_CYLINDRICAL,
                "frontal": c4d.TEXTURETAG_PROJECTION_FRONTAL,
                "uvw": c4d.TEXTURETAG_PROJECTION_UVW,
            }
            tag[c4d.TEXTURETAG_PROJECTION] = proj_map.get(
                projection_type, c4d.TEXTURETAG_PROJECTION_UVW
            )

            obj.InsertTag(tag)
            doc.AddUndo(c4d.UNDOTYPE_NEW, tag)

            # Auto UV generation
            if auto_uv:
                self.log(
                    f"[APPLY MAT] Attempting auto UV generation for '{obj.GetName()}'"
                )
                try:
                    if obj.IsInstanceOf(c4d.Opolygon):
                        uvw_tag = obj.GetTag(c4d.Tuvw)
                        if not uvw_tag:
                            uvw_tag = obj.MakeTag(c4d.Tuvw)
                            if uvw_tag:
                                doc.AddUndo(c4d.UNDOTYPE_NEW, uvw_tag)
                            else:
                                self.log("Warning: Failed to create UVW tag.")

                        if uvw_tag:
                            c4d.plugins.CallCommand(12205)  # Optimal Cubic Mapping
                            self.log("Executed Optimal (Cubic) UV mapping command.")
                        else:
                            self.log(
                                "Warning: Could not get or create UVW tag for auto UV."
                            )
                    else:
                        self.log(
                            f"Warning: Auto UV skipped, object '{obj.GetName()}' not a polygon."
                        )
                except Exception as e_uv:
                    self.log(
                        f"[**ERROR**] Error during auto UV generation: {str(e_uv)}"
                    )

            # Handle Redshift
            if (
                material_type == "redshift"
                and hasattr(c4d, "modules")
                and hasattr(c4d.modules, "redshift")
            ):
                self.log(
                    f"[APPLY MAT] Checking Redshift setup for material '{mat.GetName()}'"
                )
                try:
                    redshift = c4d.modules.redshift
                    rs_id = getattr(c4d, "ID_REDSHIFT_MATERIAL", 1036224)

                    if mat.GetType() != rs_id:
                        self.log(
                            f"Converting material '{mat.GetName()}' to Redshift (ID: {rs_id})"
                        )
                        rs_mat = c4d.BaseMaterial(rs_id)
                        if not rs_mat:
                            raise RuntimeError("Failed to create Redshift material")

                        rs_mat.SetName(f"RS_{mat.GetName()}")
                        doc.InsertMaterial(rs_mat)
                        doc.AddUndo(c4d.UNDOTYPE_NEW, rs_mat)

                        try:
                            if hasattr(c4d, "REDSHIFT_MATERIAL_DIFFUSE_COLOR"):
                                rs_mat[c4d.REDSHIFT_MATERIAL_DIFFUSE_COLOR] = mat[
                                    c4d.MATERIAL_COLOR_COLOR
                                ]
                        except Exception as e_color_copy:
                            self.log(
                                f"Warning: Could not copy color during RS conversion: {e_color_copy}"
                            )

                        try:
                            import maxon

                            ns_id = maxon.Id(
                                "com.redshift3d.redshift4c4d.class.nodespace"
                            )
                            node_rs_mat = c4d.NodeMaterial(rs_mat)
                            if node_rs_mat and not node_rs_mat.HasSpace(ns_id):
                                node_rs_mat.CreateDefaultGraph(ns_id)
                                self.log("Created default Redshift node graph.")
                        except Exception as e_graph:
                            self.log(
                                f"Warning: Failed to create Redshift graph: {e_graph}"
                            )

                        if procedural:
                            try:
                                node_space = redshift.GetRSMaterialNodeSpace(rs_mat)
                                root = redshift.GetRSMaterialRootShader(rs_mat)
                                if node_space and root:
                                    tex_node = (
                                        redshift.RSMaterialNodeCreator.CreateNode(
                                            node_space,
                                            redshift.RSMaterialNodeType.TEXTURE,
                                            "RS::TextureNode",
                                        )
                                    )
                                    if tex_node:
                                        tex_node[redshift.TEXTURE_TYPE] = (
                                            redshift.TEXTURE_NOISE
                                        )
                                        redshift.CreateConnectionBetweenNodes(
                                            node_space,
                                            tex_node,
                                            "outcolor",
                                            root,
                                            "diffuse_color",
                                        )
                                        self.log(
                                            "Connected procedural Noise node to diffuse color."
                                        )
                                    else:
                                        self.log(
                                            "Warning: Failed to create procedural texture node."
                                        )
                            except Exception as e_proc:
                                self.log(
                                    f"Warning: Error setting up procedural RS nodes: {e_proc}"
                                )

                        tag.SetMaterial(rs_mat)
                        mat = rs_mat
                        doc.AddUndo(c4d.UNDOTYPE_CHANGE, tag)
                        self.log(
                            f"Swapped tag to use new Redshift material '{rs_mat.GetName()}'"
                        )

                except Exception as e_rs_setup:
                    self.log(
                        f"[**ERROR**] Error during Redshift setup: {str(e_rs_setup)}"
                    )

            doc.EndUndo()
            c4d.EventAdd()

            return {
                "success": True,
                "message": f"Applied material '{mat.GetName()}' to object '{obj.GetName()}'.",
                "object_name": obj.GetName(),
                "object_guid": str(obj.GetGUID()),
                "material_name": mat.GetName(),
                "material_type_id": mat.GetType(),
                "projection": projection_type,
                "auto_uv_attempted": auto_uv,
            }

        except Exception as e:
            doc.EndUndo()
            err = f"Error applying material '{material_name}' to '{obj.GetName()}': {str(e)}"
            self.log(f"[**ERROR**] {err}\n{traceback.format_exc()}")
            return {"error": err, "traceback": traceback.format_exc()}

    # def handle_render_to_file(self, doc, frame, width, height, output_path=None):
    #     """Render a frame to file, with optional base64 and fallback output path."""
    #     import os
    #     import tempfile
    #     import time
    #     import base64
    #     import c4d.storage
    #     import traceback

    #     try:
    #         start_time = time.time()

    #         # Clone active render settings
    #         render_data = doc.GetActiveRenderData()
    #         if not render_data:
    #             return {"error": "No active RenderData found"}

    #         rd_clone = render_data.GetClone()
    #         if not rd_clone:
    #             return {"error": "Failed to clone render settings"}

    #         # Update render settings
    #         settings = rd_clone.GetData()
    #         settings[c4d.RDATA_XRES] = float(width)
    #         settings[c4d.RDATA_YRES] = float(height)
    #         settings[c4d.RDATA_PATH] = output_path or os.path.join(
    #             tempfile.gettempdir(), "temp_render_output.png"
    #         )

    #         settings[c4d.RDATA_RENDERENGINE] = c4d.RDATA_RENDERENGINE_STANDARD
    #         settings[c4d.RDATA_FRAMESEQUENCE] = c4d.RDATA_FRAMESEQUENCE_CURRENTFRAME
    #         settings[c4d.RDATA_SAVEIMAGE] = False

    #         # render_data.SetData(settings)
    #         # Create temp RenderData container
    #         # Insert actual RenderData object into the scene with settings
    #         temp_rd = c4d.documents.RenderData()
    #         temp_rd.SetData(settings)
    #         doc.InsertRenderData(temp_rd)

    #         # Update document time/frame
    #         if isinstance(frame, dict):
    #             frame = frame.get("frame", 0)
    #         doc.SetTime(c4d.BaseTime(frame, doc.GetFps()))

    #         doc.ExecutePasses(None, True, True, True, c4d.BUILDFLAGS_NONE)

    #         # Create target bitmap
    #         bmp = c4d.bitmaps.BaseBitmap()
    #         if not bmp.Init(int(width), int(height)):
    #             return {"error": "Failed to initialize bitmap"}

    #         self.log(f"[RENDER] Rendering frame {frame} at {width}x{height}...")
    #         self.log(f"[RENDER DEBUG] Using RenderData name: {temp_rd.GetName()}")

    #         self.log(
    #             f"[RENDER DEBUG] Width: {settings[c4d.RDATA_XRES]}, Height: {settings[c4d.RDATA_YRES]}"
    #         )

    #         # Render to bitmap
    #         result = c4d.documents.RenderDocument(
    #             doc,
    #             temp_rd.GetData(),
    #             bmp,
    #             c4d.RENDERFLAGS_EXTERNAL | c4d.RENDERFLAGS_NODOCUMENTCLONE,
    #             None,
    #         )

    #         if not result:
    #             self.log("[RENDER] RenderDocument returned False")
    #             return {"error": "RenderDocument failed"}

    #         # Fallback path if needed
    #         if not output_path:
    #             doc_name = doc.GetDocumentName() or "untitled"
    #             if doc_name.lower().endswith(".c4d"):
    #                 doc_name = doc_name[:-4]
    #             base_dir = doc.GetDocumentPath() or tempfile.gettempdir()
    #             output_path = os.path.join(base_dir, f"{doc_name}_snapshot_{frame}.png")

    #         # Choose format based on extension
    #         ext = os.path.splitext(output_path)[1].lower()
    #         format_map = {
    #             ".png": c4d.FILTER_PNG,
    #             ".jpg": c4d.FILTER_JPG,
    #             ".jpeg": c4d.FILTER_JPG,
    #             ".tif": c4d.FILTER_TIF,
    #             ".tiff": c4d.FILTER_TIF,
    #         }
    #         format_id = format_map.get(ext, c4d.FILTER_PNG)

    #         # Save image to file
    #         if not bmp.Save(output_path, format_id):
    #             self.log(f"[RENDER] Failed to save bitmap to file: {output_path}")
    #             return {"error": f"Failed to save image to: {output_path}"}

    #         # Optionally encode to base64 if PNG
    #         image_base64 = None
    #         if format_id == c4d.FILTER_PNG:
    #             mem_file = c4d.storage.MemoryFileWrite()
    #             if mem_file.Open(1024 * 1024):
    #                 if bmp.Save(mem_file, c4d.FILTER_PNG):
    #                     raw_bytes = mem_file.GetValue()
    #                     image_base64 = base64.b64encode(raw_bytes).decode("utf-8")
    #                     self.log("[RENDER] Base64 preview generated")
    #                 mem_file.Close()

    #         elapsed = round(time.time() - start_time, 3)

    #         return {
    #             "success": True,
    #             "frame": frame,
    #             "resolution": f"{width}x{height}",
    #             "output_path": output_path,
    #             "file_exists": os.path.exists(output_path),
    #             "image_base64": image_base64,
    #             "render_time": elapsed,
    #         }

    #     except Exception as e:
    #         self.log("[RENDER ] Exception during render_to_file")
    #         self.log(traceback.format_exc())

    #         return {"error": f"Exception during render: {str(e)}"}

    def handle_snapshot_scene(self, command=None):
        """
        Generates a snapshot: object list + base64 preview render.
        Uses the corrected core render logic via handle_render_preview_base64.
        """
        if command and (command.get("file_path") or command.get("include_assets")):
            return {"error": "Snapshot is in-memory only. Use save_scene for files."}
        doc = self.document

        frame = doc.GetTime().GetFrame(doc.GetFps())
        width, height = 640, 360

        self.log(f"[C4D SNAPSHOT] Generating snapshot for frame {frame}...")

        # 1. List objects
        object_data = self.handle_list_objects()  # Runs via execute_on_main_thread
        objects = object_data.get("objects", [])

        # 2. Render preview - uses handle_render_preview_base64 which now uses corrected core logic
        render_command = {"width": width, "height": height, "frame": frame}
        render_result = self.handle_render_preview_base64(
            **render_command
        )  # Runs via execute_on_main_thread

        render_info = {}
        if render_result and render_result.get("success"):
            render_info = {
                "frame": render_result.get("frame", frame),
                "resolution": f"{render_result.get('width', width)}x{render_result.get('height', height)}",
                "image_base64": render_result.get("image_base64"),
                "render_time": render_result.get("render_time", 0.0),
                "format": render_result.get("format", "png"),
                "success": True,
            }
            self.log(f"[C4D SNAPSHOT] Render successful.")
        else:
            error_msg = render_result.get("error", "Unknown rendering error")
            render_info = {"error": error_msg, "success": False}
            self.log(f"[C4D SNAPSHOT] Render failed: {error_msg}")
            # Include traceback from render result if available
            if isinstance(render_result, dict) and "traceback" in render_result:
                render_info["traceback"] = render_result["traceback"]

        if not render_info["success"]:
            return {"error": render_info["error"]}
        # 3. Return combined result
        return {
            "objects": objects,
            "render": render_info,
        }

    def handle_set_keyframe(self, command):
        """Set a keyframe on an object, supporting both GUID and name lookup."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        # --- Identifier Detection ---
        identifier = None
        use_guid = False
        if command.get("guid"):
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[KEYFRAME] Using GUID identifier: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            if "-" in str(identifier) and len(str(identifier)) > 30:
                use_guid = True
                self.log(
                    f"[KEYFRAME] Identifier '{identifier}' looks like GUID, treating as GUID."
                )
            else:
                use_guid = False
                self.log(f"[KEYFRAME] Using Name identifier: '{identifier}'")
        else:
            identifier = command.get("name")
            if identifier:
                use_guid = False
                self.log(
                    f"[KEYFRAME] Using 'name' key as Name identifier: '{identifier}'"
                )
            else:
                return {
                    "error": "No object identifier ('guid', 'object_name', or 'name') provided."
                }

        # Find object
        obj = self.find_object_by_name(doc, identifier, use_guid=use_guid)
        if obj is None:
            search_type = "GUID" if use_guid else "Name"
            return {
                "error": f"Object '{identifier}' (searched by {search_type}) not found for keyframing."
            }

        # --- Property, Frame, and Value ---
        property_type = (
            command.get("property_type") or command.get("property") or "position"
        ).lower()
        frame = command.get("frame", doc.GetTime().GetFrame(doc.GetFps()))
        value = command.get("value")
        if value is None:
            return {"error": "No 'value' provided for keyframe."}

        try:
            frame = int(frame)
        except (ValueError, TypeError):
            return {"error": f"Invalid frame: {frame}"}

        try:
            # --- Handle Different Property Types ---
            if "." in property_type:
                # Vector component property (e.g., position.x)
                parts = property_type.split(".")
                if len(parts) != 2:
                    return {
                        "error": f"Invalid property format: '{property_type}'. Use 'position.x' etc."
                    }

                base_property, component = parts
                property_map = {
                    "position": c4d.ID_BASEOBJECT_POSITION,
                    "rotation": c4d.ID_BASEOBJECT_ROTATION,
                    "scale": c4d.ID_BASEOBJECT_SCALE,
                    "color": c4d.LIGHT_COLOR if obj.GetType() == c4d.Olight else None,
                }
                component_map = {
                    "x": c4d.VECTOR_X,
                    "y": c4d.VECTOR_Y,
                    "z": c4d.VECTOR_Z,
                    "r": c4d.VECTOR_X,
                    "g": c4d.VECTOR_Y,
                    "b": c4d.VECTOR_Z,
                }

                if (
                    base_property not in property_map
                    or property_map[base_property] is None
                ):
                    return {
                        "error": f"Unsupported/invalid base property '{base_property}' for object type."
                    }
                if component not in component_map:
                    return {
                        "error": f"Unsupported component '{component}'. Use x, y, z, r, g, or b."
                    }

                if isinstance(value, list):
                    value = value[0] if value else 0.0

                result = self._set_vector_component_keyframe(
                    obj,
                    frame,
                    property_map[base_property],
                    component_map[component],
                    float(value),
                    base_property,
                    component,
                )
                if not result:
                    return {"error": f"Failed to set {property_type} keyframe"}

            elif property_type in ["position", "rotation", "scale"]:
                # Full vector properties
                property_ids = {
                    "position": c4d.ID_BASEOBJECT_POSITION,
                    "rotation": c4d.ID_BASEOBJECT_ROTATION,
                    "scale": c4d.ID_BASEOBJECT_SCALE,
                }

                if isinstance(value, (int, float)):
                    value = [float(value)] * 3
                elif isinstance(value, list):
                    if len(value) == 1:
                        value = [float(value[0])] * 3
                    elif len(value) == 2:
                        value = [float(value[0]), float(value[1]), 0.0]
                    elif len(value) > 3:
                        value = [float(v) for v in value[:3]]
                    else:
                        value = [float(v) for v in value]
                else:
                    return {
                        "error": f"{property_type.capitalize()} value must be a number or a list [x,y,z]."
                    }

                if len(value) != 3:
                    return {
                        "error": f"{property_type.capitalize()} value must have 3 components."
                    }

                result = self._set_vector_keyframe(
                    obj, frame, property_ids[property_type], value, property_type
                )
                if not result:
                    return {"error": f"Failed to set {property_type} keyframe"}

            elif obj.GetType() == c4d.Olight and property_type in [
                "intensity",
                "color",
            ]:
                if property_type == "intensity":
                    if isinstance(value, list):
                        value = value[0] if value else 0.0
                    result = self._set_scalar_keyframe(
                        obj,
                        frame,
                        c4d.LIGHT_BRIGHTNESS,
                        c4d.DTYPE_REAL,
                        float(value) / 100.0,
                        "intensity",
                    )
                    if not result:
                        return {"error": "Failed to set intensity keyframe"}

                elif property_type == "color":
                    if not isinstance(value, list) or len(value) < 3:
                        return {"error": "Color must be a list [r,g,b]."}
                    result = self._set_vector_keyframe(
                        obj, frame, c4d.LIGHT_COLOR, value[:3], "color"
                    )
                    if not result:
                        return {"error": "Failed to set color keyframe"}

            else:
                return {
                    "error": f"Unsupported property type '{property_type}' for object '{obj.GetName()}'."
                }

            # --- Success ---
            return {
                "keyframe_set": {
                    "object_name": obj.GetName(),
                    "object_guid": str(obj.GetGUID()),
                    "property": property_type,
                    "value_set": value,
                    "frame": frame,
                    "success": True,
                }
            }

        except Exception as e:
            self.log(
                f"[**ERROR**] Error setting keyframe: {str(e)}\n{traceback.format_exc()}"
            )
            return {
                "error": f"Error setting keyframe: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def _set_position_keyframe(self, obj, frame, position):
        """Set a position keyframe for an object at a specific frame.

        Args:
            obj: The Cinema 4D object to keyframe
            frame: The frame number
            position: A list of [x, y, z] coordinates

        Returns:
            True if successful, False otherwise
        """
        if not obj or not isinstance(position, list) or len(position) < 3:
            self.log(f"[C4D KEYFRAME] Invalid object or position for keyframe")
            return False

        try:
            # Get the active document and time
            doc = c4d.documents.GetActiveDocument()

            # Log what we're doing
            self.log(
                f"[C4D KEYFRAME] Setting position keyframe for {obj.GetName()} at frame {frame} to {position}"
            )

            # Create the position vector from the list
            pos = c4d.Vector(position[0], position[1], position[2])

            # Set the object's position
            obj.SetAbsPos(pos)

            # Create track or get existing track for position
            track_x = obj.FindCTrack(
                c4d.DescID(
                    c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                    c4d.DescLevel(c4d.VECTOR_X, c4d.DTYPE_REAL, 0),
                )
            )
            if track_x is None:
                track_x = c4d.CTrack(
                    obj,
                    c4d.DescID(
                        c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                        c4d.DescLevel(c4d.VECTOR_X, c4d.DTYPE_REAL, 0),
                    ),
                )
                obj.InsertTrackSorted(track_x)

            track_y = obj.FindCTrack(
                c4d.DescID(
                    c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                    c4d.DescLevel(c4d.VECTOR_Y, c4d.DTYPE_REAL, 0),
                )
            )
            if track_y is None:
                track_y = c4d.CTrack(
                    obj,
                    c4d.DescID(
                        c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                        c4d.DescLevel(c4d.VECTOR_Y, c4d.DTYPE_REAL, 0),
                    ),
                )
                obj.InsertTrackSorted(track_y)

            track_z = obj.FindCTrack(
                c4d.DescID(
                    c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                    c4d.DescLevel(c4d.VECTOR_Z, c4d.DTYPE_REAL, 0),
                )
            )
            if track_z is None:
                track_z = c4d.CTrack(
                    obj,
                    c4d.DescID(
                        c4d.DescLevel(c4d.ID_BASEOBJECT_POSITION, c4d.DTYPE_VECTOR, 0),
                        c4d.DescLevel(c4d.VECTOR_Z, c4d.DTYPE_REAL, 0),
                    ),
                )
                obj.InsertTrackSorted(track_z)

            # Create time object for the keyframe
            time = c4d.BaseTime(frame, doc.GetFps())

            # Set the keyframes for each axis
            curve_x = track_x.GetCurve()
            key_x = curve_x.AddKey(time)
            if key_x is not None and key_x["key"] is not None:
                key_x["key"].SetValue(curve_x, position[0])

            curve_y = track_y.GetCurve()
            key_y = curve_y.AddKey(time)
            if key_y is not None and key_y["key"] is not None:
                key_y["key"].SetValue(curve_y, position[1])

            curve_z = track_z.GetCurve()
            key_z = curve_z.AddKey(time)
            if key_z is not None and key_z["key"] is not None:
                key_z["key"].SetValue(curve_z, position[2])

            # Update the document
            c4d.EventAdd()

            self.log(
                f"[C4D KEYFRAME] Successfully set keyframe for {obj.GetName()} at frame {frame}"
            )
            return True

        except Exception as e:
            self.log(f"[C4D KEYFRAME] Error setting position keyframe: {str(e)}")
            return False

    def _set_vector_keyframe(self, obj, frame, property_id, value, property_name):
        """Set a keyframe for a vector property of an object.

        Args:
            obj: The Cinema 4D object to keyframe
            frame: The frame number
            property_id: The ID of the property (e.g., c4d.ID_BASEOBJECT_POSITION)
            value: A list of [x, y, z] values
            property_name: Name of the property for logging

        Returns:
            True if successful, False otherwise
        """
        if not obj or not isinstance(value, list) or len(value) < 3:
            self.log(
                f"[C4D KEYFRAME] Invalid object or {property_name} value for keyframe"
            )
            return False

        try:
            # Get the active document and time
            doc = c4d.documents.GetActiveDocument()

            # Log what we're doing
            self.log(
                f"[C4D KEYFRAME] Setting {property_name} keyframe for {obj.GetName()} at frame {frame} to {value}"
            )

            # Create the vector from the list
            vec = c4d.Vector(value[0], value[1], value[2])

            # Set the object's property value based on property type
            if property_id == c4d.ID_BASEOBJECT_POSITION:
                obj.SetAbsPos(vec)
            elif property_id == c4d.ID_BASEOBJECT_ROTATION:
                # Convert degrees to radians for rotation
                rot_rad = c4d.Vector(
                    c4d.utils.DegToRad(value[0]),
                    c4d.utils.DegToRad(value[1]),
                    c4d.utils.DegToRad(value[2]),
                )
                obj.SetRotation(rot_rad)
            elif property_id == c4d.ID_BASEOBJECT_SCALE:
                obj.SetScale(vec)
            elif property_id == c4d.LIGHT_COLOR:
                obj[c4d.LIGHT_COLOR] = vec

            # Component IDs for vector properties
            component_ids = [c4d.VECTOR_X, c4d.VECTOR_Y, c4d.VECTOR_Z]
            component_names = ["X", "Y", "Z"]

            # Create tracks and set keyframes for each component
            for i, component_id in enumerate(component_ids):
                # Create or get track for this component
                track = obj.FindCTrack(
                    c4d.DescID(
                        c4d.DescLevel(property_id, c4d.DTYPE_VECTOR, 0),
                        c4d.DescLevel(component_id, c4d.DTYPE_REAL, 0),
                    )
                )

                if track is None:
                    track = c4d.CTrack(
                        obj,
                        c4d.DescID(
                            c4d.DescLevel(property_id, c4d.DTYPE_VECTOR, 0),
                            c4d.DescLevel(component_id, c4d.DTYPE_REAL, 0),
                        ),
                    )
                    obj.InsertTrackSorted(track)

                # Create time object for the keyframe
                time = c4d.BaseTime(frame, doc.GetFps())

                # Set the keyframe
                curve = track.GetCurve()
                key = curve.AddKey(time)

                # Convert rotation values from degrees to radians if necessary
                component_value = value[i]
                if property_id == c4d.ID_BASEOBJECT_ROTATION:
                    component_value = c4d.utils.DegToRad(component_value)

                if key is not None and key["key"] is not None:
                    key["key"].SetValue(curve, component_value)
                    self.log(
                        f"[C4D KEYFRAME] Set {property_name}.{component_names[i]} keyframe to {value[i]}"
                    )

            # Update the document
            c4d.EventAdd()

            self.log(
                f"[C4D KEYFRAME] Successfully set {property_name} keyframe for {obj.GetName()} at frame {frame}"
            )

            return True
        except Exception as e:
            self.log(f"[C4D KEYFRAME] Error setting {property_name} keyframe: {str(e)}")
            return False

    def _set_scalar_keyframe(
        self, obj, frame, property_id, data_type, value, property_name
    ):
        """Set a keyframe for a scalar property of an object.

        Args:
            obj: The Cinema 4D object to keyframe
            frame: The frame number
            property_id: The ID of the property (e.g., c4d.LIGHT_BRIGHTNESS)
            data_type: The data type of the property (e.g., c4d.DTYPE_REAL)
            value: The scalar value
            property_name: Name of the property for logging

        Returns:
            True if successful, False otherwise
        """
        if not obj:
            self.log(f"[C4D KEYFRAME] Invalid object for {property_name} keyframe")
            return False

        try:
            # Get the active document and time
            doc = c4d.documents.GetActiveDocument()

            # Log what we're doing
            self.log(
                f"[C4D KEYFRAME] Setting {property_name} keyframe for {obj.GetName()} at frame {frame} to {value}"
            )

            # Set the object's property value
            obj[property_id] = value

            # Create or get track for this property
            track = obj.FindCTrack(c4d.DescID(c4d.DescLevel(property_id, data_type, 0)))

            if track is None:
                track = c4d.CTrack(
                    obj, c4d.DescID(c4d.DescLevel(property_id, data_type, 0))
                )
                obj.InsertTrackSorted(track)

            # Create time object for the keyframe
            time = c4d.BaseTime(frame, doc.GetFps())

            # Set the keyframe
            curve = track.GetCurve()
            key = curve.AddKey(time)

            if key is not None and key["key"] is not None:
                key["key"].SetValue(curve, value)

            # Update the document
            c4d.EventAdd()

            self.log(
                f"[C4D KEYFRAME] Successfully set {property_name} keyframe for {obj.GetName()} at frame {frame}"
            )

            return True
        except Exception as e:
            self.log(f"[C4D KEYFRAME] Error setting {property_name} keyframe: {str(e)}")
            return False

    def _set_vector_component_keyframe(
        self,
        obj,
        frame,
        property_id,
        component_id,
        value,
        property_name,
        component_name,
    ):
        """Set a keyframe for a single component of a vector property.

        Args:
            obj: The Cinema 4D object to keyframe
            frame: The frame number
            property_id: The ID of the property (e.g., c4d.ID_BASEOBJECT_POSITION)
            component_id: The ID of the component (e.g., c4d.VECTOR_X)
            value: The scalar value for the component
            property_name: Name of the property for logging
            component_name: Name of the component for logging

        Returns:
            True if successful, False otherwise
        """
        if not obj:
            self.log(
                f"[C4D KEYFRAME] Invalid object for {property_name}.{component_name} keyframe"
            )
            return False

        try:
            # Get the active document and time
            doc = c4d.documents.GetActiveDocument()

            # Log what we're doing
            self.log(
                f"[C4D KEYFRAME] Setting {property_name}.{component_name} keyframe for {obj.GetName()} at frame {frame} to {value}"
            )

            # Get the current vector value
            current_vec = None
            if property_id == c4d.ID_BASEOBJECT_POSITION:
                current_vec = obj.GetAbsPos()
            elif property_id == c4d.ID_BASEOBJECT_ROTATION:
                current_vec = obj.GetRotation()
                # For rotation, convert the input value from degrees to radians
                value = c4d.utils.DegToRad(value)
            elif property_id == c4d.ID_BASEOBJECT_SCALE:
                current_vec = obj.GetScale()
            elif property_id == c4d.LIGHT_COLOR:
                current_vec = obj[c4d.LIGHT_COLOR]

            if current_vec is None:
                self.log(f"[C4D KEYFRAME] Could not get current {property_name} value")
                return False

            # Update the specific component
            if component_id == c4d.VECTOR_X:
                current_vec.x = value
            elif component_id == c4d.VECTOR_Y:
                current_vec.y = value
            elif component_id == c4d.VECTOR_Z:
                current_vec.z = value

            # Set the updated vector back to the object
            if property_id == c4d.ID_BASEOBJECT_POSITION:
                obj.SetAbsPos(current_vec)
            elif property_id == c4d.ID_BASEOBJECT_ROTATION:
                obj.SetRotation(current_vec)
            elif property_id == c4d.ID_BASEOBJECT_SCALE:
                obj.SetScale(current_vec)
            elif property_id == c4d.LIGHT_COLOR:
                obj[c4d.LIGHT_COLOR] = current_vec

            # Create or get track for this component
            track = obj.FindCTrack(
                c4d.DescID(
                    c4d.DescLevel(property_id, c4d.DTYPE_VECTOR, 0),
                    c4d.DescLevel(component_id, c4d.DTYPE_REAL, 0),
                )
            )

            if track is None:
                track = c4d.CTrack(
                    obj,
                    c4d.DescID(
                        c4d.DescLevel(property_id, c4d.DTYPE_VECTOR, 0),
                        c4d.DescLevel(component_id, c4d.DTYPE_REAL, 0),
                    ),
                )
                obj.InsertTrackSorted(track)

            # Create time object for the keyframe
            time = c4d.BaseTime(frame, doc.GetFps())

            # Set the keyframe
            curve = track.GetCurve()
            key = curve.AddKey(time)

            if key is not None and key["key"] is not None:
                key["key"].SetValue(curve, value)

            # Update the document
            c4d.EventAdd()

            self.log(
                f"[C4D KEYFRAME] Successfully set {property_name}.{component_name} keyframe for {obj.GetName()} at frame {frame}"
            )

            return True
        except Exception as e:
            self.log(
                f"[C4D KEYFRAME] Error setting {property_name}.{component_name} keyframe: {str(e)}"
            )
            return False

    def handle_save_scene(self, command):
        """Handle save_scene command."""
        file_path = command.get("file_path", "")
        if not file_path:
            return {"error": "No file path provided"}

        # Log the save request
        self.log(f"[C4D SAVE] Saving scene to: {file_path}")

        # Define function to execute on main thread
        def save_scene_on_main_thread(doc, file_path):
            try:
                # Ensure the directory exists
                directory = os.path.dirname(file_path)
                if directory and not os.path.exists(directory):
                    os.makedirs(directory)

                # Check file extension
                _, extension = os.path.splitext(file_path)
                if not extension:
                    file_path += ".c4d"  # Add default extension
                elif extension.lower() != ".c4d":
                    file_path = file_path[: -len(extension)] + ".c4d"

                # Save document
                self.log(f"[C4D SAVE] Saving to: {file_path}")
                if not c4d.documents.SaveDocument(
                    doc,
                    file_path,
                    c4d.SAVEDOCUMENTFLAGS_DONTADDTORECENTLIST,
                    c4d.FORMAT_C4DEXPORT,
                ):
                    return {"error": f"Failed to save document to {file_path}"}

                # R2025.1 fix: Update document name and path to fix "Untitled-1" issue
                try:
                    # Update the document name
                    doc.SetDocumentName(os.path.basename(file_path))

                    # Update document path
                    doc.SetDocumentPath(os.path.dirname(file_path))

                    # Ensure UI is updated
                    c4d.EventAdd()
                    self.log(
                        f"[C4D SAVE] Updated document name and path for {file_path}"
                    )
                except Exception as e:
                    self.log(
                        f"[C4D SAVE] ## Warning ##: Could not update document name/path: {str(e)}"
                    )

                return {
                    "success": True,
                    "file_path": file_path,
                    "message": f"Scene saved to {file_path}",
                }
            except Exception as e:
                return {"error": f"Error saving scene: {str(e)}"}

        # Execute the save function on the main thread with extended timeout
        doc = c4d.documents.GetActiveDocument()
        result = self.execute_on_main_thread(
            save_scene_on_main_thread, args=(doc, file_path), _timeout=60
        )
        return result

    def handle_load_scene(self, command):
        """Handle load_scene command with improved path handling."""
        file_path = command.get("file_path", "")
        if not file_path:
            return {"error": "No file path provided"}

        # Normalize path to handle different path formats
        file_path = os.path.normpath(os.path.expanduser(file_path))

        # Log the normalized path
        self.log(f"[C4D LOAD] Normalized file path: {file_path}")

        # If path is not absolute, try to resolve it relative to current directory
        if not os.path.isabs(file_path):
            current_doc_path = c4d.documents.GetActiveDocument().GetDocumentPath()
            if current_doc_path:
                possible_path = os.path.join(current_doc_path, file_path)
                self.log(
                    f"[C4D LOAD] Trying path relative to current document: {possible_path}"
                )
                if os.path.exists(possible_path):
                    file_path = possible_path

        # Check if file exists
        if not os.path.exists(file_path):
            # Try to find the file in common locations
            common_dirs = [
                os.path.expanduser("~/Documents"),
                os.path.expanduser("~/Desktop"),
                "/Users/Shared/",
                ".",
                # Add the current working directory
                os.getcwd(),
                # Add the directory containing the plugin
                os.path.dirname(os.path.abspath(__file__)),
                # Add parent directory of plugin
                os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            ]

            # Try with different extensions
            filename = os.path.basename(file_path)
            basename, ext = os.path.splitext(filename)
            if not ext:
                filenames_to_try = [filename, filename + ".c4d"]
            else:
                filenames_to_try = [filename]

            # Report search paths
            self.log(
                f"[C4D LOAD] Searching for file '{filename}' in multiple locations"
            )

            # Try each directory and filename combination
            for directory in common_dirs:
                for fname in filenames_to_try:
                    possible_path = os.path.join(directory, fname)
                    self.log(f"[C4D LOAD] Trying path: {possible_path}")
                    if os.path.exists(possible_path):
                        file_path = possible_path
                        self.log(f"[C4D LOAD] Found file at: {file_path}")
                        break
                else:
                    continue  # Continue to next directory if file not found
                break  # Break main loop if file found
            else:
                # Try a case-insensitive search as a last resort
                for directory in common_dirs:
                    if os.path.exists(directory):
                        for file in os.listdir(directory):
                            if file.lower() == filename.lower():
                                file_path = os.path.join(directory, file)
                                self.log(
                                    f"[C4D LOAD] Found file with case-insensitive match: {file_path}"
                                )
                                break
                        else:
                            continue  # Continue to next directory if file not found
                        break  # Break main loop if file found
                else:
                    return {"error": f"File not found: {file_path}"}

        # Log the load request
        self.log(f"[C4D LOAD] Loading scene from: {file_path}")

        # Define function to execute on main thread
        def load_scene_on_main_thread(file_path):
            try:
                # Load the document
                new_doc = c4d.documents.LoadDocument(file_path, c4d.SCENEFILTER_OBJECTS | c4d.SCENEFILTER_MATERIALS)
                if not new_doc:
                    return {"error": f"Failed to load document from {file_path}"}

                c4d.documents.InsertBaseDocument(new_doc)
                c4d.documents.SetActiveDocument(new_doc)

                # Update Cinema 4D
                c4d.EventAdd()

                return {
                    "success": True,
                    "file_path": file_path,
                    "message": f"Scene loaded from {file_path}",
                }
            except Exception as e:
                return {"error": f"Error loading scene: {str(e)}"}

        # Execute the load function on the main thread with extended timeout
        result = self.execute_on_main_thread(
            load_scene_on_main_thread, (file_path,), _timeout=60
        )
        return result

    @staticmethod
    def _compile_script(code):
        # A guard against unintended calls in trusted scripts, not a sandbox.
        # Validate Python syntax, not comments, strings or substrings of names.
        import ast

        if not isinstance(code, str) or not code.strip():
            raise ValueError("No Python code provided")
        tree = ast.parse(code, filename="<script>")

        def restricted_module(name):
            root = (name or "").split(".")[0]
            return root if root in {"os", "subprocess"} else None

        for node in ast.walk(tree):
            blocked = None
            if isinstance(node, ast.Import):
                for alias in node.names:
                    blocked = restricted_module(alias.name)
                    if blocked:
                        break
            elif isinstance(node, ast.ImportFrom):
                blocked = restricted_module(node.module)
            elif isinstance(node, (ast.Name, ast.Attribute)):
                name = node.id if isinstance(node, ast.Name) else node.attr
                if name in {"subprocess", "eval", "exec"}:
                    blocked = name
                elif (
                    isinstance(node, ast.Attribute)
                    and name == "system"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "os"
                ):
                    blocked = "os.system"
            elif isinstance(node, ast.Call) and node.args:
                func = node.func
                name = getattr(func, "id", None) or getattr(func, "attr", None)
                target = node.args[0]
                if (
                    name in {"__import__", "import_module"}
                    and isinstance(target, ast.Constant)
                    and isinstance(target.value, str)
                ):
                    blocked = restricted_module(target.value)
            if blocked:
                raise ValueError(
                    f"Restricted Python operation '{blocked}' on line {node.lineno}"
                )
        return compile(tree, "<script>", "exec")

    def handle_execute_python(self, command):
        """Execute a trusted script with bounded output and explicit failure semantics."""
        try:
            code = self._compile_script(command.get("code") or command.get("script"))
        except (
            SyntaxError,
            ValueError,
            RecursionError,
            TypeError,
            OverflowError,
        ) as exc:
            return {
                "error": f"Script did not run: {str(exc)[:1024]}",
                "execution_started": False,
                "partial_edits_possible": False,
            }

        from contextlib import redirect_stdout
        from io import StringIO

        console = sys.stdout
        owner = threading.get_ident()

        class Capture:
            # Imported modules use their own globals. Redirect ordinary stdout
            # for this UI-thread call only, forwarding unrelated console output.
            truncated = False

            def write(self, text):
                if threading.get_ident() != owner or sys.stdout is not self:
                    return console.write(text)
                remaining = 65536 - output.tell()
                if len(text) > remaining:
                    self.truncated = True
                output.write(text[:remaining])
                return len(text)

            def __getattr__(self, name):
                return getattr(console, name)

        capture = Capture()
        with StringIO() as output:
            scope = dict(
                c4d=c4d,
                math=math,
                time=time,
                json=json,
                random=__import__("random"),
                doc=self.document,
            )
            try:
                with redirect_stdout(capture):
                    exec(code, scope)
            except (Exception, SystemExit, KeyboardInterrupt) as exc:
                # Arbitrary scripts need explicit SDK undo records. Blindly calling
                # DoUndo here could undo a previous user's work.
                tb = exc.__traceback__
                while tb.tb_next:
                    tb = tb.tb_next
                location = (
                    f"{Path(tb.tb_frame.f_code.co_filename).name}, line {tb.tb_lineno}"
                )
                text = output.getvalue()
                message = (
                    f"Python execution error at {location}: {type(exc).__name__}: {str(exc)[:1024]}. "
                    "Execution started. Edits may have been applied and were not rolled back. "
                    "Inspect the scene before retrying."
                )
                if text:
                    message += "\nCaptured output (last 512 chars): " + text[-512:]
                return {
                    "error": message,
                    "execution_started": True,
                    "partial_edits_possible": True,
                    "output": text,
                    "truncated": capture.truncated,
                }
            return {"success": True, "output": output.getvalue(), "truncated": capture.truncated}

    def handle_create_mograph_cloner(self, command):
        """Handle create_mograph_cloner command with context and fixed parameter names."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        requested_name = command.get("cloner_name", "MoGraph Cloner")
        mode = command.get("mode", "grid").lower()
        object_identifier = command.get("object_name", None)

        use_child_guid = False
        clone_child_provided = object_identifier is not None
        if clone_child_provided:
            identifier_str = str(object_identifier)
            if "-" in identifier_str and len(identifier_str) > 30:
                use_child_guid = True
            elif identifier_str.isdigit() or (
                identifier_str.startswith("-") and identifier_str[1:].isdigit()
            ):
                if len(identifier_str) > 10:
                    use_child_guid = True

        # Count Parsing (robust version from previous step)
        default_count = [3, 1, 3] if mode == "grid" else 10
        raw_count = command.get("count", default_count)
        count_vec = None
        count_scalar = None
        reported_count = raw_count
        try:
            if mode == "grid":
                if isinstance(raw_count, list) and len(raw_count) >= 3:
                    count_vec = c4d.Vector(
                        int(raw_count[0]), int(raw_count[1]), int(raw_count[2])
                    )
                    reported_count = [int(count_vec.x), int(count_vec.y), int(count_vec.z)]
                elif isinstance(raw_count, (int, float)):
                    count_vec = c4d.Vector(int(raw_count), 1, 1)
                    reported_count = [int(raw_count), 1, 1]
                else:
                    self.log(
                        f"[CLONER] ## Warning ## Invalid count '{raw_count}' for grid. Using defaults."
                    )
                    count_vec = c4d.Vector(3, 1, 3)
                    reported_count = [3, 1, 3]
            elif mode in ["linear", "radial", "object", "spline", "honeycomb"]:
                if isinstance(raw_count, list) and len(raw_count) >= 1:
                    count_scalar = int(raw_count[0])
                    reported_count = count_scalar
                elif isinstance(raw_count, (int, float)):
                    count_scalar = int(raw_count)
                    reported_count = count_scalar
                else:
                    self.log(
                        f"[CLONER] ## Warning ## Invalid count '{raw_count}' for {mode}. Using default 10."
                    )
                    count_scalar = 10
                    reported_count = 10
            else:
                self.log(
                    f"[CLONER] ## Warning ## Unsupported mode '{mode}'. Using default grid."
                )
                mode = "grid"
                count_vec = c4d.Vector(3, 1, 3)
                reported_count = [3, 1, 3]
        except (ValueError, TypeError) as e:
            self.log(
                f"[CLONER] ## Warning ## Error parsing count '{raw_count}': {e}. Using defaults."
            )
            if mode == "grid":
                count_vec = c4d.Vector(3, 1, 3)
                reported_count = [3, 1, 3]
            else:
                count_scalar = 10
                reported_count = 10

        self.log(
            f"[C4D CLONER] Creating: Name='{requested_name}', Mode='{mode}', Count='{reported_count}', Source='{object_identifier}' (GUID: {use_child_guid})"
        )

        clone_obj_target = None
        child_obj_details = {"source": "Default Cube"}
        child_guid = None
        child_actual_name = "Default Cube"
        if clone_child_provided:
            clone_obj_target = self.find_object_by_name(
                doc, object_identifier, use_guid=use_child_guid
            )
            if not clone_obj_target:
                search_type = "GUID" if use_child_guid else "Name"
                return {
                    "error": f"Object '{object_identifier}' (searched by {search_type}) not found to clone."
                }
            else:
                target_name = clone_obj_target.GetName()
                target_guid = str(clone_obj_target.GetGUID())
                child_obj_details["source"] = (
                    f"Existing Object: '{target_name}' (GUID: {target_guid})"
                )
                self.log(
                    f"[CLONER] Found clone object: '{target_name}' (GUID: {target_guid})"
                )

        def create_mograph_cloner_safe(
            doc, name, mode, count, count_vec, found_clone_object
        ):
            nonlocal child_guid, child_actual_name
            try:
                cloner = c4d.BaseObject(c4d.Omgcloner)
                if not cloner:
                    raise RuntimeError("Failed to create Cloner object")
                cloner.SetName(name)

                mode_ids = {
                    "linear": 0,
                    "radial": 2,
                    "grid": 1,
                    "object": 3,
                    "spline": 4,
                    "honeycomb": 5,
                }
                # Cinema 4D 2024 uses 0 for Object, 1 for Linear and 3 for Grid.
                if 2024000 <= c4d.GetC4DVersion() < 2025000:
                    mode_ids.update(linear=c4d.ID_MG_MOTIONGENERATOR_MODE_LINEAR,
                                    grid=c4d.ID_MG_MOTIONGENERATOR_MODE_GRIDARRAY,
                                    object=c4d.ID_MG_MOTIONGENERATOR_MODE_OBJECT,
                                    honeycomb=c4d.ID_MG_MOTIONGENERATOR_MODE_HEXARRAY)
                mode_id = mode_ids.get(mode, 1)

                doc.StartUndo()
                doc.InsertObject(cloner)
                doc.AddUndo(c4d.UNDOTYPE_NEW, cloner)
                cloner[c4d.ID_MG_MOTIONGENERATOR_MODE] = mode_id

                if found_clone_object:
                    child_obj = found_clone_object.GetClone()
                else:
                    child_obj = c4d.BaseObject(c4d.Ocube)
                    child_obj.SetName("Default Cube")
                    child_obj.SetAbsScale(c4d.Vector(0.5, 0.5, 0.5))
                if not child_obj:
                    raise RuntimeError("Failed to create/clone child object")

                doc.InsertObject(child_obj)
                doc.AddUndo(c4d.UNDOTYPE_NEW, child_obj)
                child_actual_name = child_obj.GetName()
                child_guid = str(child_obj.GetGUID())
                child_obj.InsertUnderLast(cloner)
                self.register_object_name(
                    child_obj,
                    (
                        found_clone_object.GetName()
                        if found_clone_object
                        else "Default Cube"
                    ),
                )

                mg_bc = cloner.GetDataInstance()
                if not mg_bc:
                    raise RuntimeError("Failed to get MoGraph BaseContainer")

                # --- FIXED: Use getattr for potentially missing constants ---
                if 2024000 <= c4d.GetC4DVersion() < 2025000 and mode in ("grid", "linear", "radial"):
                    if mode == "grid":
                        cloner[c4d.MG_GRID_MODE] = c4d.MG_GRID_MODE_PERSTEP
                        cloner[c4d.MG_GRID_RESOLUTION] = count_vec
                        cloner[c4d.MG_GRID_SIZE] = c4d.Vector(120)
                    elif mode == "linear":
                        cloner[c4d.MG_LINEAR_COUNT] = count
                        cloner[c4d.MG_LINEAR_MODE] = c4d.MG_LINEAR_MODE_STEP
                        cloner[c4d.MG_LINEAR_OBJECT_POSITION] = c4d.Vector(0, 120, 0)
                    else:
                        cloner[c4d.MG_RADIAL_COUNT] = count
                        cloner[c4d.MG_RADIAL_RADIUS] = 200.
                elif mode == "linear":
                    mg_bc[c4d.MG_LINEAR_COUNT] = count
                    # Use getattr for MG_LINEAR_PERSTEP, provide default vector if missing
                    perstep_id = getattr(c4d, "MG_LINEAR_PERSTEP", None)
                    mode_id_param = getattr(c4d, "MG_LINEAR_MODE", None)
                    perstep_mode_val = getattr(
                        c4d, "MG_LINEAR_MODE_PERSTEP", 0
                    )  # Default to 0 if missing

                    if perstep_id:
                        mg_bc[perstep_id] = c4d.Vector(0, 50, 0)
                    else:
                        self.log("[CLONER] ## Warning ## MG_LINEAR_PERSTEP not found.")
                    if mode_id_param:
                        mg_bc[mode_id_param] = perstep_mode_val
                    else:
                        self.log("[CLONER] ## Warning ## MG_LINEAR_MODE not found.")
                    self.log(f"[C4D CLONER] Set linear count: {count}")
                # --- END FIXED ---
                elif mode == "grid":
                    version = c4d.GetC4DVersion()
                    try:
                        if version >= 2025000 and hasattr(c4d, "MGGRIDARRAY_MODE"):
                            mg_bc[c4d.MGGRIDARRAY_MODE] = c4d.MGGRIDARRAY_MODE_ENDPOINT
                            mg_bc[c4d.MGGRIDARRAY_RESOLUTION] = count_vec
                            mg_bc[c4d.MGGRIDARRAY_SIZE] = c4d.Vector(200, 200, 200)
                            self.log(
                                f"[C4D CLONER] Using 2025+ MGGRIDARRAY_*; resolution: {count_vec}"
                            )
                        else:
                            if (
                                hasattr(c4d, "MG_GRID_COUNT")
                                and hasattr(c4d, "MG_GRID_MODE")
                                and hasattr(c4d, "MG_GRID_SIZE")
                            ):
                                mg_bc[c4d.MG_GRID_COUNT] = count_vec
                                mg_bc[c4d.MG_GRID_MODE] = c4d.MG_GRID_MODE_PERSTEP
                                mg_bc[c4d.MG_GRID_SIZE] = c4d.Vector(100, 100, 100)
                                self.log(
                                    f"[C4D CLONER] Using legacy MG_GRID_COUNT: {count_vec}, Mode: Per Step"
                                )
                            else:
                                if all(
                                    hasattr(c4d, attr)
                                    for attr in [
                                        "MG_GRID_COUNT_X",
                                        "MG_GRID_COUNT_Y",
                                        "MG_GRID_COUNT_Z",
                                        "MG_CLONER_SIZE",
                                    ]
                                ):
                                    mg_bc[c4d.MG_GRID_COUNT_X] = int(count_vec.x)
                                    mg_bc[c4d.MG_GRID_COUNT_Y] = int(count_vec.y)
                                    mg_bc[c4d.MG_GRID_COUNT_Z] = int(count_vec.z)
                                    mg_bc[c4d.MG_CLONER_SIZE] = c4d.Vector(
                                        200, 200, 200
                                    )
                                    self.log(
                                        f"[C4D CLONER] Using legacy MG_GRID_COUNT_X/Y/Z: {count_vec}, Size: 200"
                                    )
                                else:
                                    self.log(
                                        "[C4D CLONER] ## Warning ##: Could not find suitable grid parameters."
                                    )
                    except Exception as e_grid:
                        self.log(
                            f"[C4D CLONER] ## Warning ## Grid mode config failed: {e_grid}"
                        )
                elif mode == "radial":
                    if hasattr(c4d, "MG_POLY_COUNT") and hasattr(c4d, "MG_POLY_RADIUS"):
                        mg_bc[c4d.MG_POLY_COUNT] = count
                        mg_bc[c4d.MG_POLY_RADIUS] = 200
                        self.log(f"[C4D CLONER] Set radial count: {count}, Radius: 200")
                    else:
                        self.log(
                            "[C4D CLONER] ## Warning ##: Radial parameters not found."
                        )
                elif mode == "object":
                    self.log("[C4D CLONER] Object mode selected, requires linking.")
                    if not hasattr(c4d, "MG_OBJECT_LINK"):
                        self.log(
                            "[C4D CLONER] ## Warning ##: Object link parameter not found."
                        )

                if hasattr(c4d, "MGCLONER_MODE"):
                    cloner[c4d.MGCLONER_MODE] = c4d.MGCLONER_MODE_ITERATE

                doc.EndUndo()
                c4d.EventAdd()

                actual_cloner_name = cloner.GetName()
                cloner_guid = str(cloner.GetGUID())
                pos_vec = cloner.GetAbsPos()
                self.register_object_name(cloner, name)  # Use 'name' (requested name)

                return {
                    "cloner": {
                        "requested_name": name,
                        "actual_name": actual_cloner_name,
                        "guid": cloner_guid,
                        "type": mode,
                        "count_set": reported_count,
                        "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                        "child_object": {
                            "source": child_obj_details["source"],
                            "actual_name": child_actual_name,
                            "guid": child_guid,
                        },
                    }
                }
            except Exception as e:
                doc.EndUndo()
                self.log(
                    f"[**ERROR**] Exception during cloner creation safe wrapper: {str(e)}\n{traceback.format_exc()}"
                )
                return {
                    "error": f"Exception during cloner creation: {str(e)}",
                    "traceback": traceback.format_exc(),
                }

        try:
            self.log("[C4D CLONER] Dispatching cloner creation to main thread")
            result = self.execute_on_main_thread(
                create_mograph_cloner_safe,
                args=(
                    doc,
                    requested_name,
                    mode,
                    count_scalar,
                    count_vec,
                    clone_obj_target,
                ),
                _timeout=30,
            )
            if isinstance(result, dict) and "error" in result:
                self.log(f"[C4D CLONER] Error: {result['error']}")
                return result
            return result
        except Exception as e:
            self.log(
                f"[**ERROR**] Exception in cloner handler dispatch: {str(e)}\n{traceback.format_exc()}"
            )
            return {
                "error": f"Exception dispatching cloner handler: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_list_objects(self):
        """Handle list_objects command with comprehensive object detection including MoGraph objects."""
        doc = c4d.documents.GetActiveDocument()
        objects = []
        found_ids = set()  # Track object IDs to avoid duplicates

        # Function to recursively get all objects including children with improved traversal
        def get_objects_recursive(start_obj, depth=0):
            current_obj = start_obj
            while current_obj:
                try:
                    # Get object ID to avoid duplicates
                    obj_id = str(current_obj.GetGUID())

                    # Skip if we've already processed this object
                    if obj_id in found_ids:
                        current_obj = current_obj.GetNext()
                        continue

                    found_ids.add(obj_id)

                    # Get object name and type
                    obj_name = current_obj.GetName()
                    obj_type_id = current_obj.GetType()

                    # Get basic object info with enhanced MoGraph detection
                    obj_type = self.get_object_type_name(current_obj)

                    # Additional properties dictionary for specific object types
                    additional_props = {}

                    # MoGraph Cloner enhanced detection - explicitly check for cloner type
                    if obj_type_id == c4d.Omgcloner:
                        obj_type = "MoGraph Cloner"
                        try:
                            # Get the cloner mode
                            mode_id = current_obj[c4d.ID_MG_MOTIONGENERATOR_MODE]
                            modes = {
                                0: "Linear",
                                1: "Grid",
                                2: "Radial",
                                3: "Object",
                            }
                            mode_name = modes.get(mode_id, f"Mode {mode_id}")
                            additional_props["cloner_mode"] = mode_name

                            # Add counts based on mode - using R2025.1 constant paths
                            try:
                                # Try R2025.1 module path first
                                if mode_id == 0:  # Linear
                                    if hasattr(c4d, "MG_LINEAR_COUNT"):
                                        additional_props["count"] = current_obj[
                                            c4d.MG_LINEAR_COUNT
                                        ]
                                elif mode_id == 1:  # Grid
                                    if hasattr(c4d, "MGGRIDARRAY_RESOLUTION"):
                                        resolution = current_obj[
                                            c4d.MGGRIDARRAY_RESOLUTION
                                        ]
                                        additional_props["count_x"] = int(resolution.x)
                                        additional_props["count_y"] = int(resolution.y)
                                        additional_props["count_z"] = int(resolution.z)
                                        # Fallback to legacy MG_GRID_COUNT_* if available
                                    elif all(
                                        hasattr(c4d, attr)
                                        for attr in [
                                            "MG_GRID_COUNT_X",
                                            "MG_GRID_COUNT_Y",
                                            "MG_GRID_COUNT_Z",
                                        ]
                                    ):
                                        additional_props["count_x"] = int(
                                            current_obj[c4d.MG_GRID_COUNT_X]
                                        )
                                        additional_props["count_y"] = int(
                                            current_obj[c4d.MG_GRID_COUNT_Y]
                                        )
                                        additional_props["count_z"] = int(
                                            current_obj[c4d.MG_GRID_COUNT_Z]
                                        )
                                    else:
                                        self.log(
                                            "[C4D CLONER WARNING] No valid grid count parameters found"
                                        )
                                elif mode_id == 2:  # Radial
                                    if hasattr(c4d, "MG_POLY_COUNT"):
                                        additional_props["count"] = current_obj[
                                            c4d.MG_POLY_COUNT
                                        ]
                            except Exception as e:
                                self.log(
                                    f"[C4D CLONER] Error getting cloner counts: {str(e)}"
                                )

                            self.log(
                                f"[C4D CLONER] Detected MoGraph Cloner: {obj_name}, Mode: {mode_name}"
                            )
                        except Exception as e:
                            self.log(
                                f"[C4D CLONER] Error getting cloner details: {str(e)}"
                            )

                    # MoGraph Effector enhanced detection
                    elif 1019544 <= obj_type_id <= 1019644:
                        if obj_type_id == c4d.Omgrandom:
                            obj_type = "Random Effector"
                        elif obj_type_id == c4d.Omgformula:
                            obj_type = "Formula Effector"
                        elif hasattr(c4d, "Omgstep") and obj_type_id == c4d.Omgstep:
                            obj_type = "Step Effector"
                        else:
                            obj_type = "MoGraph Effector"

                        # Try to get effector strength
                        try:
                            if hasattr(c4d, "ID_MG_BASEEFFECTOR_STRENGTH"):
                                additional_props["strength"] = current_obj[
                                    c4d.ID_MG_BASEEFFECTOR_STRENGTH
                                ]
                        except:
                            pass

                    # Field objects enhanced detection
                    elif 1039384 <= obj_type_id <= 1039484:
                        field_types = {
                            1039384: "Spherical Field",
                            1039385: "Box Field",
                            1039386: "Cylindrical Field",
                            1039387: "Torus Field",
                            1039388: "Cone Field",
                            1039389: "Linear Field",
                            1039390: "Radial Field",
                            1039394: "Noise Field",
                        }
                        obj_type = field_types.get(obj_type_id, "Field")

                        # Try to get field strength
                        try:
                            if hasattr(c4d, "FIELD_STRENGTH"):
                                additional_props["strength"] = current_obj[
                                    c4d.FIELD_STRENGTH
                                ]
                        except:
                            pass

                    # Base object info
                    obj_info = {
                        "id": obj_id,
                        "name": obj_name,
                        "type": obj_type,
                        "type_id": obj_type_id,
                        "level": depth,
                        **additional_props,  # Include any additional properties
                    }

                    # Position
                    if hasattr(current_obj, "GetAbsPos"):
                        pos = current_obj.GetAbsPos()
                        obj_info["position"] = [pos.x, pos.y, pos.z]

                    # Rotation (converted to degrees)
                    if hasattr(current_obj, "GetRelRot"):
                        rot = current_obj.GetRelRot()
                        obj_info["rotation"] = [
                            c4d.utils.RadToDeg(rot.x),
                            c4d.utils.RadToDeg(rot.y),
                            c4d.utils.RadToDeg(rot.z),
                        ]

                    # Scale
                    if hasattr(current_obj, "GetAbsScale"):
                        scale = current_obj.GetAbsScale()
                        obj_info["scale"] = [scale.x, scale.y, scale.z]

                    # Add to the list
                    objects.append(obj_info)

                    # Recurse children
                    if current_obj.GetDown():
                        get_objects_recursive(current_obj.GetDown(), depth + 1)

                    # Move to next object
                    current_obj = current_obj.GetNext()
                except Exception as e:
                    self.log(f"[C4D CLONER] Error processing object: {str(e)}")
                    if current_obj:
                        current_obj = current_obj.GetNext()

        def get_all_root_objects():
            # Start with standard objects
            get_objects_recursive(doc.GetFirstObject())

            # Also check for MoGraph objects that might not be in main hierarchy
            # (This is more for thoroughness as get_objects_recursive should find everything)
            try:
                if hasattr(c4d, "GetMoData"):
                    mograph_data = c4d.GetMoData(doc)
                    if mograph_data:
                        for i in range(mograph_data.GetCount()):
                            obj = mograph_data.GetObject(i)
                            if obj and obj.GetType() == c4d.Omgcloner:
                                if str(obj.GetGUID()) not in found_ids:
                                    get_objects_recursive(obj)
            except Exception as e:
                self.log(f"[**ERROR**] Error checking MoGraph objects: {str(e)}")

        # Get all objects starting from the root level
        get_all_root_objects()

        self.log(
            f"[C4D] Comprehensive object search complete, found {len(objects)} objects"
        )
        return {"objects": objects}

    def handle_add_effector(self, command):
        """Adds a MoGraph effector and optionally links it to a cloner, returns context."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        type_name = command.get("effector_type", "random").lower()
        # --- Use 'target' preferentially, fallback to 'cloner_name' ---
        cloner_identifier = command.get("target") or command.get("cloner_name") or ""
        properties = command.get("properties", {})
        requested_name = (
            command.get("name")
            or command.get("effector_name")
            or f"{type_name.capitalize()} Effector"
        )

        # --- Detect if the cloner_identifier looks like a GUID ---
        use_cloner_guid = False
        if cloner_identifier:  # Check only if identifier exists
            identifier_str = str(cloner_identifier)
            if "-" in identifier_str and len(identifier_str) > 30:
                use_cloner_guid = True
            elif identifier_str.isdigit() or (
                identifier_str.startswith("-") and identifier_str[1:].isdigit()
            ):
                if len(identifier_str) > 10:
                    use_cloner_guid = True
        # --- End GUID detection ---

        effector = None
        try:
            self.log(
                f"[C4D EFFECTOR] Creating {type_name} effector named '{requested_name}'"
            )
            if cloner_identifier:
                self.log(
                    f"[C4D EFFECTOR] Will attempt to apply to cloner '{cloner_identifier}' (Treat as GUID: {use_cloner_guid})"
                )

            # (Effector type mapping and creation remains the same)
            effector_types = {
                "random": c4d.Omgrandom,
                "formula": c4d.Omgformula,
                "step": c4d.Omgstep,
                "target": getattr(
                    c4d, "Omgtarget", getattr(c4d, "Omgeffectortarget", None)
                ),
                "time": c4d.Omgtime,
                "sound": c4d.Omgsound,
                "plain": c4d.Omgplain,
                "delay": c4d.Omgdelay,
                "spline": c4d.Omgspline,
                "python": c4d.Omgpython,
                "shader": c4d.Omgshader,
                "volume": c4d.Omgvolume,
            }
            if hasattr(c4d, "Omgfalloff"):
                effector_types["falloff"] = c4d.Omgfalloff
            effector_id = effector_types.get(type_name)
            if effector_id is None:
                return {"error": f"Unsupported effector type: {type_name}"}

            doc.StartUndo()
            effector = c4d.BaseObject(effector_id)
            if effector is None:
                raise RuntimeError(f"Failed to create {type_name} effector BaseObject")
            effector.SetName(requested_name)

            # (Property setting remains the same)
            bc = effector.GetDataInstance()
            if bc:
                if "strength" in properties and isinstance(
                    properties["strength"], (int, float)
                ):
                    try:
                        bc[c4d.ID_MG_BASEEFFECTOR_STRENGTH] = (
                            float(properties["strength"]) / 100.0
                        )
                    except Exception as e_prop:
                        self.log(f"Warning: Could not set strength: {e_prop}")
                if "position_mode" in properties and isinstance(
                    properties["position_mode"], bool
                ):
                    try:
                        bc[c4d.ID_MG_BASEEFFECTOR_POSITION_ACTIVE] = properties[
                            "position_mode"
                        ]
                    except Exception as e_prop:
                        self.log(f"Warning: Could not set position_mode: {e_prop}")
                if "rotation_mode" in properties and isinstance(
                    properties["rotation_mode"], bool
                ):
                    try:
                        bc[c4d.ID_MG_BASEEFFECTOR_ROTATION_ACTIVE] = properties[
                            "rotation_mode"
                        ]
                    except Exception as e_prop:
                        self.log(f"Warning: Could not set rotation_mode: {e_prop}")
                if "scale_mode" in properties and isinstance(
                    properties["scale_mode"], bool
                ):
                    try:
                        bc[c4d.ID_MG_BASEEFFECTOR_SCALE_ACTIVE] = properties[
                            "scale_mode"
                        ]
                    except Exception as e_prop:
                        self.log(f"Warning: Could not set scale_mode: {e_prop}")
            else:
                self.log(
                    f"Warning: Could not get BaseContainer for effector '{requested_name}'"
                )

            doc.InsertObject(effector)
            doc.AddUndo(c4d.UNDOTYPE_NEW, effector)

            # --- Linking logic (remains the same, but find_object_by_name call uses correct flag now) ---
            cloner_applied_to_name = "None"
            cloner_applied_to_guid = None
            cloner_found = None

            if cloner_identifier:
                # Pass the use_cloner_guid flag correctly
                cloner_found = self.find_object_by_name(
                    doc, cloner_identifier, use_guid=use_cloner_guid
                )

                if cloner_found is None:
                    search_type = "GUID" if use_cloner_guid else "Name"
                    self.log(
                        f"[C4D EFFECTOR] ## Warning ##: Cloner '{cloner_identifier}' (searched by {search_type}) not found, effector created but not linked."
                    )
                else:
                    if cloner_found.GetType() != c4d.Omgcloner:
                        self.log(
                            f"[C4D EFFECTOR] ## Warning ##: Target '{cloner_found.GetName()}' is not a MoGraph Cloner (Type: {cloner_found.GetType()})"
                        )
                    else:
                        try:
                            effector_list = None
                            try:
                                effector_list = cloner_found[
                                    c4d.ID_MG_MOTIONGENERATOR_EFFECTORLIST
                                ]
                            except:
                                self.log(
                                    f"[C4D EFFECTOR] Creating new effector list for cloner '{cloner_found.GetName()}'"
                                )
                            if not isinstance(effector_list, c4d.InExcludeData):
                                effector_list = c4d.InExcludeData()

                            effector_list.InsertObject(effector, 1)
                            cloner_found[c4d.ID_MG_MOTIONGENERATOR_EFFECTORLIST] = (
                                effector_list
                            )
                            doc.AddUndo(c4d.UNDOTYPE_CHANGE, cloner_found)
                            cloner_applied_to_name = cloner_found.GetName()
                            cloner_applied_to_guid = str(cloner_found.GetGUID())
                            self.log(
                                f"[C4D EFFECTOR] Successfully applied effector to cloner '{cloner_applied_to_name}'"
                            )
                        except Exception as e_apply:
                            self.log(
                                f"[**ERROR**] Error applying effector to cloner '{cloner_found.GetName()}': {str(e_apply)}"
                            )

            doc.EndUndo()
            c4d.EventAdd()

            # --- Contextual Return (remains the same) ---
            actual_effector_name = effector.GetName()
            effector_guid = str(effector.GetGUID())
            pos_vec = effector.GetAbsPos()

            self.register_object_name(effector, requested_name)

            return {
                "effector": {
                    "requested_name": requested_name,
                    "actual_name": actual_effector_name,
                    "guid": effector_guid,
                    "type": type_name,
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                    "applied_to_cloner_name": cloner_applied_to_name,
                    "applied_to_cloner_guid": cloner_applied_to_guid,
                }
            }

        except Exception as e:
            doc.EndUndo()
            self.log(
                f"[**ERROR**] Error creating effector: {str(e)}\n{traceback.format_exc()}"
            )
            if effector and not effector.GetDocument():
                try:
                    effector.Remove()
                except:
                    pass
            return {
                "error": f"Failed to create effector: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_apply_mograph_fields(self, command):
        """Applies a MoGraph field (as a child) to a MoGraph effector, returns context."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        field_type = command.get("field_type", "spherical").lower()
        requested_name = command.get("field_name", f"{field_type.capitalize()} Field")
        target_identifier = command.get("target_name", "")
        parameters = command.get("parameters", {})

        # --- REVISED: Detect if target_identifier is likely a GUID ---
        use_target_guid = False
        if target_identifier:
            identifier_str = str(target_identifier)
            if "-" in identifier_str and len(identifier_str) > 30:
                use_target_guid = True
            elif identifier_str.isdigit() or (
                identifier_str.startswith("-") and identifier_str[1:].isdigit()
            ):
                if len(identifier_str) > 10:
                    use_target_guid = True
        # --- END REVISED ---

        field = None
        try:
            self.log(
                f"[C4D FIELDS] Request: Field='{requested_name}' Type='{field_type}' Target='{target_identifier}' (Treat as GUID: {use_target_guid})"
            )

            target = self.find_object_by_name(
                doc, target_identifier, use_guid=use_target_guid
            )
            if not target:
                search_type = "GUID" if use_target_guid else "Name"
                return {
                    "error": f"Target effector '{target_identifier}' (searched by {search_type}) not found"
                }

            valid_effector_types = {
                c4d.Omgplain,
                c4d.Omgrandom,
                c4d.Omgstep,
                c4d.Omgdelay,
                c4d.Omgformula,
                c4d.Omgtime,
                c4d.Omgsound,
                c4d.Omgpython,
                c4d.Omgshader,
                c4d.Omgvolume,
                getattr(c4d, "Omgtarget", getattr(c4d, "Omgeffectortarget", None)),
            }
            if target.GetType() not in valid_effector_types:
                return {
                    "error": f"Target '{target.GetName()}' is not a supported effector type (Type: {target.GetType()})"
                }

            target_name = target.GetName()
            target_guid = str(target.GetGUID())

            field_type_map = {
                "spherical": getattr(c4d, "Fspherical", 440000243),
                "box": getattr(c4d, "Fbox", 440000244),
                "radial": getattr(c4d, "Fradial", 440000245),
                "linear": getattr(c4d, "Flinear", 440000246),
                "noise": 440000248,
                "cylinder": getattr(c4d, "Fcylinder", 1039386),
                "cone": getattr(c4d, "Fcone", 1039388),
                "torus": getattr(c4d, "Ftorus", 1039387),
                "formula": getattr(c4d, "Fformula", 1040830),
                "random": getattr(c4d, "Frandom", 1040831),
                "step": getattr(c4d, "Fstep", 1040832),
            }
            field_type_id = field_type_map.get(field_type)
            if not field_type_id:
                return {"error": f"Unsupported field type: '{field_type}'"}

            doc.StartUndo()
            field = c4d.BaseObject(field_type_id)
            if not field:
                raise RuntimeError("Failed to create field BaseObject")
            field.SetName(requested_name)

            bc = field.GetDataInstance()
            if bc:
                if (
                    "position" in parameters
                    and isinstance(parameters["position"], list)
                    and len(parameters["position"]) >= 3
                ):
                    try:
                        field.SetAbsPos(
                            c4d.Vector(*[float(p) for p in parameters["position"][:3]])
                        )
                    except (ValueError, TypeError):
                        self.log(
                            f"Warning: Invalid field position {parameters['position']}"
                        )
                if (
                    "scale" in parameters
                    and isinstance(parameters["scale"], list)
                    and len(parameters["scale"]) >= 3
                ):
                    try:
                        field.SetAbsScale(
                            c4d.Vector(*[float(p) for p in parameters["scale"][:3]])
                        )
                    except (ValueError, TypeError):
                        self.log(f"Warning: Invalid field scale {parameters['scale']}")
                if (
                    "rotation" in parameters
                    and isinstance(parameters["rotation"], list)
                    and len(parameters["rotation"]) >= 3
                ):
                    try:
                        hpb_rad = [
                            c4d.utils.DegToRad(float(angle))
                            for angle in parameters["rotation"][:3]
                        ]
                        field.SetAbsRot(c4d.Vector(*hpb_rad))
                    except (ValueError, TypeError):
                        self.log(
                            f"Warning: Invalid field rotation {parameters['rotation']}"
                        )
                if field_type == "spherical" and "radius" in parameters:
                    radius_id = getattr(
                        c4d, "FIELD_SIZE", getattr(c4d, "FIELDSPHERICAL_RADIUS", None)
                    )
                    if radius_id:
                        try:
                            bc[radius_id] = float(parameters["radius"])
                        except (ValueError, TypeError):
                            self.log(
                                f"Warning: Invalid radius value {parameters['radius']}"
                            )
                    else:
                        self.log(
                            "Warning: Could not find radius parameter ID for spherical field."
                        )
            else:
                self.log(
                    f"Warning: Could not get BaseContainer for field '{requested_name}'"
                )

            doc.InsertObject(field)
            doc.AddUndo(c4d.UNDOTYPE_NEW, field)
            field.InsertUnder(target)
            doc.AddUndo(c4d.UNDOTYPE_CHANGE, target)
            # Parenting alone does not make an effector sample the field.
            if 2024000 <= c4d.GetC4DVersion() < 2025000:
                if field_type == "spherical" and "radius" in parameters:
                    field[1000] = float(parameters["radius"])  # 2024.2 Spherical Field Size
                fields = target[c4d.FIELDS] or c4d.FieldList()
                layer = c4d.modules.mograph.FieldLayer(c4d.FLfield)
                layer.SetLinkedObject(field)
                fields.InsertLayer(layer)
                target[c4d.FIELDS] = fields
            doc.EndUndo()
            c4d.EventAdd()
            self.log(
                f"[C4D FIELDS] Linked field '{field.GetName()}' to effector '{target_name}'"
            )

            actual_field_name = field.GetName()
            field_guid = str(field.GetGUID())
            pos_vec = field.GetAbsPos()
            self.register_object_name(field, requested_name)

            return {
                "field": {
                    "requested_name": requested_name,
                    "actual_name": actual_field_name,
                    "guid": field_guid,
                    "type": field_type,
                    "target_name": target_name,
                    "target_guid": target_guid,
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                }
            }

        except Exception as e:
            doc.EndUndo()
            self.log(f"[**ERROR**] Error applying field: {e}\n{traceback.format_exc()}")
            if field and not field.GetDocument():
                try:
                    field.Remove()
                except:
                    pass
            return {
                "error": f"Exception occurred applying field: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_create_soft_body(self, command):
        """Handle create_soft_body command with GUID support."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        # --- MODIFIED: Identify target object ---
        identifier = None
        use_guid = False
        if command.get("guid"):
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[SOFT BODY] Using GUID identifier: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            use_guid = False
            self.log(f"[SOFT BODY] Using Name identifier: '{identifier}'")
        else:
            return {"error": "No object identifier ('guid' or 'object_name') provided."}

        # Find target object using the determined method
        obj = self.find_object_by_name(doc, identifier, use_guid=use_guid)
        if obj is None:
            search_type = "GUID" if use_guid else "Name"
            return {
                "error": f"Object '{identifier}' (searched by {search_type}) not found for soft body."
            }
        # --- END MODIFIED ---

        # Get parameters (using original logic)
        name = command.get(
            "name", f"{obj.GetName()} Soft Body"
        )  # Default name based on object
        stiffness = command.get("stiffness", 50)
        mass = command.get("mass", 1.0)

        # Define safe wrapper (using original logic, but noting potential RIGID_BODY_SOFTBODY issue)
        def create_soft_body_safe(
            target_obj, tag_name, stiff_val, mass_val, obj_actual_name
        ):
            self.log(
                f"[C4D SBODY] Creating soft body dynamics tag '{tag_name}' for object '{obj_actual_name}'"
            )
            dynamics_tag_id = 180000102  # Standard Dynamics Body Tag ID

            tag = c4d.BaseTag(dynamics_tag_id)
            if tag is None:
                self.log(
                    f"[C4D SBODY] Error: Failed to create Dynamics Body tag with ID {dynamics_tag_id}"
                )
                raise RuntimeError("Failed to create Dynamics Body tag")

            tag.SetName(tag_name)
            self.log(f"[C4D SBODY] Successfully created dynamics tag: {tag_name}")

            # --- Potential Issue Area ---
            # RIGID_BODY_SOFTBODY might be deprecated in newer C4D versions.
            # This might need adjustment based on testing with the target C4D version.
            # A more modern approach uses RIGID_BODY_TYPE = 2
            try:
                # Try modern approach first
                if hasattr(c4d, "RIGID_BODY_TYPE"):
                    tag[c4d.RIGID_BODY_TYPE] = getattr(
                        c4d, "RIGID_BODY_TYPE_SOFTBODY", 2
                    )  # Use constant or fallback value 2
                    self.log(
                        f"[C4D SBODY] Set RIGID_BODY_TYPE to Soft Body ({tag[c4d.RIGID_BODY_TYPE]})"
                    )
                elif hasattr(c4d, "RIGID_BODY_SOFTBODY"):
                    # Fallback to older attribute if modern one doesn't exist
                    tag[c4d.RIGID_BODY_SOFTBODY] = True
                    self.log("[C4D SBODY] Set RIGID_BODY_SOFTBODY to True (legacy)")
                else:
                    self.log(
                        "[C4D SBODY] ## Warning ##: Cannot find suitable parameter to enable Soft Body mode."
                    )

                # Common properties (assuming these IDs are stable)
                tag[c4d.RIGID_BODY_DYNAMIC] = 1  # Enable dynamics
                tag[c4d.RIGID_BODY_MASS] = float(mass_val)

                # Stiffness might also have changed ID, add check
                softbody_stiffness_id = getattr(
                    c4d, "RIGID_BODY_SOFTBODY_STIFFNESS", 1110
                )  # Example ID 1110
                if tag.HasParameter(softbody_stiffness_id):
                    tag[softbody_stiffness_id] = (
                        float(stiff_val) / 100.0
                    )  # Assume 0-100 input
                    self.log(
                        f"[C4D SBODY] Set stiffness parameter ID {softbody_stiffness_id}"
                    )
                else:
                    self.log(
                        f"[C4D SBODY] ## Warning ##: Stiffness parameter ID {softbody_stiffness_id} not found."
                    )

            except AttributeError as ae:
                self.log(
                    f"[**ERROR**] Missing Dynamics attribute: {ae}. Dynamics setup might be incomplete."
                )
                # Don't raise, just log, tag might still be useful partially
            except Exception as e_tag:
                self.log(f"[**ERROR**] Error setting dynamics parameters: {e_tag}")
                # Don't raise, try inserting tag anyway

            target_obj.InsertTag(tag)
            doc.AddUndo(c4d.UNDOTYPE_NEW, tag)
            c4d.EventAdd()

            # Return context
            return {
                "object_name": obj_actual_name,
                "object_guid": str(target_obj.GetGUID()),  # Added GUID
                "tag_name": tag.GetName(),
                "stiffness_set": float(stiff_val),  # Report value requested
                "mass_set": float(mass_val),  # Report value requested
            }

        # Execute on main thread
        try:
            result = self.execute_on_main_thread(
                create_soft_body_safe,
                args=(obj, name, stiffness, mass, obj.GetName()),
            )
            # Check result structure from execute_on_main_thread
            if isinstance(result, dict) and "error" in result:
                return result  # Propagate error
            elif isinstance(result, dict) and result.get("status") == "completed_none":
                return {
                    "error": "Soft body creation function returned None unexpectedly."
                }
            else:
                return {"soft_body": result}  # Wrap successful result

        except Exception as e:
            # Catch errors related to execute_on_main_thread itself
            self.log(
                f"[**ERROR**] Failed to execute soft body creation via main thread: {e}\n{traceback.format_exc()}"
            )
            return {"error": f"Failed to queue/execute Soft Body creation: {str(e)}"}

    def handle_apply_dynamics(self, command):
        """Handle apply_dynamics command with GUID support."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        # --- MODIFIED: Identify target object ---
        identifier = None
        use_guid = False
        if command.get("guid"):
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[DYNAMICS] Using GUID identifier: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            use_guid = False
            self.log(f"[DYNAMICS] Using Name identifier: '{identifier}'")
        else:
            return {"error": "No object identifier ('guid' or 'object_name') provided."}

        # Find target object using the determined method
        obj = self.find_object_by_name(doc, identifier, use_guid=use_guid)
        if obj is None:
            search_type = "GUID" if use_guid else "Name"
            return {
                "error": f"Object '{identifier}' (searched by {search_type}) not found for dynamics."
            }
        # --- END MODIFIED ---

        tag_type = command.get("tag_type", "rigid_body").lower()
        params = command.get("parameters", {})
        tag_name = command.get(
            "tag_name", f"{obj.GetName()} {tag_type.replace('_',' ').title()}"
        )  # Default name

        try:
            # Use Tdynamicsbody if available, fallback to old ID
            dynamics_tag_id = getattr(c4d, "Tdynamicsbody", 180000102)
            self.log(
                f"[DYNAMICS] Using Dynamics Tag ID: {dynamics_tag_id} for type '{tag_type}'"
            )

            doc.StartUndo()  # Start undo block
            tag = obj.MakeTag(dynamics_tag_id)  # Use MakeTag for safer insertion
            if tag is None:
                raise RuntimeError(
                    f"Failed to create Dynamics tag (ID: {dynamics_tag_id}) on '{obj.GetName()}'"
                )

            tag.SetName(tag_name)
            bc = tag.GetDataInstance()
            if not bc:
                raise RuntimeError("Failed to get BaseContainer for dynamics tag")

            # Map tag_type string to RIGID_BODY_TYPE enum value
            type_map = {
                "rigid_body": getattr(c4d, "RIGID_BODY_TYPE_RIGIDBODY", 1),  # Usually 1
                "collider": getattr(c4d, "RIGID_BODY_TYPE_COLLIDER", 0),  # Usually 0
                "ghost": getattr(c4d, "RIGID_BODY_TYPE_GHOST", 3),  # Usually 3
                "soft_body": getattr(c4d, "RIGID_BODY_TYPE_SOFTBODY", 2),  # Usually 2
            }
            dynamics_type = type_map.get(tag_type)
            if dynamics_type is None:
                self.log(
                    f"Warning: Unknown dynamics tag_type '{tag_type}'. Defaulting to Collider."
                )
                dynamics_type = type_map["collider"]

            # Set dynamics type and enable
            bc[c4d.RIGID_BODY_TYPE] = dynamics_type
            bc[c4d.RIGID_BODY_ENABLED] = True

            # Apply common parameters from the 'params' dictionary safely
            if "mass" in params:
                try:
                    bc[c4d.RIGID_BODY_MASS_TYPE] = getattr(
                        c4d, "RIGID_BODY_MASS_TYPE_CUSTOM", 1
                    )
                    bc[c4d.RIGID_BODY_MASS_CUSTOM] = float(params["mass"])
                except (ValueError, TypeError, AttributeError) as e:
                    self.log(
                        f"Warning: Invalid/unsupported mass value '{params['mass']}': {e}"
                    )
            if "friction" in params:
                try:
                    bc[c4d.RIGID_BODY_FRICTION] = float(params["friction"])
                except (ValueError, TypeError, AttributeError) as e:
                    self.log(
                        f"Warning: Invalid/unsupported friction value '{params['friction']}': {e}"
                    )
            # Use BOUNCE as it's the more common ID name than ELASTICITY
            if "bounce" in params or "elasticity" in params:
                bounce_val = params.get(
                    "bounce", params.get("elasticity")
                )  # Accept either key
                try:
                    bc[c4d.RIGID_BODY_BOUNCE] = float(bounce_val)
                except (ValueError, TypeError, AttributeError) as e:
                    self.log(
                        f"Warning: Invalid/unsupported bounce/elasticity value '{bounce_val}': {e}"
                    )
            if "collision_shape" in params:
                shape_map = {
                    "auto": getattr(c4d, "RIGID_BODY_SHAPE_AUTO", 0),
                    "box": getattr(c4d, "RIGID_BODY_SHAPE_BOX", 1),
                    "sphere": getattr(c4d, "RIGID_BODY_SHAPE_SPHERE", 2),
                    "capsule": getattr(c4d, "RIGID_BODY_SHAPE_CAPSULE", 3),
                    "cylinder": getattr(c4d, "RIGID_BODY_SHAPE_CYLINDER", 4),
                    "cone": getattr(c4d, "RIGID_BODY_SHAPE_CONE", 5),
                    "static_mesh": getattr(c4d, "RIGID_BODY_SHAPE_STATICMESH", 7),
                    "moving_mesh": getattr(c4d, "RIGID_BODY_SHAPE_MOVINGMESH", 8),
                }
                shape_val = shape_map.get(str(params["collision_shape"]).lower())
                if shape_val is not None:
                    try:
                        bc[c4d.RIGID_BODY_SHAPE] = shape_val
                    except AttributeError as e:
                        self.log(f"Warning: Collision shape parameter not found: {e}")
                else:
                    self.log(
                        f"Warning: Invalid collision_shape value '{params['collision_shape']}'"
                    )
            else:  # Default collision shape if not specified
                try:
                    bc[c4d.RIGID_BODY_SHAPE] = getattr(c4d, "RIGID_BODY_SHAPE_AUTO", 0)
                except AttributeError as e:
                    self.log(
                        f"Warning: Default collision shape parameter not found: {e}"
                    )

            # No need for obj.InsertTag(tag) because MakeTag already inserts it
            doc.AddUndo(c4d.UNDOTYPE_NEW, tag)  # Add undo for the new tag
            doc.EndUndo()  # End undo block
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            return {
                "dynamics": {
                    "object_name": obj.GetName(),
                    "object_guid": str(obj.GetGUID()),
                    "tag_name": tag.GetName(),
                    "tag_type_applied": tag_type,
                    "parameters_received": params,  # Echo back received params for verification
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo is ended on error
            self.log(
                f"[**ERROR**] Error applying dynamics: {e}\n{traceback.format_exc()}"
            )
            return {
                "error": f"Failed to apply Dynamics tag: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_create_abstract_shape(self, command):
        """Handle create_abstract_shape command with context and C4D 2025 compatibility."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        shape_type = command.get("shape_type", "metaball").lower()
        # Accept both "name" and "object_name"
        requested_name = command.get("name") or command.get(
            "object_name", f"{shape_type.capitalize()}"
        )
        position_list = command.get("position", [0, 0, 0])

        # Safely parse position
        position = [0.0, 0.0, 0.0]
        if isinstance(position_list, list) and len(position_list) >= 3:
            try:
                position = [float(p) for p in position_list[:3]]
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid position data {position_list}")

        self.log(
            f"[C4D ABSTRCTSHAPE] Creating abstract shape '{shape_type}' with requested name: '{requested_name}'"
        )

        shape = None  # Initialize shape variable
        try:
            shape_types = {
                "metaball": 5125,
                "blob": 5119,
                "loft": 5107,
                "sweep": 5118,
                "atom": 5168,
                "platonic": 5170,
                "cloth": 5186,
                "landscape": 5119,
                "extrude": 5116,
            }
            shape_type_id = shape_types.get(shape_type, shape_types["metaball"])
            self.log(
                f"[C4D ABSTRCTSHAPE] Creating abstract shape of type: {shape_type} (ID: {shape_type_id})"
            )

            doc.StartUndo()  # Start undo block
            shape = c4d.BaseObject(shape_type_id)
            if shape is None:
                raise RuntimeError(f"Failed to create {shape_type} object")

            shape.SetName(requested_name)
            shape.SetAbsPos(c4d.Vector(*position))

            child_objects_context = {}  # Store context for children

            # Add children based on type (using original logic)
            if shape_type in ["metaball", "blob"]:
                self.log(f"[C4D ABSTRCTSHAPE] Creating child sphere for {shape_type}")
                sphere = c4d.BaseObject(c4d.Osphere)
                if sphere:
                    child_req_name = (
                        f"{requested_name}_Sphere"  # Use requested name of parent
                    )
                    sphere.SetName(child_req_name)
                    sphere.SetAbsScale(c4d.Vector(2.0, 2.0, 2.0))  # Use floats
                    bc = sphere.GetDataInstance()
                    if bc:
                        bc.SetFloat(c4d.PRIM_SPHERE_RAD, 50.0)  # Use floats
                    sphere.InsertUnder(shape)
                    doc.AddUndo(c4d.UNDOTYPE_NEW, sphere)
                    # Add child context
                    child_actual_name = sphere.GetName()
                    child_guid = str(sphere.GetGUID())
                    child_objects_context["sphere"] = {
                        "requested_name": child_req_name,
                        "actual_name": child_actual_name,
                        "guid": child_guid,
                    }
                    self.register_object_name(sphere, child_req_name)  # Register child
                else:
                    self.log(f"Warning: Failed to create child sphere for {shape_type}")

            elif shape_type in ("loft", "sweep"):
                self.log(
                    f"[C4D ABSTRCTSHAPE] Creating profile and path splines for {shape_type}"
                )
                spline = c4d.BaseObject(c4d.Osplinecircle)
                path = c4d.BaseObject(c4d.Osplinenside)

                if spline:
                    child_req_name = f"{requested_name}_Profile"
                    spline.SetName(child_req_name)
                    spline.InsertUnder(shape)
                    doc.AddUndo(c4d.UNDOTYPE_NEW, spline)
                    child_actual_name = spline.GetName()
                    child_guid = str(spline.GetGUID())
                    child_objects_context["profile"] = {
                        "requested_name": child_req_name,
                        "actual_name": child_actual_name,
                        "guid": child_guid,
                    }
                    self.register_object_name(spline, child_req_name)
                else:
                    self.log("Warning: Failed to create profile spline")

                if path:
                    child_req_name = f"{requested_name}_Path"
                    path.SetName(child_req_name)
                    path.SetAbsPos(c4d.Vector(0, 50, 0))
                    path.InsertUnder(shape)
                    doc.AddUndo(c4d.UNDOTYPE_NEW, path)
                    child_actual_name = path.GetName()
                    child_guid = str(path.GetGUID())
                    child_objects_context["path"] = {
                        "requested_name": child_req_name,
                        "actual_name": child_actual_name,
                        "guid": child_guid,
                    }
                    self.register_object_name(path, child_req_name)
                else:
                    self.log("Warning: Failed to create path spline")

            # Insert the main shape object
            doc.InsertObject(shape)
            doc.AddUndo(c4d.UNDOTYPE_NEW, shape)
            doc.EndUndo()  # End undo block
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            actual_name = shape.GetName()
            guid = str(shape.GetGUID())
            pos_vec = shape.GetAbsPos()
            shape_type_name = self.get_object_type_name(shape)  # Get user friendly name

            # Register the main shape object
            self.register_object_name(shape, requested_name)

            return {
                "shape": {
                    "requested_name": requested_name,
                    "actual_name": actual_name,
                    "guid": guid,
                    "type": shape_type_name,  # User friendly type
                    "type_id": shape.GetType(),  # C4D ID
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                    "child_objects": child_objects_context,  # Include context of children
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo is ended on error
            self.log(
                f"[**ERROR**] Error creating abstract shape '{requested_name}': {str(e)}\n{traceback.format_exc()}"
            )
            # Clean up shape if created but not inserted
            if shape and not shape.GetDocument():
                try:
                    shape.Remove()
                except:
                    pass
            return {
                "error": f"Failed to create abstract shape: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def _find_by_guid_recursive(self, start_obj, guid):
        """Recursively search for an object with a specific GUID."""
        current_obj = start_obj
        while current_obj:
            if str(current_obj.GetGUID()) == guid:
                return current_obj

            # Check children recursively
            child = current_obj.GetDown()
            if child:
                result = self._find_by_guid_recursive(child, guid)
                if result:
                    return result

            current_obj = current_obj.GetNext()
        return None

    def _get_all_objects(self, doc):
        """Get all objects in the document for efficient searching.

        This method uses optimal strategies for Cinema 4D 2025 to collect all objects
        in the scene without missing anything.
        """
        all_objects = []
        found_ids = set()  # To avoid duplicates

        # Method 1: Standard hierarchy traversal
        def collect_recursive(obj):
            if obj is None:
                return

            obj_id = str(obj.GetGUID())
            if obj_id not in found_ids:
                all_objects.append(obj)
                found_ids.add(obj_id)

            # Get children
            child = obj.GetDown()
            if child:
                collect_recursive(child)

            # Get siblings
            next_obj = obj.GetNext()
            if next_obj:
                collect_recursive(next_obj)

        # Start collection from root
        collect_recursive(doc.GetFirstObject())

        # Method 2: Use GetObjects API if available in this version
        try:
            if hasattr(doc, "GetObjects"):
                objects = doc.GetObjects()
                for obj in objects:
                    obj_id = str(obj.GetGUID())
                    if obj_id not in found_ids:
                        all_objects.append(obj)
                        found_ids.add(obj_id)
        except Exception as e:
            self.log(f"[**ERROR**] Error using GetObjects API: {str(e)}")

        # Method 3: Check for any missed MoGraph objects
        try:
            # Direct check for Cloners
            if hasattr(c4d, "Omgcloner"):
                # Use object type filtering to find cloners
                for obj in all_objects[:]:  # Use a copy to avoid modification issues
                    if (
                        obj.GetType() == c4d.Omgcloner
                        and str(obj.GetGUID()) not in found_ids
                    ):
                        all_objects.append(obj)
                        found_ids.add(str(obj.GetGUID()))
        except Exception as e:
            self.log(f"[**ERROR**] Error checking for MoGraph objects: {str(e)}")

        self.log(f"[C4D] Found {len(all_objects)} objects in document")
        return all_objects

    def handle_create_light(self, command):
        """Light creation with context and EXACT 2025.0 SDK parameters"""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        light_type = command.get("type", "spot").lower()
        # Use requested name or generate one
        requested_name = (
            command.get("name")
            or command.get("object_name")
            or f"MCP_{light_type.capitalize()}Light_{int(time.time()) % 1000}"
        )
        # Handle test harness name if provided
        if not requested_name and command.get("from_test_harness"):
            requested_name = "Test_Light"

        position_list = command.get("position", [0, 100, 0])
        color_list = command.get("color", [1, 1, 1])
        intensity = command.get("intensity", 100)
        temperature = command.get("temperature", 6500)
        width = command.get("width", 200)
        height = command.get("height", 200)

        LIGHT_TYPE_MAP = {"point": 0, "spot": 1, "area": 8, "infinite": 3}
        if light_type not in LIGHT_TYPE_MAP:
            valid_types = ", ".join(LIGHT_TYPE_MAP.keys())
            return {
                "error": f"Invalid light type: '{light_type}'. Valid: {valid_types}"
            }

        light = None  # Initialize light variable
        try:
            doc.StartUndo()  # Start undo block
            light = c4d.BaseObject(c4d.Olight)
            if not light:
                raise RuntimeError("Light creation failed")

            light_code = LIGHT_TYPE_MAP[light_type]
            light[c4d.LIGHT_TYPE] = light_code
            light.SetName(requested_name)
            self.log(
                f"[C4D LIGHT] Set requested name '{requested_name}' before insertion."
            )  # Log name set

            # Safely set position, color, brightness
            try:
                light.SetAbsPos(c4d.Vector(*[float(x) for x in position_list[:3]]))
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid light position {position_list}")
            try:
                light[c4d.LIGHT_COLOR] = c4d.Vector(
                    *[max(0.0, min(1.0, float(c))) for c in color_list[:3]]
                )  # Clamp color 0-1
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid light color {color_list}")
            try:
                light[c4d.LIGHT_BRIGHTNESS] = max(
                    0.0, float(intensity) / 100.0
                )  # Clamp brightness >= 0
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid light intensity {intensity}")

            # Temperature handling
            if hasattr(c4d, "LIGHT_TEMPERATURE"):
                try:
                    light[c4d.LIGHT_TEMPERATURE] = int(float(temperature))
                except (TypeError, ValueError):
                    self.log(f"Warning: Invalid temperature '{temperature}'")

            # Area light parameters
            if light_code == 8:  # Area light
                try:
                    light[c4d.LIGHT_AREADETAILS_SIZEX] = max(
                        0.0, float(width)
                    )  # Ensure non-negative
                except (ValueError, TypeError):
                    self.log(f"Warning: Invalid area light width {width}")
                try:
                    light[c4d.LIGHT_AREADETAILS_SIZEY] = max(
                        0.0, float(height)
                    )  # Ensure non-negative
                except (ValueError, TypeError):
                    self.log(f"Warning: Invalid area light height {height}")
                try:
                    light[c4d.LIGHT_AREADETAILS_SHAPE] = 0  # Rectangle
                except AttributeError:
                    pass  # Ignore if param doesn't exist

            # Shadow parameters
            if hasattr(c4d, "LIGHT_SHADOWTYPE"):
                try:
                    light[c4d.LIGHT_SHADOWTYPE] = 1  # Soft shadows
                except AttributeError:
                    pass  # Ignore if param doesn't exist

            doc.InsertObject(light)
            doc.AddUndo(c4d.UNDOTYPE_NEW, light)  # Add undo for new light
            doc.EndUndo()  # End undo block
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            actual_name = light.GetName()
            guid = str(light.GetGUID())
            pos_vec = light.GetAbsPos()
            light_type_name = self.get_object_type_name(light)  # Get user friendly name

            # Register the light object
            self.register_object_name(light, requested_name)

            return {
                "light": {  # Changed key from 'object' to 'light' for clarity
                    "requested_name": requested_name,
                    "actual_name": actual_name,
                    "guid": guid,
                    "type": light_type_name,  # User friendly type name
                    "type_id": light.GetType(),  # C4D ID
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                    # Optionally return other set properties for context
                    "color_set": [
                        light[c4d.LIGHT_COLOR].x,
                        light[c4d.LIGHT_COLOR].y,
                        light[c4d.LIGHT_COLOR].z,
                    ],
                    "intensity_set": light[c4d.LIGHT_BRIGHTNESS] * 100.0,
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo is ended on error
            self.log(
                f"[**ERROR**] Error creating light '{requested_name}': {str(e)}\n{traceback.format_exc()}"
            )
            # Clean up light if created but not inserted
            if light and not light.GetDocument():
                try:
                    light.Remove()
                except:
                    pass
            return {
                "error": f"Light creation failed: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_create_camera(self, command):
        """Create a new camera, optionally pointing it towards a target."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        requested_name = command.get("name", "Camera")
        position_list = command.get("position", [0, 0, 0])
        properties = command.get(
            "properties", {}
        )  # Includes focal_length, aperture, target_position etc.

        # Safely parse position
        position = [0.0, 0.0, 0.0]
        if isinstance(position_list, list) and len(position_list) >= 3:
            try:
                position = [float(p) for p in position_list[:3]]
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid camera position data {position_list}")

        camera = None
        try:
            doc.StartUndo()
            camera = c4d.BaseObject(c4d.Ocamera)
            if not camera:
                raise RuntimeError("Failed to create camera object")

            camera.SetName(requested_name)
            cam_pos_vec = c4d.Vector(*position)
            camera.SetAbsPos(cam_pos_vec)

            # --- Apply standard camera properties ---
            applied_properties = {}
            bc = camera.GetDataInstance()
            if bc:
                if "focal_length" in properties:
                    try:
                        val = float(properties["focal_length"])
                        focus_id = getattr(c4d, "CAMERAOBJECT_FOCUS", c4d.CAMERA_FOCUS)
                        bc[focus_id] = val
                        applied_properties["focal_length"] = val
                    except (ValueError, TypeError, AttributeError) as e:
                        self.log(f"Warning: Failed to set focal_length: {e}")
                if "aperture" in properties:
                    try:
                        val = float(properties["aperture"])
                        bc[c4d.CAMERAOBJECT_APERTURE] = val
                        applied_properties["aperture"] = val
                    except (ValueError, TypeError, AttributeError) as e:
                        self.log(f"Warning: Failed to set aperture: {e}")
                # Add other properties like film offset here if needed...

            # --- NEW: Handle Target Position ---
            target_pos = None
            target_list = properties.get(
                "target_position"
            )  # Expect key "target_position"
            if isinstance(target_list, list) and len(target_list) >= 3:
                try:
                    target_pos = c4d.Vector(*[float(p) for p in target_list[:3]])
                except (ValueError, TypeError):
                    self.log(f"Warning: Invalid target_position data {target_list}")
            else:
                # Default target to world origin if not specified
                target_pos = c4d.Vector(0, 0, 0)
                self.log(
                    f"No target_position provided, defaulting camera target to world origin."
                )

            if target_pos is not None:
                try:
                    # Calculate direction vector
                    direction = target_pos - cam_pos_vec
                    direction.Normalize()

                    # Calculate HPB rotation in radians
                    hpb = c4d.utils.VectorToHPB(direction)

                    # Apply rotation (SetAbsRot expects radians)
                    camera.SetAbsRot(hpb)
                    applied_properties["rotation_set_to_target"] = [
                        c4d.utils.RadToDeg(a) for a in [hpb.x, hpb.y, hpb.z]
                    ]  # Report degrees
                    self.log(
                        f"Pointed camera '{camera.GetName()}' towards target {target_list or '[0,0,0]'}"
                    )
                except Exception as e_rot:
                    self.log(
                        f"Warning: Failed to calculate or set camera rotation towards target: {e_rot}"
                    )
            # --- END NEW TARGET HANDLING ---

            doc.InsertObject(camera)
            doc.AddUndo(c4d.UNDOTYPE_NEW, camera)
            doc.SetActiveObject(camera)
            doc.EndUndo()
            c4d.EventAdd()

            self.log(f"[C4D] Created camera '{camera.GetName()}' at {position}")

            # --- Contextual Return ---
            actual_name = camera.GetName()
            guid = str(camera.GetGUID())
            pos_vec = camera.GetAbsPos()
            rot_vec_rad = camera.GetAbsRot()  # Get final rotation
            camera_type_name = self.get_object_type_name(camera)
            self.register_object_name(camera, requested_name)

            return {
                "camera": {
                    "requested_name": requested_name,
                    "actual_name": actual_name,
                    "guid": guid,
                    "type": camera_type_name,
                    "type_id": camera.GetType(),
                    "position": [pos_vec.x, pos_vec.y, pos_vec.z],
                    "rotation": [
                        c4d.utils.RadToDeg(a)
                        for a in [rot_vec_rad.x, rot_vec_rad.y, rot_vec_rad.z]
                    ],  # Return final rotation in degrees
                    "properties_applied": applied_properties,
                }
            }

        except Exception as e:
            if doc and doc.IsUndoEnabled():
                doc.EndUndo()  # Ensure undo ended
            self.log(
                f"[**ERROR**] Error creating camera '{requested_name}': {str(e)}\n{traceback.format_exc()}"
            )
            if camera and not camera.GetDocument():
                try:
                    camera.Remove()
                except:
                    pass
            return {
                "error": f"Failed to create camera: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def handle_animate_camera(self, command):
        """Handle animate_camera command with context."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        # --- MODIFIED: Identify target camera ---
        identifier = None
        use_guid = False
        if command.get("guid"):  # Check for GUID first
            identifier = command.get("guid")
            use_guid = True
            self.log(f"[ANIM CAM] Using GUID identifier: '{identifier}'")
        elif command.get("camera_name"):
            identifier = command.get("camera_name")
            use_guid = False
            self.log(f"[ANIM CAM] Using Name identifier: '{identifier}'")
        # --- END MODIFIED ---

        path_type = command.get("path_type", "linear").lower()
        positions = command.get("positions", [])
        frames = command.get("frames", [])
        create_camera = command.get("create_camera", False)
        camera_properties = command.get("camera_properties", {})  # e.g., focal_length

        camera = None
        camera_created = False
        requested_name = (
            identifier if identifier else "Animated Camera"
        )  # Use identifier as requested name if provided

        # Find existing camera if identifier provided and not creating new
        if identifier and not create_camera:
            camera = self.find_object_by_name(doc, identifier, use_guid=use_guid)
            if camera and camera.GetType() != c4d.Ocamera:
                self.log(
                    f"Warning: Object '{identifier}' found but is not a camera. Will create new."
                )
                camera = None  # Force creation
            elif camera is None:
                search_type = "GUID" if use_guid else "Name"
                self.log(
                    f"Info: Camera '{identifier}' (searched by {search_type}) not found, will create a new one."
                )

        # Create camera if needed
        if camera is None:
            doc.StartUndo()  # Start undo if creating
            camera = c4d.BaseObject(c4d.Ocamera)
            if not camera:
                return {"error": "Failed to create camera object"}

            camera.SetName(requested_name)  # Use requested name
            self.log(f"[ANIM CAM] Created new camera: {camera.GetName()}")
            camera_created = True

            # Apply properties if provided (using original logic, ensure safety)
            applied_properties = {}
            bc = camera.GetDataInstance()
            if bc:
                if "focal_length" in camera_properties:
                    try:
                        val = float(camera_properties["focal_length"])
                        focus_id = getattr(c4d, "CAMERAOBJECT_FOCUS", c4d.CAMERA_FOCUS)
                        bc[focus_id] = val
                        applied_properties["focal_length"] = val
                    except (ValueError, TypeError, AttributeError) as e:
                        self.log(f"Warning: Failed to set focal_length: {e}")
                if "aperture" in camera_properties:
                    try:
                        val = float(camera_properties["aperture"])
                        bc[c4d.CAMERAOBJECT_APERTURE] = val
                        applied_properties["aperture"] = val
                    except (ValueError, TypeError, AttributeError) as e:
                        self.log(f"Warning: Failed to set aperture: {e}")
                # Add other properties as needed...

            doc.InsertObject(camera)
            doc.AddUndo(c4d.UNDOTYPE_NEW, camera)
            doc.SetActiveObject(camera)  # Make active
            # Register the newly created camera
            self.register_object_name(camera, requested_name)
            doc.EndUndo()  # End undo block for creation
        else:
            self.log(f"[ANIM CAM] Using existing camera: '{camera.GetName()}'")

        # --- Animation Logic ---
        try:
            doc.StartUndo()  # Start undo for animation changes

            # Add default frames if only positions are provided
            if positions and not frames:
                frames = list(range(len(positions)))  # Simple frame sequence

            if not positions or not frames or len(positions) != len(frames):
                # Allow animation types without positions/frames? e.g. wiggle?
                if path_type not in ["wiggle"]:  # Add other position-less types here
                    doc.EndUndo()  # End undo as nothing happened yet
                    return {
                        "error": f"Invalid positions/frames data for animation type '{path_type}'. They must be arrays of equal length."
                    }
                else:
                    self.log(
                        f"Info: No position/frame data provided for '{path_type}', proceeding if type supports it."
                    )

            keyframe_count = 0
            frame_range_set = []

            # Set keyframes for camera positions if provided
            if positions and frames:
                for pos, frame in zip(positions, frames):
                    if isinstance(pos, list) and len(pos) >= 3:
                        # Use internal helper which already includes AddUndo
                        if self._set_position_keyframe(camera, frame, pos):
                            keyframe_count += 1
                    else:
                        self.log(
                            f"Warning: Skipping invalid position data {pos} for frame {frame}"
                        )
                if frames:
                    frame_range_set = [min(frames), max(frames)]

            # Handle spline path if requested and positions available
            path_guid = None  # Store GUID of created path
            if path_type in ["spline", "spline_oriented"] and len(positions) > 1:
                self.log("[ANIM CAM] Creating spline path and alignment tag.")
                path = c4d.BaseObject(c4d.Ospline)
                path.SetName(f"{camera.GetName()} Path")
                points = [
                    c4d.Vector(p[0], p[1], p[2])
                    for p in positions
                    if isinstance(p, list) and len(p) >= 3
                ]
                if not points:
                    self.log("Warning: No valid points for spline path creation.")
                else:
                    path.ResizeObject(len(points))
                    for i, pt in enumerate(points):
                        path.SetPoint(i, pt)

                    doc.InsertObject(path)  # Insert path into scene
                    doc.AddUndo(c4d.UNDOTYPE_NEW, path)
                    path_guid = str(path.GetGUID())  # Get GUID after insertion
                    self.register_object_name(
                        path, path.GetName()
                    )  # Register the path spline

                    # Create and apply Align to Spline tag
                    align_tag = camera.MakeTag(c4d.Talignspline)  # Use Talignspline
                    if align_tag:
                        align_tag[c4d.ALIGNTOSPLINETAG_LINK] = (
                            path  # Link the path object
                        )
                        # Set Tangential if spline_oriented? Check specific tag params if needed.
                        # align_tag[c4d.ALIGNTOSPLINETAG_TANGENTIAL] = (path_type == "spline_oriented")
                        doc.AddUndo(c4d.UNDOTYPE_NEW, align_tag)  # Add undo for new tag
                        self.log("Applied Align to Spline tag.")
                    else:
                        self.log("Warning: Failed to create Align to Spline tag.")

            # Handle other animation types (like wiggle) if needed here...
            # elif path_type == "wiggle":
            #    # Apply wiggle expression or tag... (Requires specific implementation)
            #    self.log("Info: Wiggle animation type not fully implemented in this version.")

            doc.EndUndo()  # End undo block for animation changes
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            actual_camera_name = camera.GetName()
            camera_guid = str(camera.GetGUID())

            response_data = {
                "requested_name": requested_name,  # Name used to find/create
                "actual_name": actual_camera_name,  # Final name
                "guid": camera_guid,
                "camera_created": camera_created,  # Was it created by this call?
                "path_type": path_type,
                "keyframe_count": keyframe_count,
                "frame_range_set": frame_range_set,  # Frames actually keyframed
                "spline_path_guid": path_guid,  # GUID of path spline if created
                # "properties_applied": applied_properties if camera_created else {}, # Properties set during creation
            }

            return {"camera_animation": response_data}  # Keep original top-level key
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo ended
            self.log(
                f"[**ERROR**] Error animating camera '{requested_name}': {str(e)}\n{traceback.format_exc()}"
            )
            # Clean up camera if created but not inserted
            if camera and not camera.GetDocument():
                try:
                    camera.Remove()
                except:
                    pass
            return {
                "error": f"Failed to animate camera: {str(e)}",
                "traceback": traceback.format_exc(),
            }

    def _get_redshift_material_id(self):
        """Detect Redshift material ID by examining existing materials.

        This function scans the active document for materials with type IDs
        in the range typical for Redshift materials (over 1,000,000).

        Returns:
            A BaseMaterial with the detected Redshift material type or None if not found
        """
        doc = c4d.documents.GetActiveDocument()

        # Look for existing Redshift materials to detect the proper ID
        for mat in doc.GetMaterials():
            mat_type = mat.GetType()
            if mat_type >= 1000000:
                self.log(
                    f"[C4D RS] Found existing Redshift material with type ID: {mat_type}"
                )
                # Try to create a material with this ID
                try:
                    rs_mat = c4d.BaseMaterial(mat_type)
                    if rs_mat and rs_mat.GetType() == mat_type:
                        self.log(
                            f"[C4D RS] Successfully created Redshift material using detected ID: {mat_type}"
                        )
                        return rs_mat
                except:
                    pass

        # If Python scripting can create Redshift materials, try this method
        try:
            # Execute a Python script to create a Redshift material
            script = """
                import c4d
                doc = c4d.documents.GetActiveDocument()
                # Try with known Redshift ID
                rs_mat = c4d.BaseMaterial(1036224)
                if rs_mat:
                    rs_mat.SetName("TempRedshiftMaterial")
                    doc.InsertMaterial(rs_mat)
                    c4d.EventAdd()
                """
            # Only try script-based approach if explicitly allowed
            if (
                hasattr(c4d, "modules")
                and hasattr(c4d.modules, "net")
                and hasattr(c4d.modules.net, "Execute")
            ):
                # Execute in a controlled way that won't affect normal operation
                import tempfile, os

                script_path = None
                try:
                    with tempfile.NamedTemporaryFile(suffix=".py", delete=False) as f:
                        f.write(script.encode("utf-8"))
                        script_path = f.name

                    # Try to execute this script
                    self.execute_on_main_thread(
                        lambda: c4d.modules.net.Execute(script_path)
                    )
                finally:
                    # Always clean up the temp file
                    if script_path and os.path.exists(script_path):
                        try:
                            os.unlink(script_path)
                        except:
                            pass

            # Now look for the material we created
            temp_mat = self._find_material_by_name(doc, "TempRedshiftMaterial")
            if temp_mat and temp_mat.GetType() >= 1000000:
                self.log(
                    f"[C4D RS] Created Redshift material via script with type ID: {temp_mat.GetType()}"
                )
                # Clean up the temporary material
                doc.RemoveMaterial(temp_mat)
                c4d.EventAdd()
                # Create a fresh material with this ID
                return c4d.BaseMaterial(temp_mat.GetType())
        except Exception as e:
            self.log(
                f"[C4D RS] Script-based Redshift material creation failed: {str(e)}"
            )

        # No Redshift materials found
        return None

    def _find_material_by_name(self, doc, name):
        """Find a material by name in the document.

        Args:
            doc: The active Cinema 4D document
            name: The name of the material to find

        Returns:
            The material if found, None otherwise
        """
        if not name:
            self.log(f"[C4D] ## Warning ##: Empty material name provided")
            return None

        # Get all materials in the document
        materials = doc.GetMaterials()

        # First pass: exact match
        for mat in materials:
            if mat.GetName() == name:
                return mat

        # Second pass: case-insensitive match
        name_lower = name.lower()
        closest_match = None
        for mat in materials:
            if mat.GetName().lower() == name_lower:
                closest_match = mat
                self.log(
                    f"[C4D] Found case-insensitive match for material '{name}': '{mat.GetName()}'"
                )
                break

        if closest_match:
            return closest_match

        self.log(f"[C4D] Material not found: '{name}'")

        # If material not found, list available materials to aid debugging
        if materials:
            material_names = [mat.GetName() for mat in materials]
            self.log(f"[C4D] Available materials: {', '.join(material_names)}")

        return None

    def _is_redshift_like_material(self, mat):
        """Return True when a material looks like a Redshift/plugin-owned material."""
        if mat is None:
            return False

        mat_type = mat.GetType()
        redshift_id = getattr(c4d, "ID_REDSHIFT_MATERIAL", None)

        if redshift_id is not None and mat_type == redshift_id:
            return True

        # Existing scenes commonly store RS materials as high plugin IDs even when
        # the Redshift Python module itself is unavailable.
        return mat_type >= 1000000

    def _iter_scene_objects(self, root):
        """Yield scene objects iteratively to avoid recursion limits."""
        stack = [root] if root else []

        while stack:
            obj = stack.pop()
            while obj:
                yield obj
                child = obj.GetDown()
                if child:
                    stack.append(child)
                obj = obj.GetNext()

    def _descid_to_path(self, descid):
        """Convert a DescID into a JSON-safe list of integer IDs."""
        try:
            return [int(descid[i].id) for i in range(descid.GetDepth())]
        except Exception:
            return []

    def _serialize_material_value(self, value, depth=0):
        """Best-effort serializer for C4D/Redshift material values."""
        if value is None:
            return None

        if isinstance(value, bool):
            return value

        if isinstance(value, int):
            return int(value)

        if isinstance(value, float):
            if math.isfinite(value):
                return float(value)
            return str(value)

        if isinstance(value, str):
            return value

        if isinstance(value, c4d.Vector):
            return [float(value.x), float(value.y), float(value.z)]

        if isinstance(value, (list, tuple)):
            return [self._serialize_material_value(item, depth + 1) for item in value]

        if isinstance(value, c4d.BaseContainer):
            entries = []
            truncated = False
            try:
                for index, (key, child_value) in enumerate(value):
                    if index >= 10:
                        truncated = True
                        break
                    entries.append(
                        {
                            "key": int(key),
                            "value": self._serialize_material_value(
                                child_value, depth + 1
                            ),
                        }
                    )
            except Exception as exc:
                return {
                    "type": "BaseContainer",
                    "error": str(exc),
                }

            return {
                "type": "BaseContainer",
                "entries": entries,
                "truncated": truncated,
            }

        if isinstance(value, type):
            return {
                "type": "type",
                "name": value.__name__,
            }

        return {
            "type": type(value).__name__,
            "repr": repr(value),
        }

    def _sample_material_preview(self, mat, grid_size=5):
        """Sample the material preview bitmap for a representative color."""
        try:
            bmp = mat.GetPreview(0)
        except Exception as exc:
            return {"available": False, "error": str(exc)}

        if bmp is None:
            return {"available": False, "error": "no_preview"}

        width = bmp.GetBw()
        height = bmp.GetBh()
        if width <= 0 or height <= 0:
            return {"available": False, "error": "zero_size_preview"}

        center_rgb = list(bmp.GetPixel(width // 2, height // 2))

        margin_x = max(1, width // 5)
        margin_y = max(1, height // 5)
        x_start, x_end = margin_x, max(margin_x, width - margin_x)
        y_start, y_end = margin_y, max(margin_y, height - margin_y)

        samples = []
        for i in range(grid_size):
            for j in range(grid_size):
                x = x_start + (x_end - x_start) * i // max(1, grid_size - 1)
                y = y_start + (y_end - y_start) * j // max(1, grid_size - 1)
                samples.append(bmp.GetPixel(x, y))

        avg_r = sum(sample[0] for sample in samples) // len(samples)
        avg_g = sum(sample[1] for sample in samples) // len(samples)
        avg_b = sum(sample[2] for sample in samples) // len(samples)

        return {
            "available": True,
            "size": [width, height],
            "center_rgb": center_rgb,
            "average_rgb": [avg_r, avg_g, avg_b],
            "average_hex": f"#{avg_r:02x}{avg_g:02x}{avg_b:02x}",
            "sample_count": len(samples),
        }

    def _collect_material_assignments(self, doc, material):
        """Find all texture tags in the scene that reference a material."""
        assignments = []
        for obj in self._iter_scene_objects(doc.GetFirstObject()):
            tag = obj.GetFirstTag()
            while tag:
                if tag.GetType() == c4d.Ttexture:
                    try:
                        tag_material = tag[c4d.TEXTURETAG_MATERIAL]
                    except Exception:
                        tag_material = None

                    if tag_material == material:
                        assignment = {"object": obj.GetName()}
                        try:
                            assignment["projection"] = int(
                                tag[c4d.TEXTURETAG_PROJECTION]
                            )
                        except Exception:
                            pass

                        try:
                            restriction = tag[c4d.TEXTURETAG_RESTRICTION]
                            if restriction:
                                assignment["restriction"] = restriction
                        except Exception:
                            pass

                        assignments.append(assignment)

                tag = tag.GetNext()

        return assignments

    def _collect_material_description(self, mat):
        """Collect readable description entries for a material."""
        entries = []
        try:
            description = mat.GetDescription(c4d.DESCFLAGS_DESC_0)
        except Exception as exc:
            return {"error": str(exc), "entries": entries}

        for bc, descid, groupid in description:
            name = ""
            try:
                name = bc.GetString(c4d.DESC_NAME) or ""
            except Exception:
                name = ""

            path = self._descid_to_path(descid)
            record = {
                "id_path": path,
                "id": path[0] if path else None,
            }
            if name:
                record["name"] = name

            try:
                value = mat[descid]
                serialized_value = self._serialize_material_value(value)
                if serialized_value is not None:
                    record["value"] = serialized_value
            except Exception as exc:
                record["value_error"] = str(exc)

            if record.get("name") or "value" in record or "value_error" in record:
                entries.append(record)

        return {"entries": entries}

    def _collect_material_container(self, mat):
        """Collect safe values from a material's BaseContainer."""
        container = mat.GetDataInstance()
        if container is None:
            return {"entries": []}

        entries = []
        try:
            for key, value in container:
                entries.append(
                    {
                        "id": int(key),
                        "value": self._serialize_material_value(value),
                    }
                )
        except Exception as exc:
            return {
                "entries": entries,
                "error": str(exc),
            }

        return {"entries": entries}

    def _summarize_graph_nodes(self, graph, max_nodes=25):
        """Return a compact summary of graph nodes when a node graph is available."""
        try:
            import maxon
        except Exception:
            maxon = None

        node_entries = []
        for index, node in enumerate(graph.GetNodes()):
            if index >= max_nodes:
                break

            entry = {"id": str(node.GetId())}

            try:
                entry["kind"] = str(node.GetKind())
            except Exception:
                pass

            if maxon is not None:
                try:
                    asset_id_value = node.GetValue("net.maxon.node.attribute.assetid")
                    if asset_id_value:
                        asset_id = str(asset_id_value)
                        if asset_id.startswith("(") and "," in asset_id:
                            asset_id = asset_id[1:].split(",", 1)[0]
                        entry["asset_id"] = asset_id
                except Exception:
                    pass

                try:
                    node_name = node.GetValue(maxon.NODE.BASE.NAME)
                    if node_name is None:
                        node_name = node.GetValue(maxon.EffectiveName)
                    if node_name:
                        entry["name"] = str(node_name)
                except Exception:
                    pass

            try:
                entry["input_count"] = len(node.GetInputs())
            except Exception:
                pass

            try:
                entry["output_count"] = len(node.GetOutputs())
            except Exception:
                pass

            node_entries.append(entry)

        return node_entries

    def _inspect_redshift_nodespace_graph(self, mat):
        """Try to inspect the Redshift node graph via the Maxon node-space API."""
        graph_info = {
            "accessible": False,
            "candidate_spaces": [],
            "backend": "nodespace",
            "probe_strategy": "renderengine-style-node-material-reference",
            "shader_network_type_match": bool(mat.CheckType(1036224)),
        }

        try:
            import maxon
        except Exception as exc:
            graph_info["reason"] = f"maxon import failed: {exc}"
            return graph_info

        active_space = None
        try:
            active_space = c4d.GetActiveNodeSpaceId()
        except Exception:
            active_space = None

        if active_space:
            graph_info["active_node_space"] = str(active_space)

        node_material_ref = None
        try:
            node_material_ref = mat.GetNodeMaterialReference()
        except Exception as exc:
            graph_info["node_material_reference_error"] = str(exc)

        if node_material_ref is not None:
            graph_info["node_material_reference"] = repr(node_material_ref)

            for attr_name, key_name in [
                ("IsNodeBased", "is_node_based"),
                ("GetAllNimbusRefs", "nimbus_ref_count"),
            ]:
                try:
                    attr = getattr(node_material_ref, attr_name)
                    value = attr()
                    if key_name == "nimbus_ref_count":
                        value = len(value)
                    graph_info[key_name] = value
                except Exception:
                    pass

        wrapper_node_material = None
        try:
            wrapper_node_material = c4d.NodeMaterial(mat)
            graph_info["node_material_wrapper"] = repr(wrapper_node_material)
        except Exception as exc:
            graph_info["node_material_wrapper_error"] = str(exc)

        candidate_space_ids = []
        for raw_space in [
            active_space,
            "com.redshift3d.redshift4c4d.class.nodespace",
            "com.redshift3d.redshift.class.nodespace",
            "net.maxon.nodespace.standard",
        ]:
            if raw_space is None:
                continue
            space_id = str(raw_space)
            if space_id and space_id not in candidate_space_ids:
                candidate_space_ids.append(space_id)

        for space_id in candidate_space_ids:
            candidate = {"id": space_id}
            try:
                maxon_space = maxon.Id(space_id)
            except Exception as exc:
                candidate["id_error"] = str(exc)
                graph_info["candidate_spaces"].append(candidate)
                continue

            for label, ref in [
                ("reference", node_material_ref),
                ("wrapper", wrapper_node_material),
            ]:
                if ref is None:
                    continue

                try:
                    candidate[f"{label}_has_space_string"] = bool(ref.HasSpace(space_id))
                except Exception as exc:
                    candidate[f"{label}_has_space_string_error"] = str(exc)

                try:
                    candidate[f"{label}_has_space_id"] = bool(ref.HasSpace(maxon_space))
                except Exception as exc:
                    candidate[f"{label}_has_space_id_error"] = str(exc)

                for graph_mode, graph_arg in [("string", space_id), ("id", maxon_space)]:
                    try:
                        graph = ref.GetGraph(graph_arg)
                        candidate[f"{label}_graph_{graph_mode}"] = graph is not None
                        if graph is None:
                            continue

                        root = graph.GetRoot()
                        nodes = self._summarize_graph_nodes(graph)
                        candidate[f"{label}_graph_{graph_mode}_node_count"] = len(nodes)
                        candidate[f"{label}_graph_{graph_mode}_nodes"] = nodes
                        candidate[f"{label}_graph_{graph_mode}_root"] = (
                            repr(root) if root else None
                        )

                        graph_info["candidate_spaces"].append(candidate)
                        graph_info["accessible"] = True
                        graph_info["selected_space"] = space_id
                        graph_info["selected_probe"] = f"{label}:{graph_mode}"
                        graph_info["node_count"] = len(nodes)
                        graph_info["nodes"] = nodes
                        graph_info["root"] = repr(root) if root else None
                        return graph_info
                    except Exception as exc:
                        candidate[f"{label}_graph_{graph_mode}_error"] = str(exc)

            try:
                nimbus_ref = mat.GetNimbusRef(space_id)
                candidate["nimbus_ref"] = repr(nimbus_ref)
                candidate["nimbus_ref_available"] = nimbus_ref is not None
            except Exception as exc:
                candidate["nimbus_ref_error"] = str(exc)

            graph_info["candidate_spaces"].append(candidate)

        graph_info["reason"] = "No accessible Redshift node space found"
        return graph_info

    def _collect_graphview_port_entries(self, node):
        """Collect GraphView port metadata and connected destination ports."""
        port_entries = []
        outgoing_connections = []

        for direction, getter in [("input", node.GetInPorts), ("output", node.GetOutPorts)]:
            try:
                ports = list(getter())
            except Exception:
                ports = []

            for port in ports:
                entry = {
                    "direction": direction,
                }

                try:
                    entry["name"] = port.GetName(node)
                except Exception as exc:
                    entry["name_error"] = str(exc)

                try:
                    entry["main_id"] = int(port.GetMainID())
                except Exception as exc:
                    entry["main_id_error"] = str(exc)

                try:
                    entry["sub_id"] = int(port.GetSubID())
                except Exception as exc:
                    entry["sub_id_error"] = str(exc)

                try:
                    entry["connection_count"] = int(port.GetNrOfConnections())
                except Exception:
                    entry["connection_count"] = 0

                if direction == "output":
                    try:
                        destination_ports = list(port.GetDestination())
                    except Exception as exc:
                        destination_ports = []
                        entry["destination_error"] = str(exc)

                    if destination_ports:
                        entry["destination_count"] = len(destination_ports)
                        outgoing_connections.append(
                            {
                                "from_node": node.GetName(),
                                "from_port": entry.get("name"),
                                "from_main_id": entry.get("main_id"),
                                "from_sub_id": entry.get("sub_id"),
                                "destination_ports": destination_ports,
                            }
                        )

                port_entries.append(entry)

        return port_entries, outgoing_connections

    def _inspect_redshift_graphview_graph(self, mat, max_nodes=50, max_connections=200):
        """Inspect Redshift shader graphs via the legacy GraphView API when available."""
        graph_info = {
            "accessible": False,
            "backend": "redshift_graphview",
        }

        try:
            import redshift
        except Exception as exc:
            graph_info["reason"] = f"redshift import failed: {exc}"
            return graph_info

        graph_info["redshift_module_imported"] = True

        try:
            graph_info["is_instance_mrsmaterial"] = bool(
                mat.IsInstanceOf(redshift.Mrsmaterial)
            )
        except Exception as exc:
            graph_info["is_instance_mrsmaterial_error"] = str(exc)

        try:
            node_master = redshift.GetRSMaterialNodeMaster(mat)
        except Exception as exc:
            graph_info["reason"] = f"GetRSMaterialNodeMaster failed: {exc}"
            return graph_info

        if node_master is None:
            graph_info["reason"] = "GetRSMaterialNodeMaster returned None"
            return graph_info

        graph_info["node_master"] = repr(node_master)

        try:
            root = node_master.GetRoot()
        except Exception as exc:
            graph_info["reason"] = f"GvNodeMaster.GetRoot failed: {exc}"
            return graph_info

        if root is None:
            graph_info["reason"] = "GraphView root node is missing"
            return graph_info

        graph_info["root"] = {
            "name": root.GetName(),
            "operator_id": int(root.GetOperatorID()),
        }

        nodes = []
        outgoing_connections = []
        stack = [(root, 0)]
        nodes_truncated = False

        while stack:
            node, depth = stack.pop()
            if node is None:
                continue

            next_node = node.GetNext()
            if next_node is not None:
                stack.append((next_node, depth))

            child = node.GetDown()
            if child is not None:
                stack.append((child, depth + 1))

            if len(nodes) >= max_nodes:
                nodes_truncated = True
                continue

            node_entry = {
                "name": node.GetName(),
                "operator_id": int(node.GetOperatorID()),
                "depth": depth,
            }

            try:
                meta_class = node[c4d.GV_REDSHIFT_SHADER_META_CLASSNAME]
                if meta_class:
                    node_entry["meta_class"] = str(meta_class)
            except Exception:
                pass

            port_entries, node_connections = self._collect_graphview_port_entries(node)
            if port_entries:
                displayed_ports = port_entries
                if len(displayed_ports) > 8:
                    connected_ports = [
                        port
                        for port in displayed_ports
                        if port.get("connection_count", 0) > 0
                    ]
                    if connected_ports:
                        displayed_ports = connected_ports[:8]
                    else:
                        displayed_ports = displayed_ports[:8]

                    hidden_count = len(port_entries) - len(displayed_ports)
                    if hidden_count > 0:
                        node_entry["hidden_port_count"] = hidden_count

                node_entry["ports"] = displayed_ports

            outgoing_connections.extend(node_connections)
            nodes.append(node_entry)

        connections = []
        connections_truncated = False
        for connection in outgoing_connections:
            for destination_port in connection["destination_ports"]:
                if len(connections) >= max_connections:
                    connections_truncated = True
                    break

                record = {
                    "from_node": connection["from_node"],
                    "from_port": connection.get("from_port"),
                }

                if connection.get("from_main_id") is not None:
                    record["from_main_id"] = connection["from_main_id"]
                if connection.get("from_sub_id") is not None:
                    record["from_sub_id"] = connection["from_sub_id"]

                destination_node = None
                try:
                    destination_node = destination_port.GetNode()
                except Exception:
                    destination_node = None

                if destination_node is not None:
                    try:
                        record["to_node"] = destination_node.GetName()
                    except Exception:
                        pass

                    try:
                        record["to_port"] = destination_port.GetName(destination_node)
                    except Exception:
                        pass

                try:
                    record["to_main_id"] = int(destination_port.GetMainID())
                except Exception:
                    pass

                try:
                    record["to_sub_id"] = int(destination_port.GetSubID())
                except Exception:
                    pass

                if "to_node" not in record:
                    record["destination_ref"] = repr(destination_port)

                connections.append(record)

            if connections_truncated:
                break

        graph_info["accessible"] = True
        graph_info["node_count"] = len(nodes)
        graph_info["nodes"] = nodes
        graph_info["connection_count"] = len(connections)
        graph_info["connections"] = connections
        if nodes_truncated:
            graph_info["nodes_truncated"] = True
        if connections_truncated:
            graph_info["connections_truncated"] = True

        return graph_info

    def _inspect_redshift_graph(self, mat):
        """Inspect the Redshift graph through node-space and GraphView backends."""
        nodespace_info = self._inspect_redshift_nodespace_graph(mat)
        graph_info = dict(nodespace_info)
        graph_info["backend_attempts"] = ["nodespace"]

        if nodespace_info.get("accessible"):
            return graph_info

        graph_info["nodespace"] = {
            "accessible": nodespace_info.get("accessible", False),
            "reason": nodespace_info.get("reason"),
            "candidate_spaces": nodespace_info.get("candidate_spaces", []),
        }

        graphview_info = self._inspect_redshift_graphview_graph(mat)
        graph_info["backend_attempts"].append("redshift_graphview")
        graph_info["graphview"] = graphview_info

        if graphview_info.get("accessible"):
            graph_info["accessible"] = True
            graph_info["backend"] = "redshift_graphview"
            graph_info["selected_probe"] = "redshift_graphview"
            graph_info["reason"] = "GraphView fallback succeeded after nodespace probe failed"
            graph_info["node_count"] = graphview_info.get("node_count", 0)
            graph_info["nodes"] = graphview_info.get("nodes", [])
            graph_info["connection_count"] = graphview_info.get("connection_count", 0)
            graph_info["connections"] = graphview_info.get("connections", [])
            graph_info["root"] = graphview_info.get("root")
            graph_info["node_master"] = graphview_info.get("node_master")
            if graphview_info.get("nodes_truncated"):
                graph_info["nodes_truncated"] = True
            if graphview_info.get("connections_truncated"):
                graph_info["connections_truncated"] = True
            return graph_info

        graph_info["backend"] = "nodespace"
        graph_info["reason"] = (
            "No accessible Redshift node graph found via nodespace or GraphView"
        )
        return graph_info

    def handle_inspect_redshift_materials(self, command):
        """Inspect Redshift-like materials with runtime-safe fallbacks."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        material_name = command.get("material_name", "")
        include_preview = bool(command.get("include_preview", True))
        include_assignments = bool(command.get("include_assignments", True))
        include_description = bool(command.get("include_description", True))
        include_container = bool(command.get("include_container", True))
        include_graph = bool(command.get("include_graph", True))

        redshift_module_available = hasattr(c4d, "modules") and hasattr(
            c4d.modules, "redshift"
        )

        materials_to_inspect = []
        if material_name:
            target = self._find_material_by_name(doc, material_name)
            if target is None:
                return {
                    "status": "error",
                    "message": f"Material not found: {material_name}",
                }
            materials_to_inspect = [target]
        else:
            materials_to_inspect = list(doc.GetMaterials())

        inspected_materials = []
        skipped_materials = []

        for index, mat in enumerate(materials_to_inspect):
            if not self._is_redshift_like_material(mat):
                skipped_materials.append(
                    {
                        "name": mat.GetName(),
                        "type_id": mat.GetType(),
                        "reason": "not_redshift_like",
                    }
                )
                continue

            material_info = {
                "index": index,
                "name": mat.GetName(),
                "type_id": mat.GetType(),
                "redshift_like": True,
                "shader_network_type_match": bool(mat.CheckType(1036224)),
            }

            if include_preview:
                material_info["preview"] = self._sample_material_preview(mat)

            if include_assignments:
                material_info["assignments"] = self._collect_material_assignments(
                    doc, mat
                )

            description_info = None
            if include_description:
                description_info = self._collect_material_description(mat)
                material_info["description"] = description_info["entries"]
                if "error" in description_info:
                    material_info["description_error"] = description_info["error"]

            if include_container:
                container_info = self._collect_material_container(mat)
                material_info["container"] = container_info["entries"]
                if "error" in container_info:
                    material_info["container_error"] = container_info["error"]

            if include_graph:
                material_info["graph"] = self._inspect_redshift_graph(mat)

            if description_info is not None:
                for field in description_info["entries"]:
                    if field.get("id") == 21001 and field.get("name"):
                        material_info["output_label"] = field["name"]
                        break

            inspected_materials.append(material_info)

        return {
            "status": "ok",
            "scene": {
                "filename": doc.GetDocumentName(),
                "material_count": len(doc.GetMaterials()),
            },
            "capabilities": {
                "redshift_module_available": redshift_module_available,
                "redshift_material_id": getattr(c4d, "ID_REDSHIFT_MATERIAL", None),
                "preview_sampling": True,
                "graph_inspection_requested": include_graph,
                "renderengine_style_probe": True,
                "redshift_graphview_probe": True,
            },
            "materials": inspected_materials,
            "skipped_materials": skipped_materials,
        }

    def handle_validate_redshift_materials(self, command):
        """Validate Redshift node materials in the scene and fix issues when possible."""
        import maxon

        warnings = []
        fixes = []
        doc = c4d.documents.GetActiveDocument()

        try:
            # Advanced Redshift detection diagnostics
            self.log(f"[C4D] DIAGNOSTIC: Cinema 4D version: {c4d.GetC4DVersion()}")
            self.log(f"[C4D] DIAGNOSTIC: Python version: {sys.version}")

            # Check for Redshift modules more comprehensively
            redshift_module_exists = hasattr(c4d, "modules") and hasattr(
                c4d.modules, "redshift"
            )
            self.log(
                f"[C4D] DIAGNOSTIC: Redshift module exists: {redshift_module_exists}"
            )

            if redshift_module_exists:
                redshift = c4d.modules.redshift
                self.log(
                    f"[C4D] DIAGNOSTIC: Redshift module dir contents: {dir(redshift)}"
                )

                # Check for common Redshift module attributes
                for attr in [
                    "Mmaterial",
                    "MATERIAL_TYPE",
                    "GetRSMaterialNodeSpace",
                ]:
                    has_attr = hasattr(redshift, attr)
                    self.log(
                        f"[C4D] DIAGNOSTIC: Redshift module has '{attr}': {has_attr}"
                    )

            # Check if Redshift ID_REDSHIFT_MATERIAL constant exists
            has_rs_constant = hasattr(c4d, "ID_REDSHIFT_MATERIAL")
            self.log(
                f"[C4D] DIAGNOSTIC: c4d.ID_REDSHIFT_MATERIAL exists: {has_rs_constant}"
            )
            if has_rs_constant:
                self.log(
                    f"[C4D] DIAGNOSTIC: c4d.ID_REDSHIFT_MATERIAL value: {c4d.ID_REDSHIFT_MATERIAL}"
                )

            # Check all installed plugins
            plugins = c4d.plugins.FilterPluginList(c4d.PLUGINTYPE_MATERIAL, True)
            self.log(f"[C4D] DIAGNOSTIC: Found {len(plugins)} material plugins")
            for plugin in plugins:
                plugin_name = plugin.GetName()
                plugin_id = plugin.GetID()
                self.log(
                    f"[C4D] DIAGNOSTIC: Material plugin: {plugin_name} (ID: {plugin_id})"
                )

            # Continue with normal validation
            # Get the Redshift node space ID
            redshift_ns = maxon.Id("com.redshift3d.redshift4c4d.class.nodespace")

            # Log all relevant Redshift material IDs for debugging
            self.log(f"[C4D] Standard material ID: {c4d.Mmaterial}")
            self.log(
                f"[C4D] Redshift material ID (c4d.ID_REDSHIFT_MATERIAL): {c4d.ID_REDSHIFT_MATERIAL}"
            )

            # Check if Redshift module has its own material type constant
            if hasattr(c4d, "modules") and hasattr(c4d.modules, "redshift"):
                redshift = c4d.modules.redshift
                rs_material_id = getattr(redshift, "Mmaterial", None)
                if rs_material_id is not None:
                    self.log(f"[C4D] Redshift module material ID: {rs_material_id}")
                rs_material_type = getattr(redshift, "MATERIAL_TYPE", None)
                if rs_material_type is not None:
                    self.log(f"[C4D] Redshift MATERIAL_TYPE: {rs_material_type}")

            # Count of materials by type
            mat_stats = {
                "total": 0,
                "redshift": 0,
                "standard": 0,
                "fixed": 0,
                "issues": 0,
                "material_types": {},
            }

            # Validate all materials in the document
            for mat in doc.GetMaterials():
                mat_stats["total"] += 1
                name = mat.GetName()

                # Track all material types encountered
                mat_type = mat.GetType()
                if mat_type not in mat_stats["material_types"]:
                    mat_stats["material_types"][mat_type] = 1
                else:
                    mat_stats["material_types"][mat_type] += 1

                # Check if it's a Redshift node material (should be c4d.ID_REDSHIFT_MATERIAL)
                is_rs_material = mat_type == c4d.ID_REDSHIFT_MATERIAL

                # Also check for alternative Redshift material type IDs
                if not is_rs_material and mat_type >= 1000000:
                    # This is likely a Redshift material with a different ID
                    self.log(
                        f"[C4D] Found possible Redshift material with ID {mat_type}: {name}"
                    )
                    is_rs_material = True

                if not is_rs_material:
                    warnings.append(
                        f"ℹ️ '{name}': Not a Redshift node material (type: {mat.GetType()})."
                    )
                    mat_stats["standard"] += 1

                    # Auto-fix option: convert standard materials to Redshift if requested
                    if command.get("auto_convert", False):
                        try:
                            # Create new Redshift material
                            rs_mat = c4d.BaseMaterial(c4d.ID_REDSHIFT_MATERIAL)
                            rs_mat.SetName(f"RS_{name}")

                            # Copy basic properties
                            color = mat[c4d.MATERIAL_COLOR_COLOR]

                            # Set up default graph using CreateDefaultGraph
                            try:
                                rs_mat.CreateDefaultGraph(redshift_ns)
                            except Exception as e:
                                warnings.append(
                                    f"⚠️ Error creating default graph for '{name}': {str(e)}"
                                )
                                # Continue anyway and try to work with what we have

                            # Get the graph and root
                            graph = rs_mat.GetGraph(redshift_ns)
                            root = graph.GetRoot()

                            # Find the Standard Surface output
                            for node in graph.GetNodes():
                                if "StandardMaterial" in node.GetId():
                                    # Set diffuse color
                                    try:
                                        node.SetParameter(
                                            maxon.nodes.ParameterID("base_color"),
                                            maxon.Color(color.x, color.y, color.z),
                                            maxon.PROPERTYFLAGS_NONE,
                                        )
                                    except:
                                        pass
                                    break

                            # Insert the new material
                            doc.InsertMaterial(rs_mat)

                            # Find and update texture tags
                            if command.get("update_references", False):
                                obj = doc.GetFirstObject()
                                while obj:
                                    tag = obj.GetFirstTag()
                                    while tag:
                                        if tag.GetType() == c4d.Ttexture:
                                            if tag[c4d.TEXTURETAG_MATERIAL] == mat:
                                                tag[c4d.TEXTURETAG_MATERIAL] = rs_mat
                                        tag = tag.GetNext()
                                    obj = obj.GetNext()

                            fixes.append(
                                f"✅ Converted '{name}' to Redshift node material."
                            )
                            mat_stats["fixed"] += 1
                        except Exception as e:
                            warnings.append(f"❌ Failed to convert '{name}': {str(e)}")

                    continue

                # For Redshift materials, continue with validation
                if is_rs_material:
                    # It's a confirmed Redshift material
                    mat_stats["redshift"] += 1

                    # Check if it's using the Redshift node space
                    if (
                        hasattr(mat, "GetNodeMaterialSpace")
                        and mat.GetNodeMaterialSpace() != redshift_ns
                    ):
                        warnings.append(
                            f"⚠️ '{name}': Redshift material but not using correct node space."
                        )
                        mat_stats["issues"] += 1
                        continue
                else:
                    # Skip further validation for non-Redshift materials
                    continue

                # Validate the node graph
                graph = mat.GetGraph(redshift_ns)
                if not graph:
                    warnings.append(f"❌ '{name}': No node graph.")
                    mat_stats["issues"] += 1

                    # Try to fix by creating a default graph
                    if command.get("auto_fix", False):
                        try:
                            mat.CreateDefaultGraph(redshift_ns)
                            fixes.append(f"✅ Created default graph for '{name}'.")
                            mat_stats["fixed"] += 1
                        except Exception as e:
                            warnings.append(
                                f"❌ Could not create default graph for '{name}': {str(e)}"
                            )

                    continue

                # Check the root node connections
                root = graph.GetRoot()
                if not root:
                    warnings.append(f"❌ '{name}': No root node in graph.")
                    mat_stats["issues"] += 1
                    continue

                # Check if we have inputs
                inputs = root.GetInputs()
                if not inputs or len(inputs) == 0:
                    warnings.append(f"❌ '{name}': Root has no input ports.")
                    mat_stats["issues"] += 1
                    continue

                # Check the output connection
                output_port = inputs[0]  # First input is typically the main output
                output_node = output_port.GetDestination()

                if not output_node:
                    warnings.append(f"⚠️ '{name}': Output not connected.")
                    mat_stats["issues"] += 1

                    # Try to fix by creating a Standard Surface node
                    if command.get("auto_fix", False):
                        try:
                            # Create Standard Surface node
                            standard_surface = graph.CreateNode(
                                maxon.nodes.IdAndVersion(
                                    "com.redshift3d.redshift4c4d.nodes.core.standardmaterial"
                                )
                            )

                            # Connect to output
                            graph.CreateConnection(
                                standard_surface.GetOutputs()[0],  # Surface output
                                root.GetInputs()[0],  # Surface input on root
                            )

                            fixes.append(f"✅ Added Standard Surface node to '{name}'.")
                            mat_stats["fixed"] += 1
                        except Exception as e:
                            warnings.append(
                                f"❌ Could not add Standard Surface to '{name}': {str(e)}"
                            )

                    continue

                # Check that the output is connected to a Redshift Material node (Standard Surface, etc.)
                if (
                    "StandardMaterial" not in output_node.GetId()
                    and "Material" not in output_node.GetId()
                ):
                    warnings.append(
                        f"❌ '{name}': Output not connected to a Redshift Material node."
                    )
                    mat_stats["issues"] += 1
                    continue

                # Now check specific material inputs
                rs_mat_node = output_node

                # Check diffuse/base color
                base_color = None
                for input_port in rs_mat_node.GetInputs():
                    port_id = input_port.GetId()
                    if "diffuse_color" in port_id or "base_color" in port_id:
                        base_color = input_port
                        break

                if base_color is None:
                    warnings.append(f"⚠️ '{name}': No diffuse/base color input found.")
                    mat_stats["issues"] += 1
                    continue

                if not base_color.GetDestination():
                    warnings.append(
                        f"ℹ️ '{name}': Diffuse/base color input not connected."
                    )
                    # This is not necessarily an issue, just informational
                else:
                    source_node = base_color.GetDestination().GetNode()
                    source_type = "unknown"

                    # Identify the type of source
                    if "ColorTexture" in source_node.GetId():
                        source_type = "texture"
                    elif "Noise" in source_node.GetId():
                        source_type = "noise"
                    elif "Checker" in source_node.GetId():
                        source_type = "checker"
                    elif "Gradient" in source_node.GetId():
                        source_type = "gradient"
                    elif "ColorConstant" in source_node.GetId():
                        source_type = "color"

                    warnings.append(
                        f"✅ '{name}': Diffuse/base color connected to {source_type} node."
                    )

                # Check for common issues in other ports
                # Detect if there's a fresnel node present
                has_fresnel = False
                for node in graph.GetNodes():
                    if "Fresnel" in node.GetId():
                        has_fresnel = True

                        # Verify the Fresnel node has proper connections
                        inputs_valid = True
                        for input_port in node.GetInputs():
                            port_id = input_port.GetId()
                            if "ior" in port_id and not input_port.GetDestination():
                                inputs_valid = False
                                warnings.append(
                                    f"⚠️ '{name}': Fresnel node missing IOR input."
                                )
                                mat_stats["issues"] += 1

                        outputs_valid = False
                        for output_port in node.GetOutputs():
                            if output_port.GetSource():
                                outputs_valid = True
                                break

                        if not outputs_valid:
                            warnings.append(
                                f"⚠️ '{name}': Fresnel node has no output connections."
                            )
                            mat_stats["issues"] += 1

                if has_fresnel:
                    warnings.append(
                        f"ℹ️ '{name}': Contains Fresnel shader (check for potential issues)."
                    )

            # Summary stats
            summary = (
                f"Material validation complete. Found {mat_stats['total']} materials: "
                + f"{mat_stats['redshift']} Redshift, {mat_stats['standard']} Standard, "
                + f"{mat_stats['issues']} with issues, {mat_stats['fixed']} fixed."
            )

            # Update the document to apply any changes
            c4d.EventAdd()

            # Format material_types for better readability
            material_types_formatted = {}
            for type_id, count in mat_stats["material_types"].items():
                if type_id == c4d.Mmaterial:
                    name = "Standard Material"
                elif type_id == c4d.ID_REDSHIFT_MATERIAL:
                    name = "Redshift Material (using c4d.ID_REDSHIFT_MATERIAL)"
                elif type_id == 1036224:
                    name = "Redshift Material (1036224)"
                elif type_id >= 1000000:
                    name = f"Possible Redshift Material ({type_id})"
                else:
                    name = f"Unknown Type ({type_id})"

                material_types_formatted[name] = count

            # Replace the original dictionary with the formatted one
            mat_stats["material_types"] = material_types_formatted

            return {
                "status": "ok",
                "warnings": warnings,
                "fixes": fixes,
                "summary": summary,
                "stats": mat_stats,
                "ids": {
                    "standard_material": c4d.Mmaterial,
                    "redshift_material": c4d.ID_REDSHIFT_MATERIAL,
                },
            }

        except Exception as e:
            return {
                "status": "error",
                "message": f"Error validating materials: {str(e)}",
                "warnings": warnings,
            }

    def handle_create_material(self, command):
        """Handle create_material command with context and proper NodeMaterial support for Redshift."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        requested_name = (
            command.get("name") or command.get("material_name") or "New Material"
        )
        color_list = command.get("color", [1.0, 1.0, 1.0])  # Default to white
        properties = command.get("properties", {})
        material_type = command.get(
            "material_type", "standard"
        ).lower()  # standard, redshift
        procedural = command.get(
            "procedural", False
        )  # Currently only affects Redshift in this example
        shader_type = command.get(
            "shader_type", "noise"
        )  # Used if procedural=True for Redshift

        # Safely parse color
        color = [1.0, 1.0, 1.0]
        if isinstance(color_list, list) and len(color_list) >= 3:
            try:
                color = [
                    max(0.0, min(1.0, float(c))) for c in color_list[:3]
                ]  # Clamp 0-1
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid color data {color_list}")

        self.log(
            f"[C4D] Starting material creation: Name='{requested_name}', Type='{material_type}'"
        )

        mat = None
        has_redshift = False
        redshift_plugin_id = None
        rs_mat_id_used = None  # Store the ID actually used for RS material

        try:
            # Check for Redshift plugin
            plugins = c4d.plugins.FilterPluginList(c4d.PLUGINTYPE_MATERIAL, True)
            for plugin in plugins:
                if "redshift" in plugin.GetName().lower():
                    has_redshift = True
                    redshift_plugin_id = plugin.GetID()
                    self.log(
                        f"[C4D] Found Redshift plugin: {plugin.GetName()} (ID: {plugin_id})"
                    )
                    break  # Found it

            if material_type == "redshift" and not has_redshift:
                self.log(
                    "[C4D] ## Warning ##: Redshift requested but not found. Using standard material."
                )
                material_type = "standard"

            doc.StartUndo()  # Start undo block

            # Create material based on type
            if material_type == "redshift":
                self.log("[C4D] Attempting Redshift material creation...")
                try:
                    # Determine the Redshift material ID to use
                    rs_id = getattr(
                        c4d, "ID_REDSHIFT_MATERIAL", redshift_plugin_id or 1036224
                    )  # Prefer constant, then plugin, then default
                    rs_mat_id_used = rs_id  # Store the ID we are trying
                    self.log(f"[C4D] Using Redshift Material ID: {rs_id}")

                    mat = c4d.BaseMaterial(rs_id)
                    if not mat or mat.GetType() != rs_id:
                        raise RuntimeError(f"Failed to create material with ID {rs_id}")

                    mat.SetName(requested_name)
                    self.log(f"[C4D] Base Redshift material created: '{mat.GetName()}'")

                    # Setup node graph using maxon API (R20+)
                    try:
                        import maxon

                        redshift_ns = maxon.Id(
                            "com.redshift3d.redshift4c4d.class.nodespace"
                        )
                        node_mat = c4d.NodeMaterial(mat)  # Wrap in NodeMaterial
                        if not node_mat:
                            raise RuntimeError("Failed to create NodeMaterial wrapper")

                        # Create default graph if it doesn't exist
                        if not node_mat.HasSpace(redshift_ns):
                            graph = node_mat.CreateDefaultGraph(redshift_ns)
                            self.log("[C4D] Created default Redshift node graph")
                        else:
                            graph = node_mat.GetGraph(redshift_ns)
                            self.log("[C4D] Using existing Redshift node graph")

                        if not graph:
                            raise RuntimeError(
                                "Failed to get or create Redshift node graph"
                            )

                        # Find StandardMaterial node and set base color
                        standard_mat_node = None
                        for node in graph.GetNodes():
                            if "StandardMaterial" in node.GetId():
                                standard_mat_node = node
                                break

                        if standard_mat_node:
                            try:
                                standard_mat_node.SetParameter(
                                    maxon.nodes.ParameterID("base_color"),
                                    maxon.Color(*color),
                                    maxon.PROPERTYFLAGS_NONE,
                                )
                                self.log(f"[C4D] Set Redshift base_color to {color}")
                            except Exception as e_node:
                                self.log(
                                    f"Warning: Failed to set Redshift base_color: {e_node}"
                                )
                        else:
                            self.log(
                                "Warning: Could not find StandardMaterial node in Redshift graph to set color."
                            )

                    except ImportError:
                        self.log(
                            "Warning: 'maxon' module not found, cannot configure Redshift nodes."
                        )
                    except Exception as e_node_setup:
                        self.log(
                            f"Warning: Error setting up Redshift node graph: {e_node_setup}"
                        )

                except Exception as e_rs:
                    self.log(
                        f"[**ERROR**] Redshift material creation failed: {e_rs}\n{traceback.format_exc()}. Falling back to standard."
                    )
                    material_type = "standard"  # Fallback flag
                    mat = None  # Reset mat so standard creation runs

            # Create a standard material if needed (or if RS failed)
            if material_type == "standard":
                self.log("[C4D] Creating standard material")
                mat = c4d.BaseMaterial(c4d.Mmaterial)
                if not mat:
                    raise RuntimeError("Failed to create standard material")
                mat.SetName(requested_name)

                # Set standard material properties
                mat[c4d.MATERIAL_COLOR_COLOR] = c4d.Vector(*color)  # Set color

                # Apply additional standard properties if provided
                if (
                    "specular" in properties
                    and isinstance(properties["specular"], list)
                    and len(properties["specular"]) >= 3
                ):
                    try:
                        mat[c4d.MATERIAL_SPECULAR_COLOR] = c4d.Vector(
                            *[float(s) for s in properties["specular"][:3]]
                        )
                    except (ValueError, TypeError):
                        self.log(
                            f"Warning: Invalid specular color value {properties['specular']}"
                        )
                if "reflection" in properties:
                    try:
                        mat[c4d.MATERIAL_REFLECTION_BRIGHTNESS] = max(
                            0.0, float(properties["reflection"])
                        )  # Clamp >= 0
                    except (ValueError, TypeError):
                        self.log(
                            f"Warning: Invalid reflection value {properties['reflection']}"
                        )

            if not mat:  # Final check if creation failed completely
                raise RuntimeError("Material creation failed for unknown reason.")

            # Insert material into document
            doc.InsertMaterial(mat)
            doc.AddUndo(c4d.UNDOTYPE_NEW, mat)  # Add undo step
            doc.EndUndo()  # End undo block
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            actual_name = mat.GetName()
            mat_type_id = mat.GetType()
            final_material_type = (
                "redshift" if mat_type_id == rs_mat_id_used else "standard"
            )  # Determine final type based on actual ID

            # Get final color (might differ if RS nodes failed)
            final_color = color  # Default to requested
            if final_material_type == "standard":
                try:
                    final_color = [
                        mat[c4d.MATERIAL_COLOR_COLOR].x,
                        mat[c4d.MATERIAL_COLOR_COLOR].y,
                        mat[c4d.MATERIAL_COLOR_COLOR].z,
                    ]
                except:
                    pass  # Keep requested color if read fails

            self.log(
                f"[C4D] Material created successfully: Name='{actual_name}', Type='{final_material_type}', ID={mat_type_id}"
            )

            # Note: Materials don't have GUIDs in the same way as objects, so we don't register them.
            # We return info based on the final state.
            return {
                "material": {
                    "requested_name": requested_name,
                    "actual_name": actual_name,
                    "type": final_material_type,  # Report actual type created
                    "color_set": final_color,  # Report the final color state if possible
                    "type_id": mat_type_id,
                    "redshift_available": has_redshift,
                    # Add any other relevant context about properties set
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo ended
            error_msg = f"Failed to create material '{requested_name}': {str(e)}"
            self.log(f"[**ERROR**] {error_msg}\n{traceback.format_exc()}")
            # Clean up material if created but not inserted
            if mat and not mat.GetDocument():
                try:
                    mat.Remove()
                except:
                    pass
            return {"error": error_msg, "traceback": traceback.format_exc()}

    def handle_render_frame(
        self, command
    ):  # Renamed from handle_render_to_file to match command key
        """Render the current frame to a file, using adapted core logic."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        output_path = command.get("output_path")
        width = int(command.get("width", 640))
        height = int(command.get("height", 360))
        # Frame handling - default to current frame if not specified
        frame = command.get("frame")
        if frame is None:
            frame = doc.GetTime().GetFrame(doc.GetFps())
        else:
            try:
                frame = int(frame)
            except (ValueError, TypeError):
                self.log(f"Warning: Invalid frame value '{frame}', using current.")
                frame = doc.GetTime().GetFrame(doc.GetFps())

        self.log(
            f"[RENDER FRAME] Request: frame={frame}, size={width}x{height}, path={output_path}"
        )

        # Ensure output path is valid and directory exists
        if not output_path:
            doc_name = os.path.splitext(doc.GetDocumentName() or "Untitled")[0]
            fallback_dir = doc.GetDocumentPath() or os.path.join(
                os.path.expanduser("~"), "Desktop"
            )  # Fallback to desktop
            output_path = os.path.join(
                fallback_dir, f"{doc_name}_render_{frame:04d}.png"
            )
            self.log(
                f"[RENDER FRAME] No output path provided, using fallback: {output_path}"
            )
        else:
            output_path = os.path.normpath(os.path.expanduser(output_path))

        output_dir = os.path.dirname(output_path)
        try:
            os.makedirs(output_dir, exist_ok=True)
        except OSError as e:
            return {"error": f"Cannot create output directory '{output_dir}': {e}"}

        # Determine format from extension (Default to PNG)
        ext = os.path.splitext(output_path)[1].lower()
        format_map = {
            ".png": c4d.FILTER_PNG,
            ".jpg": c4d.FILTER_JPG,
            ".jpeg": c4d.FILTER_JPG,
            ".tif": c4d.FILTER_TIF,
            ".tiff": c4d.FILTER_TIF,
        }
        format_id = format_map.get(ext, c4d.FILTER_PNG)
        if format_id == c4d.FILTER_PNG and ext not in format_map:
            output_path = os.path.splitext(output_path)[0] + ".png"
            format_id = c4d.FILTER_PNG
            self.log(
                f"Warning: Unsupported output extension '{ext}', defaulting to PNG: {output_path}"
            )

        # --- Execute render task on main thread ---
        def render_task():
            bmp = None
            render_duration = 0.0
            original_rd = None  # Keep track of original RD
            rd_clone = None  # Keep track of clone RD
            previous_time = doc.GetTime()
            temp_rd_inserted = False
            try:
                # --- Start Core Logic Adaptation ---
                if not doc:
                    return {"error": "No active document (in render_task)"}
                active_draw = doc.GetActiveBaseDraw()
                if not active_draw:
                    return {"error": "No active BaseDraw (in render_task)"}
                active_camera = (
                    active_draw.GetSceneCamera(doc) or active_draw.GetEditorCamera()
                )
                if not active_camera:
                    return {"error": "No active camera (in render_task)"}

                original_rd = doc.GetActiveRenderData()
                if not original_rd:
                    return {"error": "No active RenderData (in render_task)"}
                rd_clone = original_rd.GetClone(c4d.COPYFLAGS_NONE)
                if not rd_clone:
                    return {"error": "RenderData clone failed (in render_task)"}

                settings = rd_clone.GetDataInstance()
                if not settings:
                    raise RuntimeError("Failed to get settings instance")

                settings[c4d.RDATA_XRES] = float(width)
                settings[c4d.RDATA_YRES] = float(height)
                settings[c4d.RDATA_FRAMESEQUENCE] = c4d.RDATA_FRAMESEQUENCE_CURRENTFRAME
                settings[c4d.RDATA_SAVEIMAGE] = False  # Render to bitmap, not auto-save

                doc.InsertRenderData(rd_clone)
                temp_rd_inserted = True
                doc.SetActiveRenderData(rd_clone)

                target_time = c4d.BaseTime(frame, doc.GetFps())
                doc.SetTime(target_time)
                # --- FIXED ExecutePasses Call ---
                doc.ExecutePasses(
                    None, True, True, True, c4d.BUILDFLAGS_NONE
                )  # Use None instead of active_draw
                # --- END FIXED ---

                bmp = c4d.bitmaps.BaseBitmap()  # Use BaseBitmap
                if (
                    bmp is None
                    or bmp.Init(int(width), int(height)) != c4d.IMAGERESULT_OK
                ):  # Use int() for dimensions
                    raise MemoryError(f"Bitmap Init failed ({width}x{height})")

                # Render a document clone so evaluation cannot mutate the active scene.
                settings[c4d.RDATA_FRAMEFROM] = target_time
                settings[c4d.RDATA_FRAMETO] = target_time
                start_time = time.time()
                result_code = c4d.documents.RenderDocument(
                    doc, settings, bmp, c4d.RENDERFLAGS_EXTERNAL
                )
                render_duration = time.time() - start_time

                if result_code != c4d.RENDERRESULT_OK:
                    err_str = self._render_code_to_str(result_code)
                    last_c4d_err = c4d.GetLastError()
                    if last_c4d_err:
                        err_str += f" (GetLastError: {last_c4d_err})"
                    raise RuntimeError(f"RenderDocument failed: {err_str}")
                # --- End Core Logic Adaptation ---

                # Save the resulting bitmap to file
                self.log(
                    f"[RENDER FRAME] Saving bitmap to: {output_path} (Format ID: {format_id})"
                )
                save_result = bmp.Save(output_path, format_id)
                if save_result == c4d.IMAGERESULT_OK:
                    self.log(f"[RENDER FRAME] Bitmap saved successfully.")
                    return {
                        "success": True,
                        "output_path": output_path,
                        "width": width,
                        "height": height,
                        "frame": frame,
                        "render_time": render_duration,
                        "file_exists": os.path.exists(output_path),
                    }
                else:
                    return {
                        "error": f"Failed to save bitmap (Error code: {save_result})"
                    }

            except Exception as e_render:
                tb = traceback.format_exc()
                self.log(
                    f"[**ERROR**][RENDER FRAME] Error during render task: {e_render}\n{tb}"
                )
                return {
                    "error": f"Exception during render/save: {str(e_render)}",
                    "traceback": tb,
                }
            finally:
                doc.SetTime(previous_time)
                # Cleanup render data clone
                if temp_rd_inserted and original_rd:
                    try:
                        doc.SetActiveRenderData(original_rd)
                        if rd_clone:
                            rd_clone.Remove()
                    except Exception as e_cleanup:
                        self.log(f"Warning: Error during RD cleanup: {e_cleanup}")
                # Cleanup bitmap
                if bmp:
                    try:
                        bmp.FlushAll()
                    except:
                        pass
                c4d.EventAdd()

        # Execute the task on the main thread
        response = self.execute_on_main_thread(render_task, _timeout=180)

        # Structure the final response for the tool
        if response and response.get("success"):
            return {
                "render_info": response
            }  # Return nested structure expected by server tool
        else:
            # Ensure error structure is consistent if render_task itself returns an error dict
            if isinstance(response, dict) and "error" in response:
                return response
            # Handle cases where execute_on_main_thread returned an error (like timeout)
            elif isinstance(response, dict) and "error" in response:
                return response
            else:  # Fallback for unexpected scenarios
                return {"error": "Unknown error during render frame execution."}

    def handle_apply_shader(self, command):
        """Handle apply_shader command with improved Redshift/Fresnel support and context."""
        doc = c4d.documents.GetActiveDocument()
        if not doc:
            return {"error": "No active document"}

        material_name = command.get("material_name", "")
        # --- MODIFIED: Identify target object ---
        identifier = None
        use_guid = False
        object_specified = False
        if command.get("guid"):  # Check for GUID first
            identifier = command.get("guid")
            use_guid = True
            object_specified = True
            self.log(f"[APPLY SHADER] Using GUID identifier for object: '{identifier}'")
        elif command.get("object_name"):
            identifier = command.get("object_name")
            use_guid = False
            object_specified = True
            self.log(f"[APPLY SHADER] Using Name identifier for object: '{identifier}'")
        # --- END MODIFIED ---

        shader_type = command.get("shader_type", "noise").lower()
        channel = command.get("channel", "color").lower()
        parameters = command.get("parameters", {})

        self.log(
            f"[APPLY SHADER] Request: Shader='{shader_type}', Channel='{channel}', Material='{material_name}', Object='{identifier}'"
        )

        mat = None
        created_new_material = False
        obj_to_apply = None

        try:
            doc.StartUndo()  # Start undo block

            # Find or create material
            if material_name:
                mat = self._find_material_by_name(doc, material_name)
            if mat is None:
                default_mat_name = (
                    material_name
                    if material_name
                    else f"{shader_type.capitalize()} Material"
                )
                mat = c4d.BaseMaterial(c4d.Mmaterial)  # Create standard by default
                if not mat:
                    raise RuntimeError("Failed to create new material")
                mat.SetName(default_mat_name)
                doc.InsertMaterial(mat)
                doc.AddUndo(c4d.UNDOTYPE_NEW, mat)
                created_new_material = True
                material_name = mat.GetName()  # Use actual name
                self.log(f"[APPLY SHADER] Created new material: '{material_name}'")

            # Find object if specified
            if object_specified:
                obj_to_apply = self.find_object_by_name(
                    doc, identifier, use_guid=use_guid
                )
                if obj_to_apply is None:
                    search_type = "GUID" if use_guid else "Name"
                    self.log(
                        f"Warning: Object '{identifier}' (searched by {search_type}) not found for shader application."
                    )
                    # Don't error out, just won't apply tag later

            # Determine if material is Redshift
            is_redshift_material = False
            rs_mat_id = getattr(
                c4d, "ID_REDSHIFT_MATERIAL", 1036224
            )  # Get RS ID safely
            if mat.GetType() == rs_mat_id:
                is_redshift_material = True
            elif mat.GetType() >= 1000000:  # General check for other RS types
                is_redshift_material = True
                self.log(
                    f"Info: Material '{material_name}' has high ID ({mat.GetType()}), treating as Redshift."
                )

            if is_redshift_material:
                self.log(
                    f"[APPLY SHADER] Applying shader to Redshift material '{material_name}'..."
                )
                # --- Redshift Node Graph Logic ---
                try:
                    import maxon

                    redshift_ns = maxon.Id(
                        "com.redshift3d.redshift4c4d.class.nodespace"
                    )
                    node_mat = c4d.NodeMaterial(mat)
                    if node_mat and node_mat.HasSpace(redshift_ns):
                        graph = node_mat.GetGraph(redshift_ns)
                        if graph:
                            with graph.BeginTransaction() as transaction:
                                # Find output node... (Simplified for brevity - assumes StandardMaterial exists)
                                material_output = None
                                for node in graph.GetNodes():
                                    if "StandardMaterial" in node.GetId():
                                        material_output = node
                                        break

                                if material_output:
                                    # Create shader node...
                                    shader_node = None
                                    shader_node_id_str = ""
                                    if shader_type == "noise":
                                        shader_node_id_str = "com.redshift3d.redshift4c4d.nodes.core.texturesampler"
                                    elif shader_type == "fresnel":
                                        shader_node_id_str = "com.redshift3d.redshift4c4d.nodes.core.fresnel"
                                    # Add more shader types here...

                                    if shader_node_id_str:
                                        shader_node = graph.AddChild(
                                            maxon.Id(), maxon.Id(shader_node_id_str)
                                        )
                                        if (
                                            shader_node and shader_type == "noise"
                                        ):  # Configure noise specific
                                            shader_node.SetParameter(
                                                maxon.nodes.ParameterID("tex0_tex"),
                                                4,
                                                maxon.PROPERTYFLAGS_NONE,
                                            )  # 4=Noise
                                            if "scale" in parameters:
                                                shader_node.SetParameter(
                                                    maxon.nodes.ParameterID(
                                                        "noise_scale"
                                                    ),
                                                    float(parameters["scale"]),
                                                    maxon.PROPERTYFLAGS_NONE,
                                                )

                                    # Connect shader node...
                                    if shader_node:
                                        # Find target port... (Simplified)
                                        target_port_id_str = (
                                            "base_color"
                                            if channel == "color"
                                            else "refl_color"
                                        )  # Example mapping
                                        target_port = material_output.GetInputs().Find(
                                            maxon.Id(target_port_id_str)
                                        )

                                        # Find source port... (Simplified)
                                        source_port_id_str = (
                                            "outcolor"
                                            if shader_type != "fresnel"
                                            else "out"
                                        )
                                        source_port = shader_node.GetOutputs().Find(
                                            maxon.Id(source_port_id_str)
                                        )

                                        if target_port and source_port:
                                            graph.CreateConnection(
                                                source_port, target_port
                                            )
                                            self.log(
                                                f"Connected RS {shader_type} node to {channel}"
                                            )
                                        else:
                                            self.log(
                                                "Warning: Could not find source/target ports for RS shader connection."
                                            )
                                    else:
                                        self.log(
                                            f"Warning: Failed to create RS {shader_type} node."
                                        )
                                else:
                                    self.log(
                                        "Warning: Could not find RS StandardMaterial output node."
                                    )
                                transaction.Commit()
                        else:
                            self.log("Warning: Could not get RS node graph.")
                    else:
                        self.log(
                            "Warning: Material is not a Redshift Node Material or lacks RS space."
                        )
                except ImportError:
                    self.log("Warning: 'maxon' module not found, cannot edit RS nodes.")
                except Exception as e_rs:
                    self.log(f"Error applying shader to RS material: {e_rs}")
                # Fallthrough to standard shader application is NOT intended here. If it's RS, we try nodes.

            else:
                # --- Standard Shader Logic (from original) ---
                self.log(
                    f"[APPLY SHADER] Applying shader to Standard material '{material_name}'..."
                )
                shader_types = {
                    "noise": 5832,
                    "gradient": 5825,
                    "fresnel": 5837,
                    "layer": 5685,
                    "checkerboard": 5831,
                }
                channel_map = {
                    "color": c4d.MATERIAL_COLOR_SHADER,
                    "luminance": c4d.MATERIAL_LUMINANCE_SHADER,
                    "transparency": c4d.MATERIAL_TRANSPARENCY_SHADER,
                    "reflection": c4d.MATERIAL_REFLECTION_SHADER,
                    "bump": c4d.MATERIAL_BUMP_SHADER,
                }  # Added bump
                shader_type_id = shader_types.get(shader_type, 5832)
                channel_id = channel_map.get(channel)

                if channel_id is None:
                    raise ValueError(f"Unsupported standard channel: {channel}")

                shader = c4d.BaseShader(shader_type_id)
                if shader is None:
                    raise RuntimeError(
                        f"Failed to create standard {shader_type} shader"
                    )

                # Apply parameters (example for noise)
                if shader_type == "noise" and hasattr(c4d, "SLA_NOISE_SCALE"):
                    if "scale" in parameters:
                        shader[c4d.SLA_NOISE_SCALE] = float(
                            parameters.get("scale", 1.0)
                        )
                    if "octaves" in parameters:
                        shader[c4d.SLA_NOISE_OCTAVES] = int(
                            parameters.get("octaves", 3)
                        )
                # Add more parameter settings for other standard shader types here...

                mat[channel_id] = shader

                # Enable the channel
                enable_map = {
                    "color": c4d.MATERIAL_USE_COLOR,
                    "luminance": c4d.MATERIAL_USE_LUMINANCE,
                    "transparency": c4d.MATERIAL_USE_TRANSPARENCY,
                    "reflection": c4d.MATERIAL_USE_REFLECTION,
                    "bump": c4d.MATERIAL_USE_BUMP,
                }
                if channel in enable_map:
                    try:
                        mat[enable_map[channel]] = True
                    except AttributeError:
                        self.log(
                            f"Warning: Could not find enable parameter for channel '{channel}'"
                        )

            mat.Update(True, True)
            doc.AddUndo(c4d.UNDOTYPE_CHANGE, mat)  # Add undo for material change

            # Apply material to object if found
            applied_to_name = "None"
            applied_to_guid = None
            if obj_to_apply:
                try:
                    # Check if object already has a texture tag for this material
                    existing_tag = None
                    for tag in obj_to_apply.GetTags():
                        if tag.GetType() == c4d.Ttexture and tag.GetMaterial() == mat:
                            existing_tag = tag
                            self.log(
                                f"Found existing texture tag for material '{material_name}' on '{obj_to_apply.GetName()}'"
                            )
                            break

                    if not existing_tag:
                        tag = obj_to_apply.MakeTag(
                            c4d.Ttexture
                        )  # Use MakeTag for safer insertion
                        if tag:
                            tag.SetMaterial(mat)
                            doc.AddUndo(c4d.UNDOTYPE_NEW, tag)
                            applied_to_name = obj_to_apply.GetName()
                            applied_to_guid = str(obj_to_apply.GetGUID())
                            self.log(
                                f"[APPLY SHADER] Applied material '{material_name}' to object '{applied_to_name}'"
                            )
                        else:
                            self.log(
                                f"Warning: Failed to create texture tag on '{obj_to_apply.GetName()}'"
                            )
                    else:
                        # Material already applied via existing tag
                        applied_to_name = obj_to_apply.GetName()
                        applied_to_guid = str(obj_to_apply.GetGUID())
                        self.log(
                            f"Material '{material_name}' was already applied to object '{applied_to_name}'"
                        )

                except Exception as e_tag:
                    self.log(
                        f"[**ERROR**] Error applying material tag to '{obj_to_apply.GetName()}': {str(e_tag)}"
                    )

            doc.EndUndo()  # End undo block
            c4d.EventAdd()

            # --- MODIFIED: Contextual Return ---
            return {
                "shader_application": {  # Changed key for clarity
                    "material_name": material_name,
                    "material_type_id": mat.GetType(),
                    "shader_type": shader_type,
                    "channel": channel,
                    "applied_to_object_name": applied_to_name,  # Name or "None"
                    "applied_to_object_guid": applied_to_guid,  # GUID or None
                    "created_new_material": created_new_material,
                    "is_redshift_material": is_redshift_material,
                }
            }
            # --- END MODIFIED ---

        except Exception as e:
            doc.EndUndo()  # Ensure undo ended
            self.log(
                f"[**ERROR**] Error applying shader: {str(e)}\n{traceback.format_exc()}"
            )
            return {
                "error": f"Failed to apply shader: {str(e)}",
                "traceback": traceback.format_exc(),
            }


# Additional IDs are local to this installation. Reserve Maxon IDs before distribution.
PULSE_ID = 1069871
FOLLOW_ID = 1069872
studio = None
panel = None
mounted = False
exiting = False
root = Path.home() / "Library/Application Support/Cinema4D-Agent-Studio"


def record_error():
    try:
        with (root / "plugin-errors.log").open("a",encoding="utf8") as f:
            traceback.print_exc(file=f)
    except Exception:
        traceback.print_exc()


def boot():
    global studio
    if studio is None:
        import importlib.util
        spec = importlib.util.spec_from_file_location("agent_studio", Path(__file__).with_name("agent_studio.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        server = C4DSocketServer(queue.Queue())
        studio = module.Studio(c4d, server)
        server.start()
    return studio


def pulse():
    global mounted
    if exiting or not mounted:return
    try:
        st=boot()
        if st.server.busy:return
        st.server.pump()
        try:st.tick()
        except Exception:
            if st.dirty:st.dirty=False
            raise
        if panel and panel.IsOpen():panel.refresh()
    except Exception:
        record_error()
        if studio is None:mounted=False
        else:studio.notice="Studio error · see plugin-errors.log"


class Pulse(c4d.plugins.MessageData):
    def GetTimer(self):
        return 40 if mounted and studio and studio.follow else 150

    def CoreMessage(self, event, data):
        if event in (PLUGIN_ID,c4d.MSG_TIMER):pulse()
        return True


# The HUD and the dock share the same commands, imagery and toggle state.
VIEWS = (
    (FOLLOW_ID, "follow", "Follow Agent", "Follow edits or release the view"),
    (1069873, "next", "Next Agent", "Cycle agents in this document"),
    (1069874, "camera", "Agent Camera", "Toggle camera pose and object tracking"),
    (1069875, "restore", "Restore Agent View", "Return to the original view"),
)
ART = {
    "follow": [
        "8 3 3 3 3 8",
        "16 3 21 3 21 8",
        "3 16 3 21 8 21",
        "16 21 21 21 21 16",
        "12 8 16 12 12 16 8 12 12 8",
    ],
    "next": ["4 6 10 12 4 18", "13 6 19 12 13 18"],
    "camera": ["3 6 15 6 15 18 3 18 3 6", "15 10 21 6 21 18 15 14"],
    "restore": ["3 5 3 12 10 12", "3 12 6 6 12 4 18 6 21 12 18 18 12 20 7 18"],
    "pause": ["8 5 8 19", "16 5 16 19"],
    "resume": ["6 4 19 12 6 20 6 4"],
    "cancel": ["5 5 19 19", "19 5 5 19"],
    "options": [
        "3 7 8 7",
        "12 7 21 7",
        "8 4 8 10 12 10 12 4 8 4",
        "3 17 13 17",
        "17 17 21 17",
        "13 14 13 20 17 20 17 14 13 14",
    ],
    "reply": ["10 4 3 11 10 18", "3 11 15 11 19 13 21 18"],
    "studio": [
        "3 4 21 4 21 17 12 17 6 21 6 17 3 17 3 4",
        "7 9 10 11 7 13",
        "13 13 17 13",
    ],
}
BITMAPS = {}


def icon(name, active=False):
    try:
        return draw_icon(name, active)
    except Exception:
        record_error()
        return None


def draw_icon(name, active=False):
    key = (name, active)
    if key not in BITMAPS:
        bmp = c4d.bitmaps.BaseBitmap()
        bmp.Init(48, 48, 24)
        alpha = bmp.AddChannel(True, True)
        if alpha is None:
            raise RuntimeError("Missing alpha channel")
        rgb = (72, 191, 255) if active else (199, 204, 213)
        pixels = {}
        for path in ART[name]:
            coords = list(map(int, path.split()))
            for i in range(0, len(coords) - 2, 2):
                a, b, c, d = coords[i : i + 4]
                dx, dy = c - a, d - b
                for x in range(max(0, 2 * min(a, c) - 3), min(48, 2 * max(a, c) + 3)):
                    for y in range(
                        max(0, 2 * min(b, d) - 3), min(48, 2 * max(b, d) + 3)
                    ):
                        u, v = (x + 0.5) / 2 - a, (y + 0.5) / 2 - b
                        t = max(0, min(1, (u * dx + v * dy) / (dx * dx + dy * dy)))
                        opacity = max(
                            0, min(1, 2.4 - 2 * math.hypot(u - t * dx, v - t * dy))
                        )
                        pixels[x, y] = max(pixels.get((x, y), 0), int(255 * opacity))
        for x in range(48):
            for y in range(48):
                bmp.SetPixel(x, y, *rgb)
                bmp.SetAlphaPixel(alpha, x, y, pixels.get((x, y), 0))
        BITMAPS[key] = bmp
    return BITMAPS[key]


def badge(jobs):
    live = sum(j["state"] == "Running" for j in jobs)
    waiting = sum(j["state"] == "Queued" for j in jobs)
    review = sum(j["state"] in ("Blocked", "Review", "Failed") for j in jobs)
    title = "Agent Studio"
    if live:
        title += f"  ● {live}"
    if waiting:
        title += f"  +{waiting}"
    if review:
        title += f"  !{review}"
    return title


def checked(st, action):
    return bool(
        st
        and st.follow
        and action == ("camera" if st.camera_target is not None else "follow")
    )


class AgentPanel(gui.GeDialog):
    def CreateLayout(self):
        try:
            return self.layout()
        except Exception:
            record_error()
            return False

    def tool(self, uid, name, tip):
        config = c4d.BaseContainer()
        config[c4d.BITMAPBUTTON_BUTTON] = True
        config[c4d.BITMAPBUTTON_TOOLTIP] = tip
        config[c4d.BITMAPBUTTON_FORCE_SIZE] = 20
        item = self.AddCustomGui(
            uid,
            c4d.CUSTOMGUI_BITMAPBUTTON,
            "",
            c4d.BFH_CENTER | c4d.BFV_CENTER,
            24,
            24,
            config,
        )
        if item is not None:
            bitmap = icon(name)
            if bitmap is not None:
                item.SetImage(bitmap)
            self.icons[uid] = item

    def layout(self):
        self.SetTitle("Agent Studio")
        self.cache = self.detail = self.title = self.status = None
        self.lookup = {}
        self.icons = {}
        fill = c4d.BFH_SCALEFIT
        self.GroupBegin(290, fill | c4d.BFV_SCALEFIT, 1, 0)
        self.GroupBorderSpace(8, 6, 8, 6)
        self.GroupSpace(4, 3)
        self.history = False
        self.live_key = self.scene_key = self.header_key = None
        self.search = ""
        self.next_scan = 0
        self.redraw_controls = True
        self.GroupBegin(0, fill, 2, 1)
        self.AddStaticText(260, c4d.BFH_LEFT, name="●  Online")
        self.AddStaticText(261, fill, name="Current scene")
        self.GroupEnd()
        self.GroupBegin(0, fill, 6, 1)
        self.AddComboBox(209, fill, initw=92)
        for i, (_, name, _, tip) in enumerate(VIEWS):
            self.tool(250 + i, name, tip)
        self.tool(254, "options", "Queue, scene and connection settings")
        self.GroupEnd()
        self.AddStaticText(202, fill, name="Ready")
        self.work_key = None
        stretch = fill | c4d.BFV_SCALEFIT
        self.TabGroupBegin(270, stretch, c4d.TAB_TABS)
        self.GroupBegin(271, stretch, 1, 0, title="Tasks")
        self.GroupBorderSpace(4, 4, 4, 4)
        self.GroupSpace(4, 4)
        self.GroupBegin(0, fill, 2, 1)
        self.AddStaticText(262, fill, name="Current queue")
        self.AddCheckbox(263, c4d.BFH_LEFT, 0, 0, name="All scenes")
        self.GroupEnd()
        self.GroupBegin(0, fill, 4, 1)
        self.AddComboBox(204, fill, initw=120)
        self.tool(221, "pause", "Pause task")
        self.tool(222, "resume", "Resume or retry task")
        self.tool(223, "cancel", "Cancel task and keep applied edits")
        self.GroupEnd()
        self.AddMultiLineEditText(
            205,
            fill | c4d.BFV_SCALEFIT,
            initw=200,
            inith=45,
            style=c4d.DR_MULTILINE_READONLY | c4d.DR_MULTILINE_WORDWRAP,
        )
        self.GroupBegin(256, fill, 2, 1)
        self.AddButton(257, fill, name="Allow once")
        self.AddButton(258, fill, name="Decline")
        self.GroupEnd()
        self.approval = None
        self.HideElement(256, True)
        self.AddSeparatorH(0)
        self.AddStaticText(264, fill, name="One new task per line")
        self.AddMultiLineEditText(
            231, fill, initw=200, inith=44, style=c4d.DR_MULTILINE_WORDWRAP
        )
        self.GroupBegin(0, fill, 2, 1)
        self.AddCheckbox(265, fill, 0, 0, name="Reserve selection")
        self.AddCheckbox(266, fill, 0, 0, name="Wait for previous")
        self.GroupEnd()
        self.AddComboBox(255, fill)
        for i, label in enumerate(boot().access_levels.values(), 1):
            self.AddChild(255, i, "New chat · " + label)
        self.GroupBegin(0, fill, 4, 1)
        for uid, labels in [
            (232, ("Auto", "Geometry", "Materials", "Lighting", "Animation")),
            (233, ("Parallel", "Serial")),
        ]:
            self.AddComboBox(uid, fill)
            for i, label in enumerate(labels):
                self.AddChild(uid, i + 1, label)
        self.tool(237, "reply", "Send input to the selected task")
        self.AddButton(236, fill, name="New chat")
        self.GroupEnd()
        self.GroupEnd()
        self.GroupBegin(272, stretch, 1, 0, title="Live")
        self.GroupBorderSpace(4, 4, 4, 4)
        self.GroupSpace(4, 4)
        self.AddStaticText(
            280, fill, name="Recent calls   ·   Cinema 4D processing time"
        )
        self.AddMultiLineEditText(
            281,
            stretch,
            initw=200,
            inith=80,
            style=c4d.DR_MULTILINE_READONLY | c4d.DR_MULTILINE_WORDWRAP,
        )
        self.AddStaticText(282, fill, name="Repeated calls show total time.")
        self.GroupEnd()
        self.GroupBegin(273, stretch, 1, 0, title="Inspect")
        self.GroupBorderSpace(4, 4, 4, 4)
        self.GroupSpace(4, 4)
        self.GroupBegin(0, fill, 3, 1)
        self.AddComboBox(287, c4d.BFH_LEFT, initw=82)
        self.AddChild(287, 1, "Objects")
        self.AddChild(287, 2, "Materials")
        self.AddEditText(283, fill, initw=105)
        self.AddButton(284, c4d.BFH_LEFT, name="Find")
        self.GroupEnd()
        self.AddCheckbox(285, fill, 0, 0, name="Selection only")
        self.AddMultiLineEditText(
            286,
            stretch,
            initw=200,
            inith=90,
            style=c4d.DR_MULTILINE_READONLY | c4d.DR_MULTILINE_WORDWRAP,
        )
        self.GroupBegin(0, fill, 2, 1)
        self.AddButton(242, fill, name="Protect selection")
        self.AddButton(240, fill, name="Save checkpoint")
        self.GroupEnd()
        self.GroupEnd()
        self.GroupEnd()
        self.GroupEnd()
        return True

    def InitValues(self):
        try:
            st = boot()
            self.reserve = True
            self.chain = False
            self.SetBool(265, True)
            self.SetBool(266, False)
            self.SetInt32(270, 271)
            self.SetInt32(287, 1)
            self.SetInt32(255, 1)
            self.SetInt32(232, 1)
            self.SetInt32(233, 1 if st.limit == 3 else 2)
            self.refresh()
            self.redraw_controls = True
            return True
        except Exception:
            record_error()
            return False

    def options(self, st):
        menu = c4d.BaseContainer()
        for uid, label in [
            (234, "Reserve selection" + ("&c&" if self.reserve else "")),
            (235, "Wait for previous" + ("&c&" if self.chain else "")),
            (0, ""),
            (246, "Inspect edits"),
            (259, "Apply new chat permissions to selected queued or paused task"),
            (224, "Pause all"),
            (225, "Resume all"),
            (226, "Stop all"),
            (248, "Clear finished"),
            (0, ""),
            (247, "Preview copy"),
            (240, "Checkpoint"),
            (241, "Open latest copy"),
            (242, "Protect selection"),
            (244, "Release protection"),
            (243, "Scene health"),
            (0, ""),
            (245, "Stop MCP" if st.server.running else "Start MCP"),
        ]:
            menu.InsData(1000000 + uid if uid else 0, label)
        return (
            gui.ShowPopupDialog(cd=self, bc=menu, x=c4d.MOUSEPOS, y=c4d.MOUSEPOS)
            - 1000000
        )

    def update_pages(self, st, doc, jobs):
        running = st.server.running
        heading = (
            running,
            doc.GetDocumentName(),
            len(jobs),
            self.history,
            self.chain,
            st.limit,
        )
        if self.header_key != heading:
            self.header_key = heading
            self.SetString(260, "●  Online" if running else "○  Offline")
            self.SetDefaultColor(
                260,
                c4d.COLOR_TEXT,
                c4d.Vector(0.33, 0.84, 0.67) if running else c4d.Vector(1, 0.65, 0.32),
            )
            self.SetString(261, heading[1][:36])
            self.SetString(262, f"{len(jobs)} tasks" if len(jobs) != 1 else "1 task")
            self.SetString(
                264,
                "Run in order · one task per line"
                if self.chain
                else "New chat starts one worker per line",
            )
        if not st.server.same_doc(getattr(self, "page_doc", None), doc):
            self.page_doc = doc
            self.live_key = self.scene_key = None
        if self.GetInt32(270) == 272:
            work = st.working(doc)
            key = (doc.GetDocumentName(), getattr(st, "call_seq", 0), tuple(work))
            if self.live_key != key:
                lines = [f"{name}   ·   {task}" for name, task in work]
                current = (
                    ("WORKING ON\n" + "\n".join(lines) + "\n\n")
                    if work
                    else "No active tasks\n\n"
                )
                self.SetString(281, current + "RECENT CALLS\n" + st.live_report(doc))
                self.live_key = key
        if self.GetInt32(270) == 273:
            if self.scene_key and time.monotonic() < self.next_scan:
                return
            mode = self.GetInt32(287)
            only = self.GetBool(285)
            key = (
                mode,
                doc.GetDocumentName(),
                st.server.scene_stamp(doc),
                doc.GetDirty(c4d.DIRTYFLAGS_SELECTION_OBJECTS),
                self.search,
                only,
                len(st.protection(doc)),
            )
            if key == self.scene_key:
                return
            self.next_scan = time.monotonic() + 0.5
            self.Enable(285, mode != 2)
            if mode == 2:
                info = st.server.dispatch(
                    {"command": "material_audit", "query": self.search, "limit": 24}
                )
                rows = [
                    f"{len(info['materials'])} of {info['matches']} materials    ·    {info['missing_links']} missing links",
                    "Direct texture tags only",
                    "",
                ]
                for mat in info["materials"]:
                    rows.append(f"{mat['name']}    ·    {mat['objects']} objects")
                    if mat.get("channels"):
                        rows.append("    " + "  ·  ".join(mat["channels"]))
                    if mat["examples"]:
                        rows.append("    " + ", ".join(mat["examples"]))
                    rows.append("")
                if not info["matches"]:
                    rows.append("No materials matched this name.")
                self.SetString(286, "\n".join(rows))
                self.Enable(242, bool(doc.GetActiveObjects(0)))
                self.scene_key = key
                return
            info = st.server.dispatch(
                {
                    "command": "scene_brief",
                    "query": self.search,
                    "selected_only": only,
                    "limit": 16,
                }
            )
            rows = [
                f"{info['object_count']:,} objects    ·    {info['editable_faces']:,} editable faces",
                f"{info['material_count']} materials    ·    Frame {info['frame']}",
                f"{info['selected_count']} selected    ·    {key[-1]} protected",
                "",
            ]
            if not (self.search or only) and info["cameras"]:
                rows += ["CAMERAS", "  ·  ".join(info["cameras"]), ""]
            rows.append(f"OBJECTS    {len(info['objects'])} of {info['matches']}")
            for obj in info["objects"]:
                rows.append(obj["name"])
                detail = f"{obj['faces']:,} faces" if "faces" in obj else obj["type"]
                rows.append(
                    "    "
                    + "  ·  ".join(
                        [detail]
                        + [m or "Missing material" for m in obj.get("materials", [])]
                    )
                )
            if not info["matches"]:
                rows.append("No matches. Clear the search or change selection.")
            self.SetString(286, "\n".join(rows))
            self.Enable(242, bool(info["selected_count"]))
            self.scene_key = key

    def refresh(self):
        st = studio
        doc = c4d.documents.GetActiveDocument()
        jobs = st.visible_jobs(doc, self.history is True)
        if st.selected not in jobs:
            st.selected = jobs[-1] if jobs else None
        j = st.selected
        # Custom controls can be recreated by Maxon when a dock is restored.
        if self.redraw_controls is True:
            self.redraw_controls = False
            self.cache = self.detail = None
            for uid, name in [(250 + i, v[1]) for i, v in enumerate(VIEWS)] + [
                (254, "options"),
                (221, "pause"),
                (222, "resume"),
                (223, "cancel"),
                (237, "reply"),
            ]:
                button = self.FindCustomGui(uid, c4d.CUSTOMGUI_BITMAPBUTTON)
                bitmap = icon(name)
                if button is not None and bitmap is not None:
                    button.SetImage(bitmap, True)
                    self.icons[uid] = button
        self.update_pages(st, doc, jobs)
        pending = st.pending(j)
        approval = (j["run"], st.approvals[j["run"]][0][0]) if pending else None
        if approval != self.approval:
            if pending:
                self.SetInt32(270, 271)
            self.approval = approval
            self.HideElement(256, not pending)
            self.LayoutChanged(256)
        work = st.working(doc)
        title = badge(jobs)
        external = len(work) - sum(j["state"] == "Running" for j in jobs)
        if external > 0:
            title += f"  · {external} external"
        waiting = sum(bool(st.pending(k)) for k in jobs)
        if waiting:
            title += f"  ?{waiting}"
        if title != self.title:
            self.SetTitle(title)
            self.title = title
        active = st.active_roles(doc)
        role = st.view_role(doc)
        status = (
            "Start MCP in settings"
            if not st.server.running
            else st.notice.replace("\n", " ")[:44]
        )
        # Some saved layouts keep the command name as their tab caption.
        counts = title.removeprefix("Agent Studio").strip()
        if counts:
            status = counts + "    " + status
        if work and st.server.running:
            owner, action = work[0]
            extra = f"   +{len(work) - 1} in Live" if len(work) > 1 else ""
            status = f"●  {owner}  ·  {action[:36] + '…' if len(action) > 36 else action}{extra}"
        if waiting:
            status = f"Approval needed  ·  {waiting} in Tasks"
        if status != self.status:
            self.SetDefaultColor(
                202,
                c4d.COLOR_TEXT,
                c4d.Vector(1, 0.73, 0.34)
                if waiting
                else c4d.Vector(0.42, 0.78, 1)
                if work
                else c4d.Vector(0.7),
            )
            self.SetString(202, status)
            self.status = status
        key = (
            role,
            tuple(active),
            tuple(name for name, _ in work),
            st.follow,
            st.camera_target is not None,
            tuple((k["id"], k["state"], bool(st.pending(k))) for k in jobs),
            j["id"] if j else None,
        )
        if key != self.cache:
            self.cache = key
            self.FreeChildren(209)
            for i, name in enumerate(
                (
                    "Geometry",
                    "Materials",
                    "Lighting",
                    "Animation",
                    "Codex",
                    "Claude",
                    "MCP",
                ),
                1,
            ):
                self.AddChild(
                    209,
                    i,
                    ("● " if name in active or any(name == n for n, _ in work) else "")
                    + name,
                )
                if role == name:
                    self.SetInt32(209, i)
            for i, (_, name, _, _) in enumerate(VIEWS):
                if 250 + i in self.icons:
                    bitmap = icon(name, checked(st, name))
                    if bitmap is not None:
                        self.icons[250 + i].SetImage(bitmap)
            self.FreeChildren(204)
            self.lookup = {i: k for i, k in enumerate(reversed(jobs), 1)}
            if not self.lookup:
                self.AddChild(204, 1, "No tasks in this scene")
                self.SetInt32(204, 1)
            for i, k in self.lookup.items():
                self.AddChild(
                    204,
                    i,
                    f"{'Approval' if st.pending(k) else k['state']} · {k['role']} · {k['prompt'][:26]}",
                )
                if k is j:
                    self.SetInt32(204, i)
            self.Enable(204, bool(self.lookup))
            for i in [221, 222, 223, 237]:
                self.Enable(
                    i,
                    bool(
                        j
                        and (
                            st.server.same_doc(st.docs.get(j["id"]), doc)
                            and (
                                i == 237
                                or (i == 221 and j["state"] in ("Running", "Queued"))
                                or (
                                    i == 222 and j["state"] not in ("Running", "Queued")
                                )
                                or (
                                    i == 223
                                    and j["state"] in ("Running", "Paused", "Queued")
                                )
                            )
                        )
                    ),
                )
        body = (
            "Describe a change below. Select objects first to reserve them.\nUse Reply to continue an existing task."
            if not j
            else (
                f"{j['role']}  ·  {j['state']}  ·  {st.access_levels[j.get('access', 'ask')]}  ·  {j.get('edits', 0)} edits\n{j['prompt']}\n\n"
                + "\n\n".join(reversed(j["log"][-8:]))
            )
        )
        if work and not j:
            body = "\n\n".join(f"{owner}  ·  {task}" for owner, task in work)
        if pending:
            body = f"{j['role']} requests permission\n{pending}\n\n" + body
        if self.detail != body:
            self.SetString(205, body)
            self.detail = body

    def Command(self, uid, msg):
        try:
            st = boot()
            doc = c4d.documents.GetActiveDocument()
            roles = (
                "Geometry",
                "Materials",
                "Lighting",
                "Animation",
                "Codex",
                "Claude",
                "MCP",
            )
            text = self.GetString(231).strip()
            if uid == 254:
                uid = self.options(st)
                if uid <= 0:
                    return True
            if uid == 263:
                self.history = self.GetBool(263)
            elif uid in (265, 266):
                self.reserve = self.GetBool(265)
                self.chain = self.GetBool(266)
            elif uid in (284, 285, 287):
                self.search = self.GetString(283).strip()[:160]
                self.scene_key = None
            elif uid == 270:
                self.scene_key = None
            elif uid in (257, 258):
                j = st.selected
                if st.pending(j) and self.approval == (
                    j["run"],
                    st.approvals[j["run"]][0][0],
                ):
                    st.answer(j, uid == 257)
            elif uid == 234:
                self.reserve = not self.reserve
                self.SetBool(265, self.reserve)
            elif uid == 235:
                self.chain = not self.chain
                self.SetBool(266, self.chain)
            elif uid == 204:
                st.selected = self.lookup.get(self.GetInt32(204))
                st.last_role = None
                if st.selected and st.server.same_doc(
                    st.docs.get(st.selected["id"]), doc
                ):
                    st.track_task(st.selected)
            elif uid == 209:
                index = self.GetInt32(209)
                if 1 <= index <= len(roles):
                    st.choose_role(doc, roles[index - 1])
            elif 250 <= uid <= 253:
                st.viewport(VIEWS[uid - 250][1])
            elif 210 <= uid <= 214:
                st.choose_role(doc, roles[uid - 210])
            elif uid == 215:
                st.track(None)
            elif uid == 216:
                st.follow = None
                st.notice = "Free view"
            elif uid in (221, 222, 223):
                st.action({221: "pause", 222: "resume", 223: "cancel"}[uid])
            elif uid in (224, 225, 226):
                previous = st.selected
                for j in st.jobs:
                    if (uid == 224 and j["state"] in ("Running", "Queued")) or (
                        uid == 226 and j["state"] in ("Running", "Queued", "Paused")
                    ):
                        st.finish(
                            j,
                            "Paused" if uid == 224 else "Cancelled",
                            "Stopped by user",
                        )
                    if (
                        uid == 225
                        and j["state"] == "Paused"
                        and st.server.same_doc(st.docs.get(j["id"]), doc)
                    ):
                        st.selected = j
                        st.action("resume")
                st.selected = previous
            elif uid == 233:
                st.limit = 1 if self.GetInt32(233) == 2 else 3
            elif uid == 255:
                level = self.GetInt32(255)
                if level in (2, 3):
                    warning = (
                        "Full access enables shell, network and unrestricted file access without approval."
                        if level == 3
                        else "C4D tools including Python and rendering can run without approval. Python runs inside Cinema 4D with its file access."
                    )
                    if not gui.QuestionDialog(
                        warning
                        + "\nApplies to new chats until changed, including their replies and retries. Continue?"
                    ):
                        self.SetInt32(255, 1)
            elif uid == 259:
                access = {2: "scene", 3: "full"}.get(self.GetInt32(255), "ask")
                target = st.selected
                if target and gui.QuestionDialog(
                    f"Set {target['role']} to {st.access_levels[access]} on its next run?"
                ):
                    if target is st.selected:
                        st.action("access", access)
            elif uid == 236:
                access = {2: "scene", 3: "full"}.get(self.GetInt32(255), "ask")
                st.submit(
                    text,
                    ("Auto", *roles)[self.GetInt32(232) - 1],
                    self.chain,
                    self.reserve,
                    access=access,
                )
                self.SetString(231, "")
            elif uid == 237:
                st.action("steer", text)
                self.SetString(231, "")
            elif uid == 246:
                st.inspect(st.selected)
            elif uid == 247:
                st.preview()
            elif uid == 248:
                if gui.QuestionDialog(
                    "Clear finished task history from this panel? Scene objects are kept."
                ):
                    keep = {
                        j["after"]
                        for j in st.jobs
                        if j["state"] in ("Running", "Paused", "Queued")
                    }
                    st.jobs = [
                        j
                        for j in st.jobs
                        if j["state"] in ("Running", "Paused", "Queued")
                        or j["id"] in keep
                    ]
                    st.docs = {j["id"]: st.docs.get(j["id"]) for j in st.jobs}
                    st.selected = st.jobs[-1] if st.jobs else None
                    st.dirty = True
            elif uid in (240, 241):
                st.checkpoint(uid == 241)
            elif uid == 242:
                st.protection(doc).update(
                    str(o.GetGUID()) for o in doc.GetActiveObjects(0)
                )
                st.notice = f"Protected {len(st.protection(doc))} objects"
            elif uid == 244:
                st.protection(doc).clear()
                st.notice = "Protection released"
            elif uid == 243:
                gui.MessageDialog(
                    json.dumps(
                        st.read({"command": "scene_health"}, doc, None), indent=2
                    )[:1200]
                )
            elif uid == 245:
                if st.server.running:
                    st.stop()
                    st.server.stop()
                elif not st.server.is_alive():
                    st.server = C4DSocketServer(queue.Queue())
                    st.server.studio = st
                    st.server.start()
            self.refresh()
        except Exception as exc:
            if not isinstance(exc, ValueError):
                record_error()
            gui.MessageDialog(str(exc))
        return True


class StudioCommand(c4d.plugins.CommandData):
    def Execute(self, doc):
        global panel
        if panel is None:
            panel = AgentPanel()
        return panel.Open(
            dlgtype=c4d.DLG_TYPE_ASYNC, pluginid=PLUGIN_ID, defaultw=370, defaulth=530
        )

    def RestoreLayout(self, secret):
        global panel
        if panel is None:
            panel = AgentPanel()
        return panel.Restore(pluginid=PLUGIN_ID, secret=secret)


class ViewCommand(c4d.plugins.CommandData):
    def __init__(self, action):
        super().__init__()
        self.action = action

    def Execute(self, doc):
        st = boot()
        st.viewport(self.action)
        if panel and panel.IsOpen():
            panel.refresh()
        if (
            self.action == "camera" and not st.camera_target and not st.follow
        ) or st.notice.startswith(
            ("Select a camera", "Use a Perspective", "No agent edits")
        ):
            c4d.StatusSetText(st.notice)
        c4d.EventAdd()
        return True

    def GetState(self, doc):
        return c4d.CMD_ENABLED | (c4d.CMD_VALUE if checked(studio, self.action) else 0)


def PluginMessage(event, data):
    global exiting
    if event == c4d.C4DPL_ENDACTIVITY:
        exiting = True
        if studio:
            studio.stop()
            studio.server.stop()
    return True


if __name__ == "__main__":
    try:
        root.mkdir(parents=True, exist_ok=True)
        mounted = True
        c4d.plugins.RegisterCommandPlugin(
            PLUGIN_ID,
            "Agent Studio",
            0,
            icon("studio"),
            "Queue Codex tasks and follow edits",
            StudioCommand(),
        )
        for number, action, label, tip in VIEWS:
            c4d.plugins.RegisterCommandPlugin(
                number, label, 0, icon(action), tip, ViewCommand(action)
            )
        c4d.plugins.RegisterMessagePlugin(
            PULSE_ID, "Agent Studio Dispatcher", 0, Pulse()
        )
    except Exception:
        record_error()
