"""Two bounded, opt-in in-memory recovery copies owned by this plugin process."""

import hashlib
import struct
import time
import uuid


def _snapshot(c4d, server, doc):
    objects = {}
    elements = 0
    for o in server._iter_scene_objects(doc.GetFirstObject()):
        key = str(o.GetGUID())
        if key in objects:
            raise ValueError("Duplicate object ID. Cannot match checkpoint objects")
        m = o.GetMg()
        item = {
            "name": o.GetName(),
            "type": o.GetType(),
            "parent": str(o.GetUp().GetGUID()) if o.GetUp() else None,
            "matrix": tuple(
                round(v, 7)
                for axis in (m.off, m.v1, m.v2, m.v3)
                for v in (axis.x, axis.y, axis.z)
            ),
        }
        if o.GetType() == c4d.Opolygon:
            elements += o.GetPointCount() + o.GetPolygonCount()
            if elements > 2500000:
                raise ValueError(
                    "Scene exceeds checkpoint comparison budget of 2.5M points and faces"
                )
            h = hashlib.blake2b(digest_size=16)
            for point in o.GetAllPoints():
                h.update(struct.pack("ddd", point.x, point.y, point.z))
            item["points"] = h.digest()
            h = hashlib.blake2b(digest_size=16)
            for f in o.GetAllPolygons():
                h.update(struct.pack("IIII", f.a, f.b, f.c, f.d))
            item["faces"] = h.digest()
        objects[key] = item
    return objects


def handle(c4d, server, doc, command):
    cache = server.__dict__.setdefault("_scene_steps", {})
    now = time.monotonic()
    for key, entry in list(cache.items()):
        if now - entry[0] > 1800:
            del cache[key]
    if command["command"] == "scene_checkpoint":
        if len(cache) >= 2:
            raise ValueError(
                "Two checkpoints in use. Use scene_compare with release=true before creating another"
            )
        before = _snapshot(c4d, server, doc)
        clone = doc.GetClone()
        if not clone or clone is doc:
            raise RuntimeError("Could not clone scene")
        key = uuid.uuid4().hex
        cache[key] = (now, doc, clone, before)
        return {
            "checkpoint_id": key,
            "objects": len(before),
            "expires_in_seconds": 1800,
        }
    key = command["checkpoint_id"]
    if key not in cache or not server.same_doc(cache[key][1], doc):
        raise ValueError(
            "Checkpoint missing, expired or belongs to a different document"
        )
    _, _, clone, before = cache[key]
    if command["command"] == "recover_step":
        # Never overwrite a user's scene or its save path.
        recovered = clone.GetClone()
        if not recovered or recovered is clone:
            raise RuntimeError("Recovery clone failed")
        recovered.SetDocumentPath("")
        recovered.SetDocumentName("Recovered-" + key[:8] + ".c4d")
        c4d.documents.InsertBaseDocument(recovered)
        c4d.documents.SetActiveDocument(recovered)
        c4d.EventAdd()
        return {"opened": recovered.GetDocumentName(), "original_kept": True}
    if command.get("release"):
        del cache[key]
        return {"released": True}
    after = _snapshot(c4d, server, doc)
    counts = {"added": 0, "removed": 0, "changed": 0}
    changes = []
    for ident in sorted(before.keys() | after.keys()):
        old, new = before.get(ident), after.get(ident)
        kind = "removed" if not new else "added" if not old else "changed"
        fields = []
        if kind == "changed":
            fields = [
                k for k in sorted(old.keys() | new.keys()) if old.get(k) != new.get(k)
            ]
            if not fields:
                continue
        counts[kind] += 1
        if len(changes) < command.get("limit", 25):
            changes.append(
                {
                    "id": ident,
                    "name": (new or old)["name"],
                    "kind": kind,
                    "fields": fields,
                }
            )
    return {
        "counts": counts,
        "changes": changes,
        "truncated": sum(counts.values()) > len(changes),
    }
