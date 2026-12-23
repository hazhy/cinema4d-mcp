"""Geometry-only OBJ exchange. Keep filesystem access and analysis outside Cinema 4D."""

import asyncio
import io
import math
import os
from bisect import bisect_left, bisect_right
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, Any, Literal

from mcp import types
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field, FiniteFloat

LIMIT = 150_000
MAX_BYTES = 16 << 20


def _path(value):
    path = Path(value)
    if not path.is_absolute() or path.suffix.lower() != ".obj":
        raise ValueError("Use an absolute local .obj path")
    return path


def _load(value):
    path = _path(value)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError("Expected a regular OBJ file up to 16 MiB")
    points, faces = [], []
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("OBJ exceeds 16 MiB")
    for n, line in enumerate(
        io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8-sig"), 1
    ):
        if len(line) > 4096:
            raise ValueError(f"OBJ line {n} exceeds 4096 characters")
        parts = line.partition("#")[0].split()
        if not parts:
            continue
        kind, *fields = parts
        try:
            if kind == "v":
                point = tuple(map(float, fields))
                if len(point) != 3 or not all(abs(x) <= 1e12 for x in point):
                    raise ValueError("Expected 3 finite XYZ values within ±1e12")
                points.append(point)
            elif kind == "f":
                if len(fields) not in (3, 4):
                    raise ValueError("Only triangle and quad faces are supported")
                indices = [int(v.split("/", 1)[0]) for v in fields]
                face = tuple(i - 1 if i >= 0 else len(points) + i for i in indices)
                if min(face) < 0 or max(face) >= len(points):
                    raise ValueError("Face refers to a missing vertex")
                faces.append(face)
            elif kind not in ("vt", "vn", "s", "o", "g", "mtllib", "usemtl"):
                raise ValueError("Unsupported OBJ record")
        except ValueError as exc:
            raise ValueError(f"OBJ line {n}: {str(exc)[:120]}") from exc
        if len(points) > LIMIT or len(faces) > LIMIT:
            raise ValueError(f"Limit is {LIMIT} vertices and {LIMIT} faces per mesh")
    if not points or not faces:
        raise ValueError("Expected nonempty OBJ geometry")
    return points, faces


def _normal(a, b, c):
    x, y, z = b[0] - a[0], b[1] - a[1], b[2] - a[2]
    u, v, w = c[0] - a[0], c[1] - a[1], c[2] - a[2]
    return y * w - z * v, z * u - x * w, x * v - y * u


def _opposed(a, b):
    return a[0] * b[0] + a[1] * b[1] + a[2] * b[2] < 0


def _measure(points, faces):
    if not points or not faces:
        raise ValueError("Empty mesh")
    low = [min(p[i] for p in points) for i in range(3)]
    high = [max(p[i] for p in points) for i in range(3)]
    edges = {}
    area = 0.0
    triangles = 0
    seen = set()
    used = set()
    bad = 0
    examples = []
    crossed = 0
    crossed_examples = []
    for idx, face in enumerate(faces, 1):
        seen.add(tuple(sorted(face)))
        used.update(face)
        a, b, c, *d = (points[i] for i in face)
        first = _normal(a, b, c)
        second = None
        if d:
            second = _normal(a, c, d[0])
            if _opposed(first, second):
                # A concave panel can still have a valid split on the other diagonal.
                first, second = _normal(b, c, d[0]), _normal(b, d[0], a)
                if _opposed(first, second):
                    crossed += 1
                    if len(crossed_examples) < 5:
                        crossed_examples.append(idx)
                    continue
        else:
            triangles += 1
        if (
            len(set(face)) != len(face)
            or not any(first)
            or (second and not any(second))
        ):
            bad += 1
            if len(examples) < 5:
                examples.append(idx)
            continue
        area += 0.5 * (math.hypot(*first) + (math.hypot(*second) if second else 0))
        for i, end in enumerate(face):
            start = face[i - 1]
            key = (min(start, end), max(start, end))
            count, orientation = edges.get(key, (0, 0))
            edges[key] = (count + 1, orientation + (1 if start < end else -1))
    return {
        "vertices": len(points),
        "faces": len(faces),
        "triangles": triangles,
        "quads": len(faces) - triangles,
        "min": low,
        "max": high,
        "size": [b - a for a, b in zip(low, high, strict=True)],
        "surface_area": area,
        "crossed_or_folded_quads": crossed,
        "crossed_face_examples": crossed_examples,
        "boundary_edges": sum(k == 1 for k, _ in edges.values()),
        "nonmanifold_edges": sum(k > 2 for k, _ in edges.values()),
        "winding_conflicts": sum(k == 2 and o != 0 for k, o in edges.values()),
        "degenerate_faces": bad,
        "degenerate_face_examples": examples,
        "duplicate_faces": len(faces) - len(seen),
        "unused_vertices": len(points) - len(used),
    }


def _report(points, faces, reference_path):
    report = _measure(points, faces)
    if reference_path:
        other, polygons = _load(reference_path)
        ref = _measure(other, polygons)
        same = len(points) == len(other) and faces == polygons
        comparison = {
            "same_indexed_faces": same,
            "size_delta": [
                a - b for a, b in zip(report["size"], ref["size"], strict=True)
            ],
            "area_delta": report["surface_area"] - ref["surface_area"],
            "vertex_delta": len(points) - len(other),
            "face_delta": len(faces) - len(polygons),
        }
        if same:
            distances = [math.dist(x, y) for x, y in zip(points, other, strict=True)]
            peak = max(distances)
            comparison.update(
                max_distance=peak,
                worst_vertex=distances.index(peak) + 1 if peak else None,
                rms_distance=math.sqrt(
                    math.fsum(x * x for x in distances) / len(points)
                ),
            )
        report["comparison"] = comparison
    return report


def _write(path, points, faces):
    # Publish only a complete file, with no window in which a previous file can be replaced.
    with NamedTemporaryFile("w", encoding="ascii", dir=path.parent) as output:
        for x, y, z in points:
            output.write(f"v {x} {y} {z}\n")
        for face in faces:
            output.write("f " + " ".join(str(i + 1) for i in face) + "\n")
        output.flush()
        if output.tell() > MAX_BYTES:
            raise ValueError("Export exceeds 16 MiB. Split this mesh first.")
        os.link(output.name, path)


def _prepare_import(file_path, name):
    points, faces = _load(file_path)
    report = _measure(points, faces)
    if (
        report["degenerate_faces"]
        or report["duplicate_faces"]
        or report["crossed_or_folded_quads"]
    ):
        raise ValueError(
            "Repair crossed, folded, degenerate or duplicate faces first. Use mesh_check to inspect."
        )
    return report, {
        "command": "mesh_import",
        "mesh_name": name or Path(file_path).stem,
        "points": points,
        "faces": faces,
    }


async def _work(fn, *args):
    try:
        return await asyncio.to_thread(fn, *args)
    except (ValueError, OSError) as exc:
        raise ToolError(str(exc)) from exc


def _sections(points, faces, axis, stations):
    # Only intersect edges spanning each station. Coplanar edges contribute both endpoints.
    axis_index = "xyz".index(axis)
    u, v = [i for i in range(3) if i != axis_index]
    slices = sorted(set(stations))
    bounds = {s: [math.inf, -math.inf, math.inf, -math.inf] for s in slices}
    for face in faces:
        for i, end in enumerate(face):
            a, b = points[face[i - 1]], points[end]
            if a[axis_index] > b[axis_index]:
                a, b = b, a
            low, high = a[axis_index], b[axis_index]
            for j in range(bisect_left(slices, low), bisect_right(slices, high)):
                s = slices[j]
                row = bounds[s]
                for t in (0, 1) if high == low else ((s - low) / (high - low),):
                    x = a[u] + (b[u] - a[u]) * t
                    y = a[v] + (b[v] - a[v]) * t
                    row[0], row[1] = min(row[0], x), max(row[1], x)
                    row[2], row[3] = min(row[2], y), max(row[3], y)
    return {
        "columns": [axis]
        + ["xyz"[i] + "_" + suffix for i in (u, v) for suffix in ("min", "max")],
        "sections": [
            [s]
            + [round(value, 5) if math.isfinite(value) else None for value in bounds[s]]
            for s in stations
        ],
    }


def register(mcp, request):
    cached = None

    async def read(object_id):
        nonlocal cached
        previous = cached
        cmd = {"command": "mesh_read", "object_id": object_id}
        if previous and previous[0] == object_id:
            cmd["if_unchanged"] = previous[1]["mesh_key"]
        data = await request(cmd)
        if data.get("unchanged") and previous and previous[0] == object_id:
            data = previous[1]
        elif (
            data.get("mesh_key") and len(data["points"]) + len(data["faces"]) <= 100000
        ):
            cached = (object_id, data)
        else:
            cached = None
        return data["points"], data["faces"], data["revision"]

    @mcp.tool(
        annotations=types.ToolAnnotations(read_only_hint=True, open_world_hint=False)
    )
    async def mesh_sections(
        object_id: str,
        axis: Literal["x", "y", "z"],
        stations: Annotated[list[FiniteFloat], Field(min_length=1, max_length=64)],
    ) -> dict[str, Any]:
        """Sample an editable mesh at world coordinates along one axis. Returns outer limits on the other axes from polygon edges, null on a miss. Use for numeric width/height profiles."""
        points, faces, rev = await read(object_id)
        return dict(await _work(_sections, points, faces, axis, stations), revision=rev)

    @mcp.tool(
        annotations=types.ToolAnnotations(read_only_hint=True, open_world_hint=False)
    )
    async def mesh_check(
        file_path: str = "", object_id: str = "", reference_path: str = ""
    ) -> dict[str, Any]:
        """Measure topology, bounds and area of an absolute OBJ file OR one editable C4D polygon ID in world space. Optional reference OBJ enables vertex RMS and peak errors for identical indexed faces. Indices start at 1. Area and edge counts exclude degenerate and crossed/folded faces."""
        if bool(object_id) == bool(file_path):
            raise ToolError("Provide either object_id or file_path")
        if file_path:
            return await _work(lambda: _report(*_load(file_path), reference_path))
        points, faces, revision = await read(object_id)
        report = await _work(_report, points, list(map(tuple, faces)), reference_path)
        report["revision"] = revision
        return report

    @mcp.tool()
    async def mesh_export(object_id: str, file_path: str) -> dict[str, Any]:
        """Export a single editable polygon ID to a new absolute OBJ path. World XYZ, native numeric units, geometry only. Never overwrites."""
        path = await _work(_path, file_path)
        if path.exists():
            raise ToolError("Choose a new OBJ filename")
        points, faces, revision = await read(object_id)
        await _work(_write, path, points, faces)
        return {
            "path": str(path),
            "vertices": len(points),
            "faces": len(faces),
            "revision": revision,
        }

    @mcp.tool()
    async def mesh_import(file_path: str, name: str = "") -> dict[str, Any]:
        """Insert a geometry-only OBJ as one new editable mesh in one undo step. Absolute local path, XYZ unchanged, triangle/quad faces only. Read scene first. Split large meshes to fit the 4 MiB bridge request."""
        report, command = await _work(_prepare_import, file_path, name)
        result = await request(command)
        return {**report, **result}
