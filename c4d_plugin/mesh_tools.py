"""Native main-thread mesh access. No filesystem access or script execution."""

LIMIT = 150_000


def _read(c4d, server, doc, object_id, known=None):
    mesh = server.find_object_by_name(doc, object_id, use_guid=True)
    if mesh is None or not mesh.CheckType(c4d.Opolygon):
        raise ValueError("Choose the ID of an editable polygon object")
    if not (0 < mesh.GetPointCount() <= LIMIT and 0 < mesh.GetPolygonCount() <= LIMIT):
        raise ValueError(
            f"Expected a nonempty mesh with at most {LIMIT} vertices and faces"
        )
    # The server revision covers ancestor changes. Also compare local point/data state and world transform.
    matrix = mesh.GetMg()
    key = None
    if hasattr(mesh, "GetDirty") and hasattr(matrix, "off"):
        matrix_key = tuple(
            (v.x, v.y, v.z) for v in (matrix.off, matrix.v1, matrix.v2, matrix.v3)
        )
        key = f"{server.revision}:{object_id}:{mesh.GetDirty(c4d.DIRTYFLAGS_ALL)}:{matrix_key}"
        if key == known:
            return {"unchanged": True}
    points = []
    for point in mesh.GetAllPoints():
        world = matrix.Mul(point)
        points.append((world.x, world.y, world.z))
    faces = [
        (p.a, p.b, p.c) if p.c == p.d else (p.a, p.b, p.c, p.d)
        for p in mesh.GetAllPolygons()
    ]
    return {"points": points, "faces": faces, "mesh_key": key}


def _insert(c4d, doc, points, faces, name):
    if not (0 < len(points) <= LIMIT and 0 < len(faces) <= LIMIT):
        raise ValueError("Invalid mesh size")
    if not isinstance(name, str) or not name.strip() or len(name) > 255:
        raise ValueError("Choose a mesh name of 1 to 255 characters")
    # Keep malformed socket data away from native geometry setters.
    vectors = []
    for point in points:
        if len(point) != 3 or not all(
            type(n) in (int, float) and abs(n) <= 1e12 for n in point
        ):
            raise ValueError("Invalid mesh coordinates")
        vectors.append(c4d.Vector(*point))
    mesh = c4d.PolygonObject(len(points), len(faces))
    mesh.SetName(name.strip())
    mesh.SetAllPoints(vectors)
    for idx, face in enumerate(faces):
        if (
            len(face) not in (3, 4)
            or not all(type(i) is int and 0 <= i < len(points) for i in face)
            or len(set(face)) != len(face)
        ):
            raise ValueError("Invalid triangle or quad indices")
        mesh.SetPolygon(idx, c4d.CPolygon(face[0], face[1], face[2], face[-1]))
    mesh.Message(c4d.MSG_UPDATE)
    if doc.StartUndo() is False:
        raise RuntimeError("Could not start mesh undo")
    try:
        doc.InsertObject(mesh)
        try:
            if doc.AddUndo(c4d.UNDOTYPE_NEWOBJ, mesh) is False:
                raise RuntimeError("Could not register mesh undo")
        except Exception:
            mesh.Remove()
            raise
    finally:
        doc.EndUndo()
        c4d.EventAdd()
    return {"object": {"guid": str(mesh.GetGUID()), "name": mesh.GetName()}}


def handle(c4d, server, doc, command):
    if command["command"] == "mesh_read":
        return _read(
            c4d, server, doc, command["object_id"], command.get("if_unchanged")
        )
    if command["command"] == "mesh_import":
        return _insert(
            c4d, doc, command["points"], command["faces"], command["mesh_name"]
        )
    raise ValueError("Unknown mesh operation")
