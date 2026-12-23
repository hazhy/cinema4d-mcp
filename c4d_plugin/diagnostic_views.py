"""Cinema 4D side of isolated, one-frame modeling previews."""

import base64
from itertools import zip_longest


def _material(c4d, stripes):
    mat = c4d.BaseMaterial(c4d.Mmaterial)
    mat[c4d.MATERIAL_USE_REFLECTION] = False
    mat[c4d.MATERIAL_USE_COLOR] = not stripes
    mat[c4d.MATERIAL_COLOR_COLOR] = c4d.Vector(0.65)
    if stripes:
        # Environment mapping follows the reflected viewing ray. No sky,
        # geometry, files or live lighting setup is needed.
        shader = c4d.BaseShader(c4d.Xgradient)
        ramp = c4d.Gradient()
        for i in range(24):
            color = c4d.Vector(1.0 if i % 2 else 0.01)
            ramp.InsertKnot(color, 1.0, (i + 0.03) / 24)
            ramp.InsertKnot(color, 1.0, (i + 0.97) / 24)
        shader[c4d.SLA_GRADIENT_TYPE] = c4d.SLA_GRADIENT_TYPE_2D_V
        shader[c4d.SLA_GRADIENT_GRADIENT] = ramp
        mat.InsertShader(shader)
        mat[c4d.MATERIAL_USE_ENVIRONMENT] = True
        mat[c4d.MATERIAL_ENVIRONMENT_BRIGHTNESS] = 1.0
        mat[c4d.MATERIAL_ENVIRONMENT_SHADER] = shader
    mat.Message(c4d.MSG_UPDATE)
    return mat


def _diagnostics(c4d, server, clone, mode):
    # Discard scene effects by using fresh settings on the detached clone.
    rd = c4d.documents.RenderData()
    clone.InsertRenderData(rd)
    clone.SetActiveRenderData(rd)
    rd[c4d.RDATA_RENDERENGINE] = c4d.RDATA_RENDERENGINE_STANDARD
    rd[c4d.RDATA_AUTOLIGHT] = True
    rd[c4d.RDATA_ANTIALIASING] = c4d.RDATA_ANTIALIASING_GEOMETRY
    for obj in server._iter_scene_objects(clone.GetFirstObject()):
        # Analytic sphere rendering bypasses the edges consumed by Cel Renderer.
        if mode == "wire" and obj.GetType() == c4d.Osphere:
            obj[c4d.PRIM_SPHERE_PERFECT] = False
        if obj.GetType() in (
            c4d.Olight,
            c4d.Osky,
            c4d.Oforeground,
            c4d.Obackground,
            c4d.Oenvironment,
        ):
            obj.SetRenderMode(c4d.MODE_OFF)
    mat = _material(c4d, mode == "stripes")
    clone.InsertMaterial(mat)
    rd[c4d.RDATA_MATERIAL_OVERRIDE] = True
    rd[c4d.RDATA_MATERIAL_OVERRIDE_LINK] = mat
    rd[c4d.RDATA_MATERIAL_OVERRIDE_EXCLUSION_MODE] = (
        c4d.RDATA_MATERIAL_OVERRIDE_EXCLUSION_MODE_EXCLUDE
    )
    if mode == "wire":
        effect = c4d.documents.BaseVideoPost(c4d.VPcomic)
        effect[c4d.VP_COMICCOLOR] = False
        effect[c4d.VP_COMICILLUMINATION] = False
        effect[c4d.VP_COMICEDGES] = True
        effect[c4d.VP_COMICOUTLINE] = True
        effect[c4d.VP_COMICEDGECOLOR] = c4d.Vector(0.02)
        effect[c4d.VP_COMICBACKCOLOR] = c4d.Vector(0.9)
        rd.InsertVideoPost(effect)
    return rd


def _camera(server, doc, clone, key):
    if not key.startswith("id:"):
        return server.find_object_by_name(clone, key)
    # GetClone regenerates GUIDs. Match by scene traversal only while the two
    # object trees are intact, before animation or diagnostic overrides.
    original = server.find_object_by_name(doc, key[3:].strip(), use_guid=True)
    if original is None:
        return None
    target = None
    sources = server._iter_scene_objects(doc.GetFirstObject())
    copies = server._iter_scene_objects(clone.GetFirstObject())
    for source, duplicate in zip_longest(sources, copies):
        if (
            source is None
            or duplicate is None
            or source.GetType() != duplicate.GetType()
            or source.GetName() != duplicate.GetName()
        ):
            raise ValueError(
                "Scene clone differs from source. Cannot map camera safely."
            )
        if source == original:
            target = duplicate
    return target


def handle(c4d, server, doc, command):
    """Run on the C4D main thread. Never insert or activate the temporary document."""
    width, height = command.get("width", 640), command.get("height", 360)
    if any(type(x) is not int or not 64 <= x <= 1536 for x in (width, height)):
        raise ValueError("Dimensions must be integers between 64 and 1536")
    mode = command.get("mode", "clay")
    if mode not in ("beauty", "clay", "wire", "stripes"):
        raise ValueError("Unknown diagnostic mode")
    clone = doc.GetClone()
    if not clone or clone is doc:
        raise RuntimeError("Could not clone the scene")
    camera = command.get("camera", "")
    if camera:
        target = _camera(server, doc, clone, camera.strip())
        if not target or not target.CheckType(c4d.Ocamera):
            raise ValueError("Pass a unique camera name or id:<scene object ID>")
    frame = command.get("frame")
    if frame is not None:
        clone.SetTime(c4d.BaseTime(frame, clone.GetFps()))
        clone.ExecutePasses(None, True, True, True, c4d.BUILDFLAGS_NONE)
    if camera:
        clone.GetRenderBaseDraw().SetSceneCamera(target)
    rd = (
        clone.GetActiveRenderData()
        if mode == "beauty"
        else _diagnostics(c4d, server, clone, mode)
    )
    settings = rd.GetData()
    settings[c4d.RDATA_XRES] = width
    settings[c4d.RDATA_YRES] = height
    settings[c4d.RDATA_PIXELASPECT] = 1.0
    settings[c4d.RDATA_FILMASPECT] = width / height
    settings[c4d.RDATA_FRAMESEQUENCE] = c4d.RDATA_FRAMESEQUENCE_CURRENTFRAME
    settings[c4d.RDATA_SAVEIMAGE] = False
    settings[c4d.RDATA_GLOBALSAVE] = False
    settings[c4d.RDATA_MULTIPASS_ENABLE] = False
    settings[c4d.RDATA_MULTIPASS_SAVEIMAGE] = False
    bmp = c4d.bitmaps.BaseBitmap()
    bmp.Init(width, height, 24)
    flags = c4d.RENDERFLAGS_EXTERNAL | c4d.RENDERFLAGS_NODOCUMENTCLONE
    result = c4d.documents.RenderDocument(clone, settings, bmp, flags)
    if result != c4d.RENDERRESULT_OK:
        raise RuntimeError(f"Render failed (Cinema 4D code {result})")
    output = c4d.storage.MemoryFileStruct()
    output.SetMemoryWriteMode()
    if bmp.Save(output, c4d.FILTER_PNG) != c4d.IMAGERESULT_OK:
        raise RuntimeError("Preview PNG encoding failed")
    data, _ = output.GetData()
    return {"image_base64": base64.b64encode(data).decode("ascii")}
