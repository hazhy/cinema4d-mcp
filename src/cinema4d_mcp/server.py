"""Cinema 4D tools for MCP over stdio."""

import math
from typing import Annotated, Any, Dict, List, Literal, Optional

from mcp import types
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field

from . import diagnostic_views, mesh_tools
from .bridge import identify_client, request
from .config import C4D_HOST, C4D_PORT
from .legacy import (
    C4DConnection,
    c4d_connection_context,
    format_c4d_response,
    send_to_c4d,
)
from .utils import check_c4d_connection

mcp = MCPServer(
    name="Cinema4D",
    middleware=[identify_client],
    instructions="Start each task with scene_brief(query=..., task=short current goal) to show your work in Cinema 4D. Update studio_focus on milestones and finish with state=done or blocked. On repeated scene_brief reads pass the previous key as if_unchanged. Reuse this connection after success. On conflicts re-read and replan. Prefer mesh_sections and mesh_check to repeated images. Poll studio_changes with its cursor.",
)


diagnostic_views.register(mcp, request)
mesh_tools.register(mcp, request)


READ_ONLY = types.ToolAnnotations(read_only_hint=True, open_world_hint=False)


class Transform(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    id: str
    position: tuple[float, float, float]


@mcp.tool()
async def batch_transform(
    revision: str,
    updates: Annotated[list[Transform], Field(min_length=1, max_length=4096)],
) -> dict[str, Any]:
    """Set relative positions by ID in one undo group. Pass the revision from list_objects."""
    return await request(
        {
            "command": "batch_transform",
            "revision": revision,
            "updates": [u.model_dump() for u in updates],
        }
    )


@mcp.tool(annotations=READ_ONLY)
async def material_audit(
    query: Annotated[str, Field(max_length=160)] = "",
    limit: Annotated[int, Field(ge=1, le=50)] = 12,
) -> dict[str, Any]:
    """Find materials by name, standard color and channels, direct object assignments and missing texture links. Zero direct assignments does not imply unused. Use inspect_redshift_materials for node graphs."""
    return await request({"command": "material_audit", "query": query, "limit": limit})


@mcp.tool(annotations=READ_ONLY)
async def scene_brief(
    query: Annotated[str, Field(max_length=160)] = "",
    selected_only: bool = False,
    limit: Annotated[int, Field(ge=0, le=50)] = 8,
    if_unchanged: str = "",
    task: Annotated[str, Field(max_length=160)] = "",
) -> dict[str, Any]:
    """One read for scene counts, frame, selection, cameras, materials and matching objects. Name substring ignores case. Explicit meshes include points and faces. Pass the prior key to skip an identical result."""
    return await request(
        {
            "command": "scene_brief",
            "query": query,
            "selected_only": selected_only,
            "limit": limit,
            "if_unchanged": if_unchanged,
            "task": task,
        }
    )


@mcp.tool(annotations=READ_ONLY)
async def get_scene_info() -> dict[str, Any]:
    """Get information about the current Cinema 4D scene."""
    return await request({"command": "get_scene_info"})


@mcp.tool()
async def add_primitive(
    primitive_type: str,
    name: Optional[str] = None,
    position: Optional[List[float]] = None,
    size: Optional[List[float]] = None,
) -> dict[str, Any]:
    """
    Add a primitive object to the Cinema 4D scene.

    Args:
        primitive_type: Type of primitive (cube, sphere, cone, cylinder, plane, etc.)
        name: Optional name for the new object
        position: Optional [x, y, z] position
        size: Optional [x, y, z] size or dimensions
    """
    command = {"command": "add_primitive", "type": primitive_type}
    if name:
        command["object_name"] = name
    if position:
        command["position"] = position
    if size:
        command["size"] = size
    return await request(command)


@mcp.tool()
async def modify_object(object_name: str, properties: Dict[str, Any]) -> dict[str, Any]:
    """
    Modify properties of an existing object.

    Args:
        object_name: Name of the object to modify
        properties: Dictionary of properties to modify (position, rotation, scale, etc.)
    """
    return await request(
        {
            "command": "modify_object",
            "object_name": object_name,
            "properties": properties,
        }
    )


@mcp.tool(annotations=READ_ONLY)
async def list_objects(
    query: str = "",
    kind: str = "",
    ids: Annotated[list[str], Field(max_length=512)] | None = None,
    offset: Annotated[int, Field(ge=0)] = 0,
    limit: Annotated[int, Field(ge=0, le=1000)] = 50,
    compact: bool = True,
) -> dict[str, Any]:
    """Find objects by name/type substring or IDs. Follow next_offset. compact=false adds transforms. For legacy full detail use limit=0, compact=false without filters."""
    if not any((query, kind, ids, offset, limit, compact)):
        return await request({"command": "list_objects"})
    return await request(
        {
            "command": "list_objects",
            "page": True,
            "query": query,
            "kind": kind,
            "ids": ids,
            "offset": offset,
            "limit": limit,
            "compact": compact,
        }
    )


@mcp.tool()
async def create_material(
    name: str,
    color: Optional[List[float]] = None,
    properties: Optional[Dict[str, Any]] = None,
) -> dict[str, Any]:
    """
    Create a new material in Cinema 4D.

    Args:
        name: Name for the new material
        color: Optional [R, G, B] color (values 0-1)
        properties: Optional additional material properties
    """
    command = {"command": "create_material", "material_name": name}
    if color:
        command["color"] = color
    if properties:
        command["properties"] = properties
    return await request(command)


@mcp.tool()
async def apply_material(material_name: str, object_name: str) -> dict[str, Any]:
    """
    Apply a material to an object.

    Args:
        material_name: Name of the material to apply
        object_name: Name of the object to apply the material to
    """
    return await request(
        {
            "command": "apply_material",
            "material_name": material_name,
            "object_name": object_name,
        }
    )


@mcp.tool()
async def inspect_redshift_materials(
    material_name: Optional[str] = None,
    include_assignments: bool = True,
    include_preview: bool = True,
    include_description: bool = True,
    include_container: bool = True,
    include_graph: bool = True,
) -> dict[str, Any]:
    """
    Inspect Redshift materials with best-effort fallbacks.

    This tool is read-only and is designed to be useful even when the Redshift
    Python runtime is unavailable. It can still report names, assignments,
    preview-derived colors, readable description/container fields, and will
    attempt graph inspection only when Cinema 4D exposes that data.

    Args:
        material_name: Optional material name filter
        include_assignments: Include texture-tag assignments in the scene
        include_preview: Include sampled preview bitmap color data
        include_description: Include readable description entries
        include_container: Include safe BaseContainer values
        include_graph: Attempt node-graph inspection when available
    """
    command = {
        "command": "inspect_redshift_materials",
        "include_assignments": include_assignments,
        "include_preview": include_preview,
        "include_description": include_description,
        "include_container": include_container,
        "include_graph": include_graph,
    }
    if material_name:
        command["material_name"] = material_name
    return await request(command)


@mcp.tool()
async def render_frame(
    output_path: Optional[str] = None,
    width: Optional[int] = None,
    height: Optional[int] = None,
) -> dict[str, Any]:
    """
    Render the current frame.

    Args:
        output_path: Optional path to save the rendered image
        width: Optional render width in pixels
        height: Optional render height in pixels
    """
    command = {"command": "render_frame"}
    if output_path:
        command["output_path"] = output_path
    if width:
        command["width"] = width
    if height:
        command["height"] = height
    return await request(command)


@mcp.tool()
async def set_keyframe(
    object_name: str, property_name: str, value: Any, frame: int
) -> dict[str, Any]:
    """
    Set a keyframe for an object property.

    Args:
        object_name: Name of the object
        property_name: Name of the property to keyframe (e.g., 'position.x')
        value: Value to set at the keyframe
        frame: Frame number to set the keyframe at
    """
    return await request(
        {
            "command": "set_keyframe",
            "object_name": object_name,
            "property_type": property_name,
            "value": value,
            "frame": frame,
        }
    )


@mcp.tool()
async def save_scene(file_path: str) -> dict[str, Any]:
    """
    Save the current Cinema 4D scene.

    Args:
        file_path: Path to save the scene to
    """
    command = {"command": "save_scene"}
    if file_path:
        command["file_path"] = file_path
    return await request(command)


@mcp.tool()
async def load_scene(file_path: str) -> dict[str, Any]:
    """
    Load a Cinema 4D scene file.

    Args:
        file_path: Path to the scene file to load
    """
    return await request({"command": "load_scene", "file_path": file_path})


@mcp.tool()
async def create_mograph_cloner(
    cloner_type: str, name: Optional[str] = None
) -> dict[str, Any]:
    """
    Create a MoGraph Cloner object of specified type.

    Args:
        cloner_type: Type of cloner (grid, radial, linear)
        name: Optional name for the cloner
    """
    command = {"command": "create_mograph_cloner", "mode": cloner_type}
    if name:
        command["cloner_name"] = name
    return await request(command)


@mcp.tool()
async def add_effector(
    effector_type: str, name: Optional[str] = None, target: Optional[str] = None
) -> dict[str, Any]:
    """
    Add a MoGraph Effector to the scene.

    Args:
        effector_type: Type of effector (random, shader, field)
        name: Optional name for the effector
        target: Optional target object (e.g., cloner) to apply the effector to
    """
    command = {"command": "add_effector", "effector_type": effector_type}
    if name:
        command["effector_name"] = name
    if target:
        command["cloner_name"] = target
    return await request(command)


@mcp.tool()
async def apply_mograph_fields(
    field_type: str,
    target: Optional[str] = None,
    field_name: Optional[str] = None,
    parameters: Optional[Dict[str, Any]] = None,
) -> dict[str, Any]:
    """
    Create and apply a MoGraph Field.

    Args:
        field_type: Type of field (spherical, box, cylindrical, linear, radial, noise)
        target: Optional target object to apply the field to
        field_name: Optional name for the field
        parameters: Optional parameters for the field (strength, falloff)
    """
    command = {"command": "apply_mograph_fields", "field_type": field_type}
    if target:
        command["target_name"] = target
    if field_name:
        command["field_name"] = field_name
    if parameters:
        command["parameters"] = parameters
    return await request(command)


@mcp.tool()
async def create_soft_body(object_name: str) -> dict[str, Any]:
    """
    Add soft body dynamics to the specified object.

    Args:
        object_name: Name of the object to convert to a soft body
    """
    return await request({"command": "create_soft_body", "object_name": object_name})


@mcp.tool()
async def apply_dynamics(object_name: str, dynamics_type: str) -> dict[str, Any]:
    """
    Add dynamics (rigid or soft) to the specified object.

    Args:
        object_name: Name of the object to apply dynamics to
        dynamics_type: Type of dynamics to apply (rigid, soft)
    """
    return await request(
        {
            "command": "apply_dynamics",
            "object_name": object_name,
            "tag_type": {"rigid": "rigid_body", "soft": "soft_body"}.get(
                dynamics_type, dynamics_type
            ),
        }
    )


@mcp.tool()
async def create_abstract_shape(
    shape_type: str, name: Optional[str] = None
) -> dict[str, Any]:
    """
    Create an organic, abstract shape.

    Args:
        shape_type: Type of shape (blob, metaball)
        name: Optional name for the shape
    """
    command = {"command": "create_abstract_shape", "shape_type": shape_type}
    if name:
        command["object_name"] = name
    return await request(command)


@mcp.tool()
async def create_camera(
    name: Optional[str] = None,
    position: Optional[List[float]] = None,
    properties: Optional[Dict[str, Any]] = None,
) -> dict[str, Any]:
    """
    Create a new camera in the scene.

    Args:
        name: Optional name for the new camera.
        position: Optional [x, y, z] position.
        properties: Optional dictionary of camera properties (e.g., {"focal_length": 50}).
    """
    requested_name = name
    command = {"command": "create_camera"}
    if requested_name:
        command["name"] = requested_name
    if position:
        command["position"] = position
    if properties:
        command["properties"] = properties
    return await request(command)


@mcp.tool()
async def create_light(light_type: str, name: Optional[str] = None) -> dict[str, Any]:
    """
    Add a light to the scene.

    Args:
        light_type: Type of light (area, dome, spot)
        name: Optional name for the light
    """
    command = {"command": "create_light", "type": light_type}
    if name:
        command["object_name"] = name
    return await request(command)


@mcp.tool()
async def apply_shader(
    shader_type: str,
    material_name: Optional[str] = None,
    object_name: Optional[str] = None,
) -> dict[str, Any]:
    """
    Create and apply a specialized shader material.

    Args:
        shader_type: Type of shader (noise, gradient, fresnel, etc)
        material_name: Optional name of material to apply shader to
        object_name: Optional name of object to apply the material to
    """
    command = {"command": "apply_shader", "shader_type": shader_type}
    if material_name:
        command["material_name"] = material_name
    if object_name:
        command["object_name"] = object_name
    return await request(command)


@mcp.tool()
async def animate_camera(
    animation_type: str,
    camera_name: Optional[str] = None,
    positions: Optional[List[List[float]]] = None,
    frames: Optional[List[int]] = None,
) -> dict[str, Any]:
    """
    Create a camera animation.

    Args:
        animation_type: Type of animation (wiggle, orbit, spline, linear)
        camera_name: Optional name of camera to animate
        positions: Optional list of [x,y,z] camera positions for keyframes
        frames: Optional list of frame numbers for keyframes
    """
    command = {"command": "animate_camera", "path_type": animation_type}
    if camera_name:
        command["camera_name"] = camera_name
    if positions:
        command["positions"] = positions
        if not frames:
            frames = [i * 15 for i in range(len(positions))]
        command["frames"] = frames
    if animation_type == "orbit":
        if not positions:
            radius = 200
            height = 100
            points = 12
            orbit_positions = []
            orbit_frames = []
            for i in range(points):
                angle = i / points * 2 * 3.14159
                x = radius * math.cos(angle)
                z = radius * math.sin(angle)
                y = height
                orbit_positions.append([x, y, z])
                orbit_frames.append(i * 10)
            command["positions"] = orbit_positions
            command["frames"] = orbit_frames
    return await request(command)


@mcp.tool()
async def execute_python_script(
    script: str,
    max_chars: Annotated[int, Field(ge=0, le=65536)] = 2048,
    task: Annotated[str, Field(max_length=160)] = "",
) -> dict[str, Any]:
    """Run trusted Cinema 4D Python with doc, c4d and captured stdout. Prefer structured reads. Direct os/subprocess imports and exec/eval calls are restricted. Changes can survive errors. Inspect before retrying. max_chars limits stdout, 0 silences it."""
    r = await request({"command": "execute_python", "script": script, "task": task})
    output = r.get("output", "")
    if len(output) > max_chars:
        half = max_chars // 2
        r["output"] = (
            output[:half] + "…" + output[-(max_chars - half - 1) :]
            if max_chars >= 3
            else output[:max_chars]
        )
        r["truncated"] = True
        r["captured_chars"] = len(output)
    return r


@mcp.tool()
async def group_objects(
    object_names: List[str], group_name: Optional[str] = None
) -> dict[str, Any]:
    """
    Group multiple objects under a null object.

    Args:
        object_names: List of object names to group
        group_name: Optional name for the group
    """
    command = {"command": "group_objects", "object_names": object_names}
    if group_name:
        command["group_name"] = group_name
    return await request(command)


@mcp.tool()
async def render_preview(
    width: Optional[int] = None,
    height: Optional[int] = None,
    frame: Optional[int] = None,
):
    """
    Render the current view and return a base64-encoded preview image.

    Args:
        width: Optional preview width in pixels
        height: Optional preview height in pixels
        frame: Optional frame number to render
    """
    command = {"command": "render_preview"}
    if width:
        command["width"] = width
    if height:
        command["height"] = height
    if frame is not None:
        command["frame"] = frame
    response = await request(command)
    return [
        types.ImageContent(
            data=response["image_base64"].split(",")[-1], mime_type="image/png"
        )
    ]


@mcp.tool()
async def snapshot_scene(
    file_path: Optional[str] = None, include_assets: bool = False
) -> dict[str, Any]:
    """Capture object data and preview in memory. Use save_scene for a file."""
    command = {"command": "snapshot_scene"}
    if file_path:
        command["file_path"] = file_path
    command["include_assets"] = include_assets
    return await request(command)


@mcp.resource("c4d://primitives")
def get_primitives_info() -> str:
    """Get information about available Cinema 4D primitives."""
    return "\n# Cinema 4D Primitive Objects\n\n## Cube\n- **Parameters**: size, segments\n\n## Sphere\n- **Parameters**: radius, segments\n\n## Cylinder\n- **Parameters**: radius, height, segments\n\n## Cone\n- **Parameters**: radius, height, segments\n\n## Plane\n- **Parameters**: width, height, segments\n\n## Torus\n- **Parameters**: outer radius, inner radius, segments\n\n## Pyramid\n- **Parameters**: width, height, depth\n\n## Platonic\n- **Parameters**: radius, type (tetrahedron, hexahedron, octahedron, dodecahedron, icosahedron)\n"


@mcp.resource("c4d://material_types")
def get_material_types() -> str:
    """Get information about available Cinema 4D material types and their properties."""
    return "\n# Cinema 4D Material Types\n\n## Standard Material\n- **Color**: Base diffuse color\n- **Specular**: Highlight color and intensity\n- **Reflection**: Surface reflectivity\n- **Transparency**: Surface transparency\n- **Bump**: Surface bumpiness or displacement\n\n## Physical Material\n- **Base Color**: Main surface color\n- **Specular**: Surface glossiness and reflectivity\n- **Roughness**: Surface irregularity\n- **Metallic**: Metal-like properties\n- **Transparency**: Light transmission properties\n- **Emission**: Self-illumination properties\n- **Normal**: Surface detail without geometry\n- **Displacement**: Surface geometry modification\n"


@mcp.resource("c4d://status")
def get_connection_status() -> str:
    """Get the current connection status to Cinema 4D."""
    is_connected = check_c4d_connection(C4D_HOST, C4D_PORT)
    status = (
        "✅ Connected to Cinema 4D" if is_connected else "❌ Not connected to Cinema 4D"
    )
    return f"\n# Cinema 4D Connection Status\n{status}\n\n## Connection Details\n- **Host**: {C4D_HOST}\n- **Port**: {C4D_PORT}\n"


mcp_app = mcp


@mcp.tool(annotations=READ_ONLY)
async def get_selection() -> dict[str, Any]:
    """Inspect selected objects, materials, tags, timeline, active tool and take."""
    return await request({"command": "get_selection"})


@mcp.tool()
async def studio_focus(
    activity: str,
    object_name: str = "",
    state: Literal["working", "done", "blocked"] = "working",
) -> dict[str, Any]:
    """Show the task on the Cinema 4D panel. Set state=done or blocked to clear it. Optional object_name follows an existing object."""
    return await request(
        {
            "command": "studio_focus",
            "activity": activity[:180],
            "state": state,
            "object_name": object_name,
        }
    )


@mcp.tool(annotations=READ_ONLY)
async def studio_changes(
    since: Annotated[int, Field(ge=0)] = 0,
    limit: Annotated[int, Field(ge=1, le=200)] = 20,
    include_tasks: bool = False,
) -> dict[str, Any]:
    """Read one event page. Pass cursor as since for the next poll. Request task summaries only when needed."""
    return await request(
        {
            "command": "studio_changes",
            "since": since,
            "limit": limit,
            "include_tasks": include_tasks,
        }
    )


@mcp.tool(annotations=READ_ONLY)
async def scene_health() -> dict[str, Any]:
    """Summarize object counts, duplicate names and largest polygon meshes."""
    return await request({"command": "scene_health"})


@mcp.tool()
async def execute_steps(
    steps: Annotated[list[str], Field(min_length=1, max_length=64)],
    max_chars: Annotated[int, Field(ge=0, le=128000)] = 4096,
) -> dict[str, Any]:
    """Run trusted, independent Python snippets in sequence, yielding the UI between them. No shared locals.
    Prior steps remain applied if interrupted. Inspect the scene before resuming.
    """
    import asyncio

    results = []
    remaining = max_chars
    cut = []
    for number, source in enumerate(steps, 1):
        try:
            result = await request(
                {
                    "command": "execute_python",
                    "script": source,
                    "activity": f"Step {number}/{len(steps)}",
                }
            )
        except (ToolError, OSError, TimeoutError) as exc:
            raise ToolError(
                f"Step {number}/{len(steps)} failed. {number - 1} prior steps completed and were not rolled back. Inspect before retrying. {exc}"
            ) from exc
        part = result["output"][: min(remaining, 2000)]
        if result.get("truncated") or len(part) < len(result["output"]):
            cut.append(number)
        if max_chars:
            results.append(part)
        remaining -= len(part)
        await asyncio.sleep(0.04)
    return {
        "completed": len(steps),
        **({"truncated_steps": cut} if cut else {}),
        "outputs": results,
        "revision": result["revision"],
    }


@mcp.tool()
async def create_take(name: str, activate: bool = False) -> dict[str, Any]:
    """Create a child of the current take. Keep the original active unless requested."""
    return await request({"command": "create_take", "name": name, "activate": activate})


@mcp.tool()
async def assign_layer(name: str, object_ids: list[str]) -> dict[str, Any]:
    """Assign specific object IDs from list_objects to a named root layer, creating it if necessary."""
    return await request(
        {"command": "assign_layer", "name": name, "object_ids": object_ids}
    )


@mcp.tool()
async def scene_checkpoint() -> dict[str, Any]:
    """Keep a detached recovery copy before risky edits. Two slots, 30 minutes. Keep the returned ID."""
    return await request({"command": "scene_checkpoint"})


@mcp.tool()
async def scene_compare(
    checkpoint_id: str,
    limit: Annotated[int, Field(ge=0, le=200)] = 25,
    release: bool = False,
) -> dict[str, Any]:
    """Compare active objects with a checkpoint by ID, hierarchy, name, world matrix and editable mesh data. No material or animation comparison. release=true discards the copy instead."""
    return await request(
        {
            "command": "scene_compare",
            "checkpoint_id": checkpoint_id,
            "limit": limit,
            "release": release,
        }
    )


@mcp.tool()
async def recover_step(checkpoint_id: str) -> dict[str, Any]:
    """Open the checkpoint in a new active document. Keeps original open. Relative assets may require relinking."""
    return await request({"command": "recover_step", "checkpoint_id": checkpoint_id})


@mcp.tool()
async def undo_step(step_id: str) -> dict[str, Any]:
    """Reverse the latest batch_transform by its undo_id from this connection. Fails after intervening edits."""
    return await request({"command": "undo_step", "step_id": step_id})
