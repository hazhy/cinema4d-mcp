"""Compatibility helpers for callers of the original synchronous API."""
import os
import socket
import json
import math
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional
from contextlib import asynccontextmanager



from .config import C4D_HOST
from .utils import logger, check_c4d_connection


# The original unframed API only works with the legacy listener.
C4D_PORT = int(os.getenv("C4D_PORT", "5555"))


@dataclass
class C4DConnection:
    sock: Optional[socket.socket] = None
    connected: bool = False


# Asynchronous context manager for Cinema 4D connection
@asynccontextmanager
async def c4d_connection_context():
    """Asynchronous context manager for Cinema 4D connection."""
    connection = C4DConnection()
    try:
        # Initialize connection to Cinema 4D
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((C4D_HOST, C4D_PORT))
        connection.sock = sock
        connection.connected = True
        logger.info(f"✅ Connected to Cinema 4D at {C4D_HOST}:{C4D_PORT}")
        yield connection  # Yield the connection
    except Exception as e:
        logger.error(f"❌ Failed to connect to Cinema 4D: {str(e)}")
        connection.connected = False  # Ensure connection is marked as not connected
        yield connection  # Still yield the connection object
    finally:
        # Clean up on server shutdown
        if connection.sock:
            connection.sock.close()
            logger.info("🔌 Disconnected from Cinema 4D")


def send_to_c4d(connection: C4DConnection, command: Dict[str, Any]) -> Dict[str, Any]:
    """Send a command to Cinema 4D and get the response with improved timeout handling."""
    if not connection.connected or not connection.sock:
        return {"error": "Not connected to Cinema 4D"}

    # Set appropriate timeout based on command type
    command_type = command.get("command", "")

    # Long-running operations need longer timeouts
    if command_type in [
        "render_frame",
        "render_preview",
        "snapshot_scene",
        "apply_mograph_fields",
        "execute_python",
    ]:
        timeout = 120  # 2 minutes for render and heavy script operations
        logger.info(f"Using extended timeout ({timeout}s) for {command_type}")
    else:
        timeout = 20  # Default timeout for regular operations

    try:
        # Convert command to JSON and send it
        command_json = json.dumps(command) + "\n"  # Add newline as message delimiter
        logger.debug(f"Sending command: {command_type}")
        connection.sock.sendall(command_json.encode("utf-8"))

        # Set socket timeout
        connection.sock.settimeout(timeout)

        # Receive response
        response_data = b""
        start_time = time.time()
        max_time = start_time + timeout

        # Log for long-running operations
        if command_type in [
            "render_frame",
            "render_preview",
            "snapshot_scene",
            "apply_mograph_fields",
            "execute_python",
        ]:
            logger.info(
                f"Waiting for response from {command_type} (timeout: {timeout}s)"
            )

        while time.time() < max_time:
            try:
                chunk = connection.sock.recv(4096)
                if not chunk:
                    # If we receive an empty chunk, the connection might be closed
                    if not response_data:
                        logger.error(
                            f"Connection closed by Cinema 4D during {command_type}"
                        )
                        return {
                            "error": f"Connection closed by Cinema 4D during {command_type}"
                        }
                    break

                response_data += chunk

                # For long operations, log progress on data receipt
                elapsed = time.time() - start_time
                if (
                    command_type
                    in [
                        "render_frame",
                        "render_preview",
                        "snapshot_scene",
                        "apply_mograph_fields",
                        "execute_python",
                    ]
                    and elapsed > 5
                ):
                    logger.debug(
                        f"Received partial data for {command_type} ({len(response_data)} bytes, {elapsed:.1f}s elapsed)"
                    )

                if b"\n" in chunk:  # Message complete when we see a newline
                    logger.debug(f"Received complete response for {command_type}")
                    break

            except socket.timeout:
                logger.error(f"Socket timeout while receiving data for {command_type}")
                return {
                    "error": f"Timeout waiting for response from Cinema 4D ({timeout}s) for {command_type}"
                }

        # Parse and return response
        if not response_data:
            logger.error(f"No response received from Cinema 4D for {command_type}")
            return {"error": f"No response received from Cinema 4D for {command_type}"}

        response_text = response_data.decode("utf-8").strip()

        try:
            return json.loads(response_text)
        except json.JSONDecodeError as e:
            # If JSON parsing fails, log the exact response for debugging
            logger.error(f"Failed to parse JSON response: {str(e)}")
            logger.error(f"Raw response (first 200 chars): {response_text[:200]}...")
            return {"error": f"Invalid response from Cinema 4D: {str(e)}"}

    except socket.timeout:
        logger.error(f"Socket timeout during {command_type} ({timeout}s)")
        return {
            "error": f"Timeout communicating with Cinema 4D ({timeout}s) for {command_type}"
        }
    except Exception as e:
        logger.error(f"Communication error during {command_type}: {str(e)}")
        return {"error": f"Communication error: {str(e)}"}


def _fmt_vec(v):
    """Format a vector/list as a compact string."""
    if isinstance(v, (list, tuple)):
        return f"({', '.join(f'{x:.1f}' if isinstance(x, float) else str(x) for x in v)})"
    return str(v)


def _fmt_props(d, indent="  "):
    """Format a dict as bullet list lines."""
    lines = []
    for k, v in d.items():
        label = k.replace("_", " ").title()
        if isinstance(v, (list, tuple)) and len(v) <= 4 and all(isinstance(x, (int, float)) for x in v):
            lines.append(f"{indent}- **{label}**: {_fmt_vec(v)}")
        elif isinstance(v, dict):
            lines.append(f"{indent}- **{label}**:")
            lines.extend(_fmt_props(v, indent + "  "))
        else:
            lines.append(f"{indent}- **{label}**: {v}")
    return lines


def format_c4d_response(response: Dict[str, Any], command_type: str) -> str:
    """Format a Cinema 4D response dict as readable markdown."""
    if "error" in response:
        return f"❌ Error: {response['error']}"

    status = response.get("status", "ok")

    if command_type == "add_primitive":
        obj = response.get("object", {})
        name = obj.get("name", "Object")
        lines = [f"✅ Created **{name}**"]
        if "type" in obj:
            lines.append(f"  - **Type**: {obj['type']}")
        if "position" in obj:
            lines.append(f"  - **Position**: {_fmt_vec(obj['position'])}")
        if "size" in obj:
            lines.append(f"  - **Size**: {_fmt_vec(obj['size'])}")
        if "guid" in obj:
            lines.append(f"  - **GUID**: `{obj['guid']}`")
        return "\n".join(lines)

    elif command_type == "modify_object":
        obj_name = response.get("object", {}).get("name", "Object")
        modified = response.get("modified_properties", response.get("properties", {}))
        lines = [f"✅ Modified **{obj_name}**"]
        if isinstance(modified, dict):
            lines.extend(_fmt_props(modified))
        return "\n".join(lines)

    elif command_type == "list_objects":
        objects = response.get("objects", [])
        if not objects:
            return "Scene is empty — no objects found."
        lines = [f"📦 **Scene Objects** ({len(objects)} total)"]
        for obj in objects:
            indent = "  " * obj.get("depth", 0)
            lines.append(f"  {indent}- **{obj['name']}** ({obj.get('type', '?')})")
        return "\n".join(lines)

    elif command_type == "create_material":
        mat = response.get("material", {})
        name = mat.get("name", "Material")
        lines = [f"✅ Created material **{name}**"]
        if "color" in mat:
            lines.append(f"  - **Color**: {_fmt_vec(mat['color'])}")
        return "\n".join(lines)

    elif command_type == "apply_material":
        mat = response.get("material_name", response.get("material", "?"))
        obj = response.get("object_name", response.get("object", "?"))
        return f"✅ Applied material **{mat}** → **{obj}**"

    elif command_type == "render_frame":
        info = response.get("render_info", response)
        lines = ["✅ Render complete"]
        if "output_path" in info:
            lines.append(f"  - **Output**: `{info['output_path']}`")
        if "width" in info and "height" in info:
            lines.append(f"  - **Resolution**: {info['width']}×{info['height']}")
        if "render_time" in info:
            lines.append(f"  - **Time**: {info['render_time']}")
        return "\n".join(lines)

    elif command_type == "set_keyframe":
        lines = ["✅ Keyframe set"]
        for key in ("object_name", "property", "value", "frame"):
            if key in response:
                lines.append(f"  - **{key.replace('_', ' ').title()}**: {response[key]}")
        return "\n".join(lines)

    elif command_type in ("save_scene", "load_scene"):
        action = "Saved" if command_type == "save_scene" else "Loaded"
        path = response.get("file_path", response.get("path", ""))
        lines = [f"✅ {action} scene"]
        if path:
            lines.append(f"  - **Path**: `{path}`")
        return "\n".join(lines)

    elif command_type == "create_mograph_cloner":
        obj = response.get("object", {})
        name = obj.get("name", "Cloner")
        lines = [f"✅ Created cloner **{name}**"]
        if "mode" in obj:
            lines.append(f"  - **Mode**: {obj['mode']}")
        if "guid" in obj:
            lines.append(f"  - **GUID**: `{obj['guid']}`")
        return "\n".join(lines)

    elif command_type == "add_effector":
        obj = response.get("object", response.get("effector", {}))
        name = obj.get("name", "Effector")
        lines = [f"✅ Added effector **{name}**"]
        if "type" in obj:
            lines.append(f"  - **Type**: {obj['type']}")
        if "applied_to" in obj:
            lines.append(f"  - **Applied to**: {obj['applied_to']}")
        return "\n".join(lines)

    elif command_type == "apply_mograph_fields":
        field = response.get("field", {})
        name = field.get("name", "Field")
        lines = [f"✅ Applied field **{name}**"]
        if "type" in field:
            lines.append(f"  - **Type**: {field['type']}")
        if "applied_to" in field:
            lines.append(f"  - **Target**: {field['applied_to']}")
        if "strength" in field:
            lines.append(f"  - **Strength**: {field['strength']}")
        if "falloff" in field:
            lines.append(f"  - **Falloff**: {field['falloff']}")
        return "\n".join(lines)

    elif command_type in ("create_soft_body", "apply_dynamics"):
        obj_name = response.get("object_name", response.get("object", {}).get("name", "Object"))
        dtype = response.get("type", response.get("dynamics_type", "dynamics"))
        return f"✅ Applied **{dtype}** dynamics to **{obj_name}**"

    elif command_type == "create_abstract_shape":
        obj = response.get("object", {})
        name = obj.get("name", "Shape")
        lines = [f"✅ Created abstract shape **{name}**"]
        if "type" in obj:
            lines.append(f"  - **Type**: {obj['type']}")
        return "\n".join(lines)

    elif command_type == "create_camera":
        cam = response.get("camera", response.get("object", {}))
        name = cam.get("name", "Camera")
        lines = [f"✅ Created camera **{name}**"]
        if "position" in cam:
            lines.append(f"  - **Position**: {_fmt_vec(cam['position'])}")
        if "focal_length" in cam:
            lines.append(f"  - **Focal Length**: {cam['focal_length']}mm")
        if "guid" in cam:
            lines.append(f"  - **GUID**: `{cam['guid']}`")
        return "\n".join(lines)

    elif command_type == "create_light":
        obj = response.get("object", {})
        name = obj.get("name", "Light")
        lines = [f"✅ Created light **{name}**"]
        if "type" in obj:
            lines.append(f"  - **Type**: {obj['type']}")
        return "\n".join(lines)

    elif command_type == "apply_shader":
        shader = response.get("shader", {})
        lines = [f"✅ Applied **{shader.get('type', 'shader')}** shader"]
        if "material" in shader:
            lines.append(f"  - **Material**: {shader['material']}")
        if "applied_to" in shader and shader["applied_to"] != "None":
            lines.append(f"  - **Applied to**: {shader['applied_to']}")
        return "\n".join(lines)

    elif command_type == "animate_camera":
        cam = response.get("camera_animation", {})
        lines = [f"✅ Camera animation created"]
        if "type" in cam:
            lines.append(f"  - **Type**: {cam['type']}")
        if "camera_name" in cam:
            lines.append(f"  - **Camera**: {cam['camera_name']}")
        if "frame_range" in cam:
            lines.append(f"  - **Frame Range**: {cam['frame_range']}")
        if "keyframe_count" in cam:
            lines.append(f"  - **Keyframes**: {cam['keyframe_count']}")
        return "\n".join(lines)

    elif command_type == "execute_python":
        result = response.get("result", "No output")
        output = response.get("output", "")
        variables = response.get("variables", {})
        warning = response.get("warning", "")
        lines = ["✅ Script executed successfully"]
        if output:
            lines.append(f"**Output:**\n```\n{output}\n```")
        elif result and result != "No output":
            lines.append(f"**Output:**\n```\n{result}\n```")
        if variables:
            vars_str = "\n".join(f"  {k}: {v}" for k, v in variables.items())
            lines.append(f"**Variables:**\n{vars_str}")
        if warning:
            lines.append(f"⚠️ {warning}")
        return "\n".join(lines) if len(lines) > 1 else "Script executed (no output)"

    elif command_type == "group_objects":
        group = response.get("group", {})
        name = group.get("name", "Group")
        children = group.get("children", [])
        lines = [f"✅ Grouped into **{name}**"]
        if children:
            lines.append(f"  - **Children**: {', '.join(children)}")
        return "\n".join(lines)

    elif command_type == "render_preview":
        if "image_data" not in response:
            return "❌ No image data returned from Cinema 4D"
        w = response.get("width", "?")
        h = response.get("height", "?")
        fmt = response.get("format", "png")
        lines = [f"✅ Preview rendered ({w}×{h}, {fmt})"]
        # Embed as base64 markdown image so Claude Code can display it
        lines.append(f"![preview](data:image/{fmt};base64,{response['image_data']})")
        return "\n".join(lines)

    elif command_type == "snapshot_scene":
        snap = response.get("snapshot", {})
        lines = ["✅ Scene snapshot created"]
        if "path" in snap:
            lines.append(f"  - **Path**: `{snap['path']}`")
        if "timestamp" in snap:
            lines.append(f"  - **Timestamp**: {snap['timestamp']}")
        if "size" in snap:
            lines.append(f"  - **Size**: {snap['size']}")
        if "assets" in snap:
            lines.append(f"  - **Assets**: {len(snap['assets'])}")
        return "\n".join(lines)

    # Fallback: format the dict generically
    lines = [f"✅ {status}"]
    for k, v in response.items():
        if k == "status":
            continue
        if isinstance(v, dict):
            lines.append(f"  - **{k.replace('_', ' ').title()}**:")
            lines.extend(_fmt_props(v, "    "))
        elif isinstance(v, list) and len(v) > 0 and isinstance(v[0], dict):
            lines.append(f"  - **{k.replace('_', ' ').title()}**: ({len(v)} items)")
        else:
            lines.append(f"  - **{k.replace('_', ' ').title()}**: {v}")
    return "\n".join(lines)
