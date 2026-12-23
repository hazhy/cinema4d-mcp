"""Render on a Cinema 4D clone, then compare/crop outside the scene thread."""

import asyncio
import base64
import io
import json
from pathlib import Path
from typing import Annotated, Literal

from mcp import types
from mcp.server.mcpserver.exceptions import ToolError
from PIL import Image, ImageChops, ImageOps, ImageStat
from pydantic import Field

Dimension = Annotated[int, Field(ge=64, le=1536)]


def _drawing(path, size, box):
    file = Path(path).expanduser()
    if not file.is_absolute() or not file.is_file() or file.stat().st_size > 32 << 20:
        raise ToolError("Use an absolute path to a local PNG or JPEG up to 32 MiB")
    with Image.open(file, formats=("PNG", "JPEG")) as raw:
        if raw.width * raw.height > 24_000_000:
            raise ToolError("Drawing exceeds 24 megapixels")
        oriented = ImageOps.exif_transpose(raw)
        if abs(oriented.width * size[1] / oriented.height - size[0]) > 1:
            raise ToolError("Match the preview aspect ratio to the drawing")
        reference = (
            oriented.convert("RGBA").resize(size, Image.Resampling.LANCZOS).crop(box)
        )
        if not reference.getchannel("A").getbbox():
            raise ToolError("Drawing is fully transparent here")
        return reference


def _compose(encoded, box, drawing, opacity, metrics_only):
    if drawing is None and box is None:
        return [types.ImageContent(data=encoded, mime_type="image/png")]
    with Image.open(io.BytesIO(base64.b64decode(encoded)), formats=("PNG",)) as raw:
        image = raw.convert("RGB").crop(box)
    result = []
    if drawing is not None:
        mask = drawing.getchannel("A")
        reference = drawing.convert("RGB")
        diff = ImageChops.difference(image, reference)
        # Ignore completely transparent drawing pixels. Measure before blending.
        stats = ImageStat.Stat(diff, mask)
        summary = {
            "mean_abs_rgb_0_255": round(sum(stats.mean) / 3, 3),
            "pixels": stats.count[0],
        }
        result.append(types.TextContent(type="text", text=json.dumps(summary)))
        if not metrics_only:
            image.paste(reference, mask=mask.point(lambda a: round(a * opacity)))
    if not metrics_only:
        output = io.BytesIO()
        image.save(output, "PNG")
        result.insert(
            0,
            types.ImageContent(
                data=base64.b64encode(output.getvalue()).decode("ascii"),
                mime_type="image/png",
            ),
        )
    return result


def register(mcp, request):
    @mcp.tool()
    async def diagnostic_view(
        mode: Literal["clay", "wire", "stripes", "beauty"] = "clay",
        camera: str = "",
        frame: int | None = None,
        width: Dimension = 640,
        height: Dimension = 360,
        reference: str = "",
        opacity: Annotated[float, Field(ge=0, le=1)] = 0.4,
        crop: tuple[int, int, int, int] | None = None,
        metrics_only: bool = False,
    ):
        """Render a clone by unique camera name, id:123 from list_objects, or current render view. Crop [x,y,w,h] from top left to save tokens. Overlay a prealigned same-aspect PNG/JPEG (absolute path). With reference, metrics_only skips the image and returns mean absolute RGB error in pixel values."""
        box = None
        if crop:
            x, y, w, h = crop
            if min(x, y) < 0 or min(w, h) < 1 or x + w > width or y + h > height:
                raise ToolError("Crop must fit inside the preview")
            box = (x, y, x + w, y + h)
        if metrics_only and not reference:
            raise ToolError("metrics_only requires a reference")
        drawing = None
        if reference:
            try:
                drawing = await asyncio.to_thread(
                    _drawing, reference, (width, height), box
                )
            except (OSError, ValueError, Image.DecompressionBombError) as exc:
                raise ToolError(
                    "Provide a readable PNG or JPEG up to 24 megapixels"
                ) from exc
        response = await request(
            {
                "command": "diagnostic_view",
                "mode": mode,
                "camera": camera,
                "frame": frame,
                "width": width,
                "height": height,
            }
        )
        return await asyncio.to_thread(
            _compose, response["image_base64"], box, drawing, opacity, metrics_only
        )
