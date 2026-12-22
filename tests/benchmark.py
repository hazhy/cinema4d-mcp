"""Run from checkout root with uv run python -m tests.benchmark."""

import asyncio
import json
import statistics
import time
from tests.offline import fixture


async def measure(n=1000):
    updates = [{"id": str(i), "position": [i, 2, 3]} for i in range(n)]
    async with fixture(n) as (client, doc):

        async def run(size):
            revision = (await client.call_tool("get_scene_info")).structured_content[
                "revision"
            ]
            start = time.perf_counter()
            for offset in range(0, n, size):
                result = await client.call_tool(
                    "batch_transform",
                    {"revision": revision, "updates": updates[offset : offset + size]},
                )
                revision = result.structured_content["revision"]
                assert result.structured_content["updated"] == size
            elapsed = time.perf_counter() - start
            obj = doc.first
            for i in range(n):
                assert obj.position == (i, 2, 3)
                obj.position = None
                obj = obj.sibling
            return elapsed

        await run(n)
        singles, batches = [], []
        for _ in range(3):
            singles.append(await run(1))
            batches.append(await run(n))
        a, b = map(statistics.median, (singles, batches))
        print(
            f"{n} writes, median of 3: individual {a:.4f}s, batch {b:.4f}s, {a / b:.1f}x"
        )
        result = await client.call_tool(
            "execute_python_script",
            {"script": "points=list(range(1000000))\nprint(len(points))"},
        )
        compact = result.structured_content
        assert compact["output"].strip() == "1000000"
        legacy = {
            "success": True,
            "output": "1000000\n",
            "variables": {"points": str(list(range(1000000)))},
        }
        print(
            "JSON bytes, modeled legacy vs measured compact",
            len(json.dumps(legacy)),
            len(json.dumps(compact)),
        )


if __name__ == "__main__":
    asyncio.run(measure())
