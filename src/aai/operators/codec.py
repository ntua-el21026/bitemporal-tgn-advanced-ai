"""Lossless physical storage for wide FP64 S0 event rows; logical state keeps its original schema."""

import numpy as np
import torch

from ..design import require

FORMAT = "n02-s0-event-blocks-f64-v1"
ROWS = 1024
MIN_WIDTH = 8
MAX_WIDTH = 256


def encode(state):
    """Return a weights_only-compatible archive. Preserve other row shapes in v1."""
    temporal = state["temporal"]
    rows = temporal["events"]
    if (
        type(rows) is not list
        or len(rows) < 32
        or type(rows[0]) is not list
        or len(rows[0]) != 6
    ):
        return state
    first = rows[0][5]
    if type(first) is not list or not MIN_WIDTH <= len(first) <= MAX_WIDTH:
        return state
    width = len(first)
    blocks = []
    for offset in range(0, len(rows), ROWS):
        part = rows[offset : offset + ROWS]
        if any(
            type(r) is not list
            or len(r) != 6
            or type(r[5]) is not list
            or len(r[5]) != width
            or any(
                type(v) is not int or v < -(1 << 63) or v >= (1 << 63) for v in r[:5]
            )
            or any(type(v) is not float for v in r[5])
            for r in part
        ):
            return state
        ids = np.asarray([r[:5] for r in part], dtype=np.int64)
        features = np.asarray([r[5] for r in part], dtype=np.float64)
        # Compare FP64 words, including signed zero. Copy the constant row so its
        # storage cannot retain the full temporary slab in the serialized archive.
        words = features.view(np.uint64)
        if len(part) > 1 and np.all(words == words[0]):
            features = features[:1].copy()
        blocks.append((torch.from_numpy(ids), torch.from_numpy(features)))
    remainder = {k: v for k, v in temporal.items() if k != "events"}
    return {
        "storage_codec": FORMAT,
        "logical": {**state, "temporal": remainder},
        "count": len(rows),
        "width": width,
        "blocks": blocks,
    }


def decode(archive):
    """Reconstruct independently mutable event lists before the existing complete checks."""
    if type(archive) is not dict or "storage_codec" not in archive:
        return archive
    require(
        set(archive) == {"storage_codec", "logical", "count", "width", "blocks"}
        and archive["storage_codec"] == FORMAT,
        "Unknown or malformed S0 physical codec",
    )
    count, width, blocks = archive["count"], archive["width"], archive["blocks"]
    logical = archive["logical"]
    require(
        type(count) is int
        and count >= 32
        and type(width) is int
        and MIN_WIDTH <= width <= MAX_WIDTH
        and type(blocks) is list
        and len(blocks) == (count + ROWS - 1) // ROWS
        and type(logical) is dict
        and type(logical.get("temporal")) is dict
        and "events" not in logical["temporal"],
        "Invalid S0 packed dimensions or fields",
    )
    rows = []
    for block in blocks:
        require(type(block) is tuple and len(block) == 2, "Invalid S0 block")
        ids, features = block
        n = min(ROWS, count - len(rows))
        require(
            all(
                type(t) is torch.Tensor
                and t.device.type == "cpu"
                and t.layout == torch.strided
                and t.is_contiguous()
                for t in (ids, features)
            )
            and ids.dtype == torch.int64
            and tuple(ids.shape) == (n, 5)
            and features.dtype == torch.float64
            and tuple(features.shape) in ((1, width), (n, width)),
            "Invalid S0 block shape or dtype",
        )
        metadata = ids.tolist()
        values = features.tolist()
        if len(values) == 1:
            for r in metadata:
                r.append(values[0].copy())
        else:
            for r, v in zip(metadata, values, strict=True):
                r.append(v)
        rows.extend(metadata)
    return {**logical, "temporal": {**logical["temporal"], "events": rows}}
