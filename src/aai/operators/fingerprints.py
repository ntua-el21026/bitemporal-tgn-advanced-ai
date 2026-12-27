"""Producer-compatible typed fingerprints and random state."""

import hashlib
import json
import math
import random
from array import array
from functools import lru_cache

import numpy as np
import torch


def canonical(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def _feature_encoder():
    # Both caches hold literal canonical frame bytes, never a subdigest. They
    # are private to this verification of the value currently presented.
    feature_frames = {}

    @lru_cache(maxsize=512)
    def cached_frame(v):
        # CPython's standard JSON encoder uses float.__repr__ for finite
        # builtin floats. Delegate nonfinite rejection to the canonical encoder.
        token = repr(v).encode("ascii") if math.isfinite(v) else canonical(v)
        return b"J" + len(token).to_bytes(8, "big") + token

    negative_zero = b"J" + (4).to_bytes(8, "big") + b"-0.0"

    def float_frame(v):
        # Equal Python float dictionary keys merge the two signed zeros.
        if v == 0.0 and math.copysign(1.0, v) < 0:
            return negative_zero
        return cached_frame(v)

    def encode(features):
        # Only exact Python floats reach this path. The native double bytes
        # distinguish signed zeros and make a content key even for mutable
        # lists. Re-read every coordinate on every encounter. Full key equality
        # is required for a hit; Python's dictionary hash is only a lookup aid.
        bits = array("d", features).tobytes()
        frames = feature_frames.get(bits)
        if frames is None:
            frames = b"".join(map(float_frame, features))
            if len(feature_frames) == 32:
                feature_frames.clear()
            feature_frames[bits] = frames
        return frames

    return encode


def _stream(value, update, *, rows=False, literals=None):
    encode_features = None

    def add(tag, data):
        update(tag)
        update(len(data).to_bytes(8, "big"))
        update(data)

    def visit(x):
        nonlocal encode_features
        if literals and id(x) in literals:
            # Fresh canonical bytes, constructed during this same traversal.
            update(literals[id(x)])
        elif torch.is_tensor(x):
            t = x.detach().to("cpu").contiguous()
            add(b"T", canonical([str(t.dtype), list(t.shape)]))
            # The byte span is already contiguous on CPU. hashlib consumes its
            # buffer directly, including the exact representation of signed zero.
            add(b"B", memoryview(t.reshape(-1).view(torch.uint8).numpy()))
        elif type(x) is int:
            # Canonical JSON uses the decimal integer spelling for Python ints.
            add(b"J", str(x).encode("ascii"))
        elif isinstance(x, dict):
            add(b"D", str(len(x)).encode())
            for k in sorted(x, key=lambda key: (type(key).__name__, repr(key))):
                visit(k)
                visit(x[k])
        elif isinstance(x, (list, tuple)):
            add(b"L" if isinstance(x, list) else b"U", str(len(x)).encode())
            # Released physical feature rows use up to 172 coordinates. Limit
            # temporary representation to 256 numbers and leave general
            # containers (including subclasses and mixed rows) to the visitor.
            if (
                type(x) in (list, tuple)
                and 8 <= len(x) <= 256
                and type(x[0]) is float
                and all(type(v) is float for v in x)
            ):
                if encode_features is None:
                    encode_features = _feature_encoder()
                update(encode_features(x))
            else:
                for item in x:
                    visit(item)
        else:
            add(b"J", canonical(x))

    try:
        if rows:
            for row in value:
                visit(row)
        else:
            visit(value)
    finally:
        # Release any feature buffers immediately, even on rejected input.
        # Otherwise the recursive visitor can retain its closure until cyclic GC.
        encode_features = None


def fingerprint(value, *, literals=None):
    """Content identity over nested scalar, tensor and container types."""
    h = hashlib.sha256()
    _stream(value, h.update, literals=literals)
    return h.hexdigest()


def row_words(rows):
    """The precise bytes of individual entries of a typed list, in order."""
    encoded = bytearray()
    _stream(rows, encoded.extend, rows=True)
    return bytes(encoded)


def history_fingerprint(count, blocks, tail, extrema):
    """Emit the same typed (row list, extrema) as a single direct scan."""
    h = hashlib.sha256()
    for tag, n in ((b"U", 2), (b"L", count)):
        size = str(n).encode("ascii")
        h.update(tag + len(size).to_bytes(8, "big") + size)
    for block in blocks:
        h.update(block)
    _stream(tail, h.update, rows=True)
    _stream(extrema, h.update)
    return h.hexdigest()


def rng_state(device):
    alg, keys, pos, gaussian, cached = np.random.get_state()
    return {
        "python": random.getstate(),
        "numpy": [alg, keys.tolist(), pos, gaussian, cached],
        "torch_cpu": torch.get_rng_state(),
        "torch_cuda": torch.cuda.get_rng_state_all() if device == "cuda" else [],
        "cuda_applicable": device == "cuda",
    }


def set_rng(state, device):
    if set(state) != {"python", "numpy", "torch_cpu", "torch_cuda", "cuda_applicable"}:
        raise ValueError("Incomplete resume RNG state")
    if state["cuda_applicable"] != (device == "cuda"):
        raise ValueError("Resume RNG device mismatch")
    random.setstate(state["python"])
    alg, keys, pos, gaussian, cached = state["numpy"]
    np.random.set_state((alg, np.asarray(keys, dtype=np.uint32), pos, gaussian, cached))
    torch.set_rng_state(state["torch_cpu"].cpu())
    if device == "cuda":
        if len(state["torch_cuda"]) != torch.cuda.device_count():
            raise ValueError("Incomplete CUDA device RNG state")
        torch.cuda.set_rng_state_all([s.cpu() for s in state["torch_cuda"]])
