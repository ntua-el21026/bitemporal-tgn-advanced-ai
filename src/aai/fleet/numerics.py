"""Bind numerical owners to a signed launch before importing numerical libraries."""

import os
import sys
import time
from pathlib import Path

from ..design import require
from ..lineage import digest, fields, pins
from ..recovery import host

COMPATIBLE = "wikipedia/M2/27615"
_COMMON = {
    "ATEN_CPU_CAPABILITY": "avx2",
    "ONEDNN_MAX_CPU_ISA": "AVX2",
    "OMP_DYNAMIC": "FALSE",
    "MKL_DYNAMIC": "FALSE",
    "NUMEXPR_NUM_THREADS": "1",
    "BLIS_NUM_THREADS": "1",
    "VECLIB_MAXIMUM_THREADS": "1",
}


def profile(members, scanner):
    """The two CPU launch profiles are distinct even for identical wheel digests."""
    pins(scanner)
    require(members, "empty numerical scope")
    if COMPATIBLE in members:
        require(set(members) == {COMPATIBLE}, "mixed numerical profiles")
        settings = {"MKL_CBWR": "COMPATIBLE"}
        absent = ["MKL_ENABLE_INSTRUCTIONS"]
    else:
        settings = {"MKL_CBWR": "AVX2", "MKL_ENABLE_INSTRUCTIONS": "AVX2"}
        absent = []
    return {"environment": _COMMON | settings, "absent": absent, "scanner": scanner}


def identity(lane, slot):
    require(
        slot["role"] == "cpu"
        and slot["launch"] == profile(slot["members"], slot["launch"]["scanner"]),
        "wrong launch profile",
    )
    return digest(
        [
            lane,
            {
                k: slot[k]
                for k in (
                    "root",
                    "host_id",
                    "boot",
                    "core",
                    "cpu",
                    "runtime",
                    "role",
                    "members",
                    "launch",
                )
            },
        ]
    )


def check_environment(spec, environment):
    expected = host._ENV | spec["environment"]
    require(
        all(environment.get(k) == v for k, v in expected.items())
        and not environment.keys() & set(spec["absent"])
        and not any(
            k.startswith(("ATEN_", "MKL_", "ONEDNN_", "DNNL_", "OMP_", "KMP_"))
            and k not in expected
            for k in environment
        ),
        "numerical launch environment",
    )


def startup(root, version):
    """Run before configure_cpu, including on every service restart."""
    from . import budget

    folder = root / "fleet"
    if not (folder / "lanes.json").exists():
        # Legacy waves provide their authority with the assignment. A standing
        # grant can never use a process without a verified launch identity.
        return None
    lanes = budget.approved(folder, "lanes")
    fields(lanes, code=version, namespace="production")
    if "standing" not in lanes:
        return None
    name = root.name
    slot = lanes["slots"][name]
    fields(slot, root=str(root), boot=host._boot())
    pin = identity(name, slot)
    require(
        not {"numpy", "torch", "scipy", "torch_geometric", "torch_scatter"}
        & sys.modules.keys()
        and os.sched_getaffinity(0) == {slot["cpu"]}
        and time.time_ns() < slot["until_ns"],
        "numerical owner must start clean on the approved CPU",
    )
    # A late change to os.environ cannot repair a different process launch.
    original = dict(
        os.fsdecode(pair).split("=", 1)
        for pair in Path("/proc/self/environ").read_bytes().split(b"\0")
        if pair
    )
    check_environment(slot["launch"], original)
    check_environment(slot["launch"], os.environ)
    from ..scan import qualification

    require(qualification() == slot["launch"]["scanner"], "different scanner")
    return pin, slot


def grant(launch, g):
    if "standing" in g or "launch" in g or launch is not None:
        require(launch is not None and "standing" in g, "unqualified numerical owner")
        pin, slot = launch
        fields(
            g, launch=pin, boot=slot["boot"], cpu=slot["cpu"], runtime=slot["runtime"]
        )
        require(
            g["task"]["member"] in slot["members"]
            and os.sched_getaffinity(0) == {slot["cpu"]},
            "different resident launch",
        )
        check_environment(slot["launch"], os.environ)
    else:
        require(g["task"]["member"] != COMPATIBLE, "special launch required")
