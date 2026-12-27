"""Fresh development lane. Only its private mailbox is writable in the child."""

import ctypes
import os
import struct
import sys
import tempfile
from hashlib import sha256
from pathlib import Path

from ..admission import generated
from ..design import read_design, require
from ..journal import Journal, private_dir
from ..lineage import fields, pins
from ..recovery import host
from . import handoff, successor, transport
from .bridge import BridgeWorker


def isolate(writable):
    """Linux Landlock ABI >= 3, including file creation and truncation."""
    require(os.uname().machine in ("x86_64", "aarch64"), "unsupported worker ABI")
    libc = ctypes.CDLL(None, use_errno=True)
    mask = ctypes.c_uint64((1 << 15) - 1)
    fd = libc.syscall(444, ctypes.byref(mask), ctypes.sizeof(mask), 0)
    require(fd >= 0, "worker isolation unavailable")
    try:
        # Dependencies are already imported. Keep the source, numerical
        # environment and register readable for exact identity checks.
        paths = [
            Path(sys.prefix),
            Path(sys.base_prefix),
            Path(__file__).parents[1],
            Path("design"),
        ]
        if "AAI_SCAN_MANIFEST" in os.environ:
            paths.append(Path(os.environ["AAI_SCAN_MANIFEST"]).parent)
        for file in (Path("/proc/sys/kernel/random/boot_id"), host._lock_path()):
            handle = os.open(file, os.O_PATH | os.O_NOFOLLOW)
            try:
                require(
                    libc.syscall(445, fd, 1, struct.pack("=Qi", 1 << 2, handle), 0)
                    == 0,
                    "worker read-only host lock",
                )
            finally:
                os.close(handle)
        for directory in [*paths, writable]:
            rights = mask.value & ~1 if directory == writable else (1 << 2) | (1 << 3)
            handle = os.open(directory, os.O_PATH | os.O_DIRECTORY)
            try:
                require(
                    libc.syscall(445, fd, 1, struct.pack("=Qi", rights, handle), 0)
                    == 0,
                    "worker read and write scope",
                )
            finally:
                os.close(handle)
        require(
            libc.prctl(38, 1, 0, 0, 0) == 0 and libc.syscall(446, fd, 0) == 0,
            "worker sandbox rejected",
        )
    finally:
        os.close(fd)


def main():
    name, path, token = sys.argv[1:]
    pins(token)
    lane = private_dir(Path(path))
    folder = lane / "fleet"
    job = transport.secure(lane / token, lane)
    secret = (lane / "link.key").read_bytes()
    grant = transport.receive(job / "grant", secret)
    pins(grant["transition"])
    approval = lane / ("approval-" + grant["transition"])
    auth = tuple(bytes.fromhex(value) for value in transport.receive(approval, secret))
    doc = successor._signed(folder, *auth)
    fields(doc, namespace="development")
    slot = doc["resources"]["slots"][name]
    fields(slot, boot=host._boot(), root=str(lane))
    fields(slot["isolation"], uid=os.getuid(), credential=sha256(secret).hexdigest())
    os.sched_setaffinity(0, {slot["cpu"]})
    require(os.sched_getaffinity(0) == {slot["cpu"]}, "worker affinity")
    dataset, model, seed = grant["package"]["member"].split("/")
    case = generated(model, dataset, int(seed))
    journal = Journal(job, "development", create=True)
    reader = BridgeWorker(
        read_design(), case, journal, job / "legacy", doc["prior"]["comparison"]
    )
    tempfile.tempdir = str(job)
    with host.shared(job):
        isolate(lane)
    for probe in doc["resources"]["isolation_probes"]:
        try:
            fd = os.open(probe, os.O_RDONLY)
        except PermissionError:
            continue
        os.close(fd)
        raise ValueError("private service access from worker")
    handoff.run(lane, name, folder, auth, token, reader)


if __name__ == "__main__":
    main()
