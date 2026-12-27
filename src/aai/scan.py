"""Explicitly built and pinned CPython accelerator for live operator checks."""

import hashlib
import importlib.util
import json
import os
import platform
import subprocess
import sys
import sysconfig
from pathlib import Path

from .design import require

SOURCE = Path(__file__).with_name("operators") / "scan.c"
FLAGS = (
    "-std=c11",
    "-O3",
    "-fPIC",
    "-shared",
    "-fno-strict-aliasing",
    "-fno-fast-math",
)


def _digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def _abi():
    return {
        "source": _digest(SOURCE),
        "abi": sysconfig.get_config_var("SOABI"),
        "platform": platform.machine(),
        "flags": list(FLAGS),
    }


def build(folder):
    """Build only in a fresh private directory. No installation or implicit JIT."""
    require(
        sys.platform == "linux" and sys.implementation.name == "cpython",
        "Linux CPython only",
    )
    folder.mkdir(mode=0o700)
    library = folder / "_aai_scan.so"
    compiler = os.environ.get("CC", "gcc")
    version = subprocess.check_output([compiler, "--version"], text=True).splitlines()[
        0
    ]
    subprocess.run(
        [
            compiler,
            *FLAGS,
            "-I",
            sysconfig.get_path("include"),
            str(SOURCE),
            "-o",
            str(library),
        ],
        check=True,
    )
    library.chmod(0o500)
    doc = _abi() | {"compiler": version, "binary": _digest(library)}
    record = folder / "manifest.json"
    record.write_text(json.dumps(doc, sort_keys=True))
    record.chmod(0o400)
    print(_digest(record))


def _verify():
    path = os.environ.get("AAI_SCAN_MANIFEST")
    key = os.environ.get("AAI_SCAN_SHA256")
    if path is None and key is None:
        return None
    require(path and key, "incomplete native pin")
    p = Path(path)
    require(
        p.is_absolute()
        and p.resolve(strict=True) == p
        and not (p.parent.stat().st_mode & 0o022)
        and p.is_file()
        and not p.stat().st_mode & 0o222
        and _digest(p) == key,
        "untrusted native manifest",
    )
    doc = json.loads(p.read_bytes())
    lib = p.with_name("_aai_scan.so")
    require(
        lib.is_file()
        and not lib.is_symlink()
        and not (lib.stat().st_mode & 0o222)
        and isinstance(doc.get("compiler"), str)
        and doc["compiler"]
        and all(doc.get(k) == v for k, v in _abi().items())
        and doc["binary"] == _digest(lib),
        "different live scanner or ABI",
    )
    return key


_selected = None


def qualification():
    global _selected
    key = _verify()
    selection = (os.environ.get("AAI_SCAN_MANIFEST"), key)
    if _selected is None:
        _selected = selection
    require(selection == _selected, "a different scanner requires a fresh process")
    return key


def scanner():
    if qualification() is None:
        return None
    p = Path(_selected[0]).with_name("_aai_scan.so")
    spec = importlib.util.spec_from_file_location("_aai_scan", p)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    qualification()
    return module.scan


if __name__ == "__main__":
    build(Path(sys.argv[1]).absolute())
