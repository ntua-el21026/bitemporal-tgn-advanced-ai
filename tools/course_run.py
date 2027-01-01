"""Run offline coursework on a prepared remote filesystem. No fetch or deployment."""

import argparse
import os
import platform
import socket
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COURSE = "bitemporal-tgn-advanced-ai-storage"
STREAMS = "bitemporal-tgn-storage"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def workspace(root):
    """Catch accidental local invocation. Host authorization remains external."""
    release = platform.release().lower()
    require(
        os.environ.get("NTUA_EXECUTION") == "remote"
        and platform.system() == "Linux"
        and "microsoft" not in release
        and "wsl" not in release
        and not any(k.startswith("WSL_") for k in os.environ)
        and os.environ.get("NTUA_EXECUTION_HOST") == socket.gethostname(),
        "Requires a designated remote Linux host. See docs/COURSE_WORKSPACE.md.",
    )
    base = Path(os.environ.get("NTUA_WORKSPACE", ""))
    require(
        base.is_absolute()
        and base != Path("/")
        and base.resolve(strict=True) == base == root.parent
        and Path.cwd() == root
        and not base.stat().st_mode & 0o022,
        "Run from an isolated checkout directly under NTUA_WORKSPACE.",
    )
    require(__debug__ and not os.getenv("PYTHONOPTIMIZE"), "Enable Python assertions.")
    return base


def location(base, name, *, create=False, private=False):
    """Reject absolute names, traversal, missing inputs and symlink aliases."""
    part = Path(name)
    require(
        part.parts and not part.is_absolute() and ".." not in part.parts,
        "Expected a workspace-relative directory.",
    )
    path = base / part
    require(path.resolve() == path, "Aliased workspace path.")
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    require(path.is_dir(), f"Missing restored directory: {part.name}")
    if private:
        st = path.stat()
        require(
            st.st_uid == os.geteuid() and not st.st_mode & 0o077,
            "Use owner-only private storage.",
        )
    return path


def parse(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser(
        "check", help="check the execution location without creating files"
    )
    report = commands.add_parser(
        "report", help="render in a new private review directory"
    )
    report.add_argument("--only", choices=["01", "02", "03", "04"])
    sources = commands.add_parser("sources")
    evidence = commands.add_parser("evidence")
    for step in (sources, evidence):
        step.add_argument(
            "--freeze", required=True, help=f"directory relative to {STREAMS}"
        )
    evidence.add_argument(
        "--custody", required=True, help=f"directory relative to {STREAMS}"
    )
    evidence.add_argument(
        "--store", action="append", default=[], help="extra relative object store"
    )
    evidence.add_argument(
        "--export", action="store_true", help="also export private index and tables"
    )
    return parser.parse_args(argv)


def build(root, args):
    base = workspace(root)
    if args.action == "check":
        return []
    location(root, "src/aai")
    location(root, "design")
    location(root, "results")
    cmd = [sys.executable, "-B", "-P", "-m", "aai." + args.action]
    if args.action == "report":
        location(root, "notebooks")
        for i in [args.only] if args.only else ("01", "02", "03", "04"):
            location(root, "results/n" + i)
        private = location(base, COURSE, create=True, private=True)
        review = location(private, "review", create=True, private=True)
        folder = tempfile.mkdtemp(dir=review, prefix="reports-")
        print("Review attempt", Path(folder).name, flush=True)
        return cmd + ["--review", folder] + (["--only", args.only] if args.only else [])

    storage = location(base, STREAMS)
    freeze = location(storage, args.freeze)
    cmd.extend(["--storage", storage, "--freeze", freeze])
    if args.action == "sources":
        private = location(base, COURSE, create=True, private=True)
        sources = private / "sources"
        sources.mkdir(mode=0o700)
        return cmd + ["--private", sources, "--output", location(root, "results/n01")]

    private = location(base, COURSE, private=True)
    cmd.extend(
        [
            "--sources",
            location(private, "sources", private=True),
            "--custody",
            location(storage, args.custody),
        ]
    )
    for store in args.store:
        cmd.extend(["--store", location(storage, store)])
    if args.export:
        evidence = private / "evidence"
        evidence.mkdir(mode=0o700)
        cmd.extend(["--private", evidence, "--output", location(root, "results/n02")])
    return cmd


def main():
    args = parse(sys.argv[1:])
    os.umask(0o077)
    try:
        command = build(ROOT, args)
        if command:
            os.environ.update(
                PYTHONPATH=str(ROOT / "src"),
                PYTHONNOUSERSITE="1",
                PYTHONDONTWRITEBYTECODE="1",
                MPLBACKEND="Agg",
            )
            os.execv(sys.executable, command)
        print(
            "Remote course workspace selected. Inputs and runtime still require verification."
        )
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
