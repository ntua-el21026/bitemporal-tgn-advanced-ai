"""Reconstruct selected historical members in an isolated remote workspace."""

import argparse
import os
import sys
from hashlib import file_digest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import course_run as course


def verify(path, root, size, key):
    """Check all bytes of an immutable native payload, including reused stores."""
    course.require(
        path.is_relative_to(root)
        and path.resolve(strict=True) == path
        and path.is_file(),
        "Unexpected payload location.",
    )
    before = path.stat()
    course.require(before.st_size == size, "Payload size mismatch.")
    with path.open("rb") as stream:
        actual = file_digest(stream, "sha256").hexdigest()
    after = path.stat()
    course.require(
        actual == key
        and os.path.samestat(before, after)
        and before.st_ctime_ns == after.st_ctime_ns,
        "Changed or unauthenticated payload.",
    )


def scientific(summary):
    """Exclude only the two host-dependent fields from edition comparison."""
    identity = summary["identity"].copy()
    identity.pop("freeze")
    locator, size, _, _, _ = identity.pop("database")
    identity["database"] = [Path(locator).name, size]
    return {**summary, "identity": identity}


def verify_member(previous, rebuilt, storage):
    """Compare frozen lineage, then authenticate every resolved reference."""
    for field in ("sources", "parents", "s0_target", "observation"):
        course.require(previous[field] == rebuilt[field], f"Changed {field}.")
    course.require(
        not previous["failures"] and not rebuilt["failures"],
        "Selected member lacks complete support.",
    )
    old = previous["files"]
    new = rebuilt["files"]
    course.require(old.keys() == new.keys(), "Changed member stages.")
    checked = 0
    for stage, files in old.items():
        course.require(files.keys() == new[stage].keys(), "Changed stage inputs.")
        for name, reference in files.items():
            item = new[stage][name]
            course.require(
                item["paths"]
                and all(item[k] == reference[k] for k in ("bytes", "key")),
                "Missing or changed member commitment.",
            )
            for path in item["paths"]:
                verify(Path(path), storage, item["bytes"], item["key"])
            checked += 1
    course.require(checked > 0, "Empty member.")
    return checked


def rebuild(root, args):
    base = course.workspace(root)
    storage = course.location(base, course.STREAMS)
    archived = course.location(base, "archive-index", private=True)
    freeze = course.location(storage, args.freeze)
    custody = course.location(storage, args.custody)
    stores = [course.location(storage, item) for item in args.store]
    course.location(root, "src/aai")
    course.location(root, "design")
    sys.path.insert(0, str(root / "src"))
    from aai import evidence, sources
    from aai.retrieval import Index, member

    previous = Index.open(archived)
    selected = sorted({member(text) for text in args.member})
    course.require(
        all(m in previous.roles["baseline"] for m in selected),
        "Unknown baseline member.",
    )
    register = evidence.read(freeze / "freeze.json", sources.FREEZE)
    design = sources.source_design()
    target = base / course.COURSE
    # Exclusive creation protects archived and partially built editions.
    target.mkdir(mode=0o700)
    folder = target / "sources"
    folder.mkdir(mode=0o700)
    commitments = {}
    receipt = {"version": 1, "sources": {}, "members": {}}
    for name in sorted({m[0] for m in selected}):
        old = evidence.current_summary(archived / "sources", name)
        binding = register["datasets"][name]
        sha = binding["processed_sha256"]
        path = storage / "processed" / f"{name}-pcore-full-v1" / (sha + ".sqlite")
        sources._sealed(path)
        physical = sources._identity(path)
        verify(path, storage, old["identity"]["database"][1], sha)
        scan = sources._one(name, storage, freeze, register, design, folder)
        course.require(
            scan["identity"]["database"] == physical
            and sources._digest(scientific(old)) == sources._digest(scientific(scan)),
            "Changed scientific projection.",
        )
        commitments[name] = sources._digest(scan)
        receipt["sources"][name] = {
            "previous": sources._digest(old),
            "current": commitments[name],
            "database": sha,
            "bytes": physical[1],
        }
    sources._write(
        folder / "index.json",
        {
            "version": 2,
            "design": design["spec"]["id"],
            "freeze_sha256": sources.FREEZE,
            "sources": [n + ".json" for n in commitments],
            "summaries": commitments,
            "missing_or_invalid": {
                n: "outside restoration scope"
                for n in register["datasets"]
                if n not in commitments
            },
        },
    )
    evidence.report(
        storage,
        custody,
        freeze,
        folder,
        extra_stores=stores,
        private=target / "evidence",
        output=target / "tables",
    )
    current = Index.open(target)
    for ident in selected:
        course.require(previous.ids[ident] == current.ids[ident], "Changed target.")
        count = verify_member(previous.row(ident), current.row(ident), storage)
        receipt["members"]["/".join(map(str, ident))] = count
    receipt["previous_inventory"] = sources._digest(previous.inventory)
    receipt["inventory"] = sources._digest(current.inventory)
    sources._write(target / "restored.json", receipt)
    print(
        "Verified",
        len(selected),
        "members. Production and numerical gates remain separate.",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--member", action="append", required=True, metavar="DATASET/MODEL/SEED"
    )
    for option in ("freeze", "custody"):
        parser.add_argument(
            "--" + option, required=True, help=f"directory relative to {course.STREAMS}"
        )
    parser.add_argument(
        "--store", action="append", default=[], help="extra relative object store"
    )
    os.umask(0o077)
    try:
        rebuild(course.ROOT, parser.parse_args())
    except (OSError, ValueError, KeyError) as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
