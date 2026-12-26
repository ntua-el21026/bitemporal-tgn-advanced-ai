"""One partial sibling set on two independently verified and continued boundaries."""

import json
import os
import resource
import unittest
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from unittest.mock import patch

from aai import publication
from aai.admission import generated
from aai.design import read_design
from aai.fleet import capsule
from aai.journal import Journal, atomic, encode, private_dir
from aai.lineage import digest
from aai.worker import Worker

MEMBER = "collegemsg/M1/27611"
UNITS = [
    MEMBER + ":" + family + ":tie_only:7611:-" for family in ("controls", "isolated")
]
CHILDREN = (13, 14, 15, 21)


def _reader(w, units, direct):
    def separate(u, parents, *, prepared):
        return lambda g: w._walk(u, parents, partial=True, only=g, prepared=prepared)

    counts = Counter()
    review = publication._Review(admitted={MEMBER})
    read = Path.read_bytes
    journal = w.journal
    parent = journal.folder(units[0])

    def measured(path):
        data = read(path)
        if path.suffix == ".group":
            counts["parent" if path.parent == parent else "child"] += 1
        counts["bytes"] += len(data)
        return data

    manager = patch.object(w, "isolated_reader", separate) if direct else nullcontext()
    with manager, patch.object(Path, "read_bytes", measured):
        start = perf_counter_ns()
        publication._review_member(w, units, review)
        elapsed = perf_counter_ns() - start
    return review, {
        "elapsed_ns": elapsed,
        "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "reads": counts,
        "network_bytes": 0,
        "result": digest([review.tables, review.fragments, review.status]),
    }


class Readback(unittest.TestCase):
    def test_sibling_readback(self):
        study = read_design()
        with TemporaryDirectory() as tmp:
            path = os.environ.get("AAI_WORK_REVIEW")
            folder = private_dir(Path(path or tmp))
            if path:
                key = json.loads((folder / "inputs.json").read_text())["case"]
                j = Journal(folder / "shared", "development")
                case = capsule.install(j, key, MEMBER)
            else:
                j = Journal(folder, "development", True)
                case = generated("M1", "collegemsg")
            w = Worker(study, case, j)
            units = [w.units[k] for k in UNITS]
            if not path:
                w.execute(units[0])
                w.execute(units[1], CHILDREN)
            baseline, direct = _reader(w, units, True)
            review, batch = _reader(w, units, False)
            self.assertFalse(review.errors)
            self.assertEqual(baseline, review)
            self.assertEqual(review.status[UNITS[1]]["verified"], 4)
            self.assertEqual(direct["reads"]["child"], batch["reads"]["child"])
            self.assertEqual(direct["reads"]["parent"] - batch["reads"]["parent"], 4)
            evidence = {"direct": direct, "batch": batch}
            if path:
                atomic(folder / "predecessors.json", encode(evidence), new=True)
            out = folder / "edition"
            start = perf_counter_ns()
            publication._write(
                study,
                w.units,
                out,
                review.admitted,
                review.status,
                review.tables,
                [],
                "development",
                fragments=review.fragments,
            )
            written = perf_counter_ns()
            edition = publication.open_edition(study, out, development=True)
            opened = perf_counter_ns()
            edition.validate()
            checked = perf_counter_ns()
            self.assertEqual(digest(edition.fragments), digest(review.fragments))
            if path:
                atomic(
                    folder / "reopen.json",
                    encode(
                        {
                            "write_ns": written - start,
                            "open_ns": opened - written,
                            "validate_ns": checked - opened,
                            "retained_bytes": sum(
                                p.stat().st_size for p in out.rglob("*") if p.is_file()
                            ),
                            "estimate_bytes": (out / "estimates.json").stat().st_size,
                            "peak_kib": resource.getrusage(
                                resource.RUSAGE_SELF
                            ).ru_maxrss,
                            "network_bytes": 0,
                        }
                    ),
                    new=True,
                )
            # Substitution of one child must leave its siblings intact.
            damaged = j.path(units[1], 14)
            good = j.path(units[1], 15)
            raw = Path.read_bytes
            with patch.object(
                Path, "read_bytes", lambda p: raw(good if p == damaged else p)
            ):
                result = publication._Review(admitted={MEMBER})
                publication._review_member(w, units, result)
                self.assertEqual(result.withheld, {(UNITS[1], 14)})
                self.assertEqual(result.status[UNITS[1]]["verified"], 3)
