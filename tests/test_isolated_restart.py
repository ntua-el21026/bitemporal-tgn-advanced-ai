"""Fresh-process restart and independent isolated predecessor audits."""

import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns

from aai.admission import generated
from aai.design import read_design
from aai.fleet import packages
from aai.journal import Journal
from aai.lineage import digest
from aai.worker import Worker

KEY = "collegemsg/M1/27611:{}:independent/lower:7611:-"


def _worker(path, *, create=False, prefixes=True):
    study = read_design()
    # Force overlapping late insertions in this generated calendar.
    study.spec["streams"]["collegemsg"]["lower"]["p"] = [1, 2]
    return Worker(
        study,
        generated("M1", "collegemsg"),
        Journal(path, "development", create),
        prefixes=prefixes,
    )


def _prepare(path):
    worker = _worker(path, create=True)
    original = worker.units[KEY.format("original")]
    for control in original.parents:
        worker.execute(worker.units[control])
    worker.execute(original)
    worker.execute(worker.units[KEY.format("dense")], limit=16)


class IsolatedRestart(unittest.TestCase):
    def test_deep_resume_and_isolated_predecessor(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "ordered"
            root.mkdir(mode=0o700)
            subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), str(root)], check=True
            )
            worker = _worker(root)
            dense = worker.units[KEY.format("dense")]
            worker.execute(dense, limit=17)
            self.assertEqual(worker.depths, [7])
            self.assertEqual(worker.metrics["continuous_resumes"], 0)
            self.assertEqual(worker.metrics["audit_CA_calls"], 7)
            self.assertGreater(worker.metrics["audit_CA_incompatible"], 0)
            self.assertEqual(len(worker.read(dense, partial=True).pins), 17)

            child = worker.units[KEY.format("isolated")]
            parent = worker.read(worker.units[child.parents[0]])
            base = shutil.copytree(root, root.parent / "cold")
            reference = _worker(base, prefixes=False)
            reference.execute(child, (14, 22))
            binding = packages.Binding(worker.version, worker.case.key, parent.seal)
            end = time_ns() + 300 * 10**9
            limits = packages.Limits(
                lease_ns=end,
                stop_ns=end,
                collect_ns=end + 10**9,
                reserve_ns=10**9,
                child_ns=10**9,
                memory=8 << 30,
                child_memory=64 << 20,
                retained=32 << 20,
                packet=1 << 20,
                temporary=2 << 20,
                queries=3,
            )
            for group, first, before, after in ((14, 13, 12, 20), (22, 21, 20, None)):
                offered = len(worker.frame(child).groups[group])
                part = packages.Batch(f"{child.key}#{first}", 2, ((group, offered),))
                package = packages.Package(
                    child.member, child.key, parent.key, before, after, (part,)
                )
                worker.metrics.clear()
                saved = packages.execute(worker, package, limits, binding)
                self.assertEqual(saved["queries"], offered)
                valid, missing, rejected = packages.verify(
                    worker, package, limits, binding
                )
                self.assertEqual((len(valid), missing, rejected), (1, [], {}))
                if after is None:
                    self.assertEqual(worker.metrics["audit_CA_calls"], 2)
                    self.assertGreater(worker.metrics["audit_CA_reused"], 0)
                actual = worker.journal.load(child, group)[0]
                self.assertEqual(actual["isolation"]["successor"], after)
                other = reference.journal.load(child, group)[0]
                for key in ("pre", "post", "exposure", "isolation", "boundary"):
                    self.assertEqual(digest(actual[key]), digest(other[key]))


if __name__ == "__main__":
    _prepare(Path(sys.argv[1]))
