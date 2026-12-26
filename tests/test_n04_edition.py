"""Small edition checks with no activation, predictor, or observed timing."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from aai.recovery import report
from aai.recovery.store import Store


class Support(unittest.TestCase):
    def test_denominators(self):
        row = {
            "family": "original",
            "unit": "node-correlated/higher",
            "disposition": "undefined",
            "verified": 1,
        }
        group = {
            "group": 5,
            "nodes": 4,
            "affected": 1,
            "eligible": 0,
            "weight": 0,
            "delta_sum": 0,
            "gains": 0,
            "losses": 0,
            "unchanged": 0,
            "tied_changed": 0,
        }
        trace = dict(group, state=0.25, delta=None)
        edition = SimpleNamespace(
            tables={
                row["unit"]: {"trace": trace, "groups": [group]},
                "search": {"extra": []},
            },
            plan=[
                row,
                {
                    "family": "intervention",
                    "unit": "search",
                    "member": "mooc/M1/27611",
                    "disposition": "absent",
                },
                {
                    "family": "intervention",
                    "unit": "other",
                    "member": "wikipedia/M1/27611",
                    "disposition": "missing",
                },
            ],
            grids=[],
        )
        data = {
            "pairs": [{"eligible": False}],
            "summary": [{"support": 0, "speedup": None}],
        }
        context = report._support(edition, data)
        self.assertEqual(context["rq1"]["observed"], 1)
        self.assertEqual(context["rq1"]["affected"], 1)
        self.assertEqual(context["rq1"]["nodes"], 4)
        self.assertEqual(context["rq2"]["matched"], 0)
        self.assertEqual(
            context["rq2"]["searches"], {"mooc": "absent", "wikipedia": "missing"}
        )
        self.assertEqual(context["rq3"]["observed"], 0)
        self.assertEqual(context["rq3"]["undefined"], 1)
        self.assertEqual(context["rq4"]["matched"], 0)
        print(
            "Generated state prevalence 1/4. No matched assignment, eligible rank or timing. Searches absent and missing."
        )
        group.update(eligible=1, weight=1, gains=1, delta_sum=0.5)
        row["disposition"] = "valid"
        trace.update(group, D=1.0, CA=0.5, gain=0.5, loss=0.0, delta=0.5)
        self.assertEqual(report._support(edition, data)["rq3"]["gains"], 1)
        trace["delta"] = -0.5
        with self.assertRaisesRegex(ValueError, "signed MRR"):
            report._support(edition, data)

    def test_private_predecessor(self):
        with TemporaryDirectory() as tmp:
            store = Store(Path(tmp), "development", create=True)
            folder = store.root / "tables"
            report.issue(store, folder)
            self.assertEqual(
                report.open_report(folder, development=True)["namespace"], "development"
            )
            with self.assertRaises(ValueError):
                report.open_report(folder)
            path = folder / "edition.json"
            original = path.read_bytes()
            path.write_bytes(
                report.canonical(json.loads(original) | {"predecessor": "unrelated"})
            )
            with self.assertRaisesRegex(ValueError, "predecessor"):
                report.open_report(folder, development=True)
            path.write_bytes(original)
            path = folder / "n03/history/n02/targets.csv"
            path.write_bytes(path.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "stale historical edition"):
                report.open_report(folder, development=True)
            print(
                "Generated private issue. Public access, mismatched predecessor and stale historical table rejected."
            )
