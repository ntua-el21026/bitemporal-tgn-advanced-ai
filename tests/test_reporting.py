"""Small regression checks on the released operands, with all mutations kept in memory."""

import csv
import unittest
from pathlib import Path
from unittest.mock import patch

from aai.analysis import (
    calibration_checks,
    check_native,
    coverage,
    selection_checks,
    source_checks,
    targets,
)
from aai.design import read_design
from aai.evidence import pair_table, table
from aai.report import read_table


def rows(name):
    with (Path("results") / f"{name}.csv").open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


class Reporting(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.study = read_design()
        cls.sources = rows("n01/sources")
        cls.observations = rows("n02/targets")
        cls.index = targets(cls.study, cls.observations, cls.sources)

    def test_exhibits_and_denominators(self):
        source_checks(self.study, self.sources, rows("n01/splits"), rows("n01/ties"))
        calibration_checks(
            self.study,
            rows("n01/calibration"),
            rows("n01/panels"),
            rows("n01/schedules"),
        )
        histories = selection_checks(rows("n02/epochs"), self.index)
        self.assertEqual(
            set(histories), {k for k, r in self.index.items() if r["selected_epoch"]}
        )
        for role in ("baseline", "diagnosis", "recovery"):
            group = [r for r in self.observations if r[role]]
            declared, complete, supported, accessible, admitted = coverage(group)
            self.assertEqual(declared, len(self.study.roster(role)))
            self.assertEqual(complete, declared)
            self.assertLessEqual(accessible, supported)
            self.assertEqual(admitted, 0)
        pairs = list(pair_table(self.study, self.observations))
        self.assertEqual(
            table("pairs", pairs), Path("results/n02/pairs.csv").read_bytes()
        )

    def test_loss_of_one_operand_removes_mean_only_for_its_pair(self):
        group = [dict(r) for r in self.observations]
        before = list(pair_table(self.study, group))
        key = ("collegemsg", "M1", 27611)
        row = next(
            r for r in group if (r["dataset"], r["model"], int(r["seed"])) == key
        )
        row.update(accessible=0, input_status="missing", rows_local=0)
        # Losing detailed rows alone leaves the independently supported scalar.
        access = list(pair_table(self.study, group))
        row.update(metric_status="missing", mrr="", pcore_local=0)
        after = list(pair_table(self.study, group))
        changes = [
            (x, y, z) for x, y, z in zip(before, access, after, strict=True) if x != z
        ]
        self.assertEqual(len(changes), 1)
        x, y, z = changes[0]
        self.assertEqual((x["complete"], y["complete"], z["complete"]), (5, 5, 5))
        self.assertEqual((x["supported"], y["supported"], z["supported"]), (5, 5, 4))
        self.assertEqual(x["mean_mrr"], y["mean_mrr"])
        self.assertIsNone(z["mean_mrr"])

    def test_native_boundaries(self):
        records = rows("n02/native")
        check_native(records)
        records[0]["value"] = "inf"
        with self.assertRaisesRegex(ValueError, "native metrics"):
            check_native(records)
        records = rows("n02/native")
        next(r for r in records if r["status"] == "pending")["value"] = "0"
        with self.assertRaisesRegex(ValueError, "unfinished native result"):
            check_native(records)

    def test_incomplete_or_corrupt_tables(self):
        with patch("aai.report.note") as note:
            self.assertEqual(
                read_table(Path("results"), "unavailable", "dataset", "dataset"), []
            )
            note.assert_called_once()
        raw = rows("n02/targets")
        with self.assertRaisesRegex(ValueError, "eligible roster"):
            targets(self.study, raw[:-1], self.sources)
        next(r for r in raw if r["mrr"])["mrr"] = "nan"
        with self.assertRaisesRegex(ValueError, "weighted support"):
            targets(self.study, raw, self.sources)
        epochs = rows("n02/epochs")
        del epochs[0]
        with self.assertRaisesRegex(ValueError, "recorded checkpoint"):
            selection_checks(epochs, self.index)
