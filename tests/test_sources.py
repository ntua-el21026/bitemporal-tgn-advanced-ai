"""Small independent checks on the retrospective source calculations."""

import unittest
from datetime import UTC, datetime
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.sources import _boundaries, _write, calibration, panel_offsets


class TrainingCalibration(unittest.TestCase):
    def test_unique_starts_lower_medians_and_exact_units(self):
        # G=34 gives starts 0,1. The count 16 at the second start is lower.
        # Squared times give the shorter offset distances at the first start.
        ticks = [1_000_000_000_000_000_000 + i * i for i in range(34)]
        result = calibration(ticks, [99] + [1] * 33)
        self.assertEqual(
            result,
            {
                "train_groups": 34,
                "starts": 2,
                "m": 16,
                "p_lower": Fraction(1, 8),
                "p_higher": Fraction(5, 16),
                "d_lower": 4,
                "d_higher": 64,
                "L": 1024,
                "t0": ticks[0],
            },
        )
        self.assertIsInstance(result["p_lower"], Fraction)
        self.assertIsInstance(result["p_higher"], Fraction)
        self.assertEqual(calibration(range(400), [3] * 400)["starts"], 257)

    def test_reject_incomplete_or_inexact_groups(self):
        for ticks, sizes in (
            (range(32), [1] * 32),
            ([False, *range(1, 33)], [1] * 33),
            ([0.0, *range(1, 33)], [1] * 33),
            ([1, *range(1, 33)], [1] * 33),
            (range(33), [True] * 33),
            (range(33), [0] * 33),
        ):
            with self.assertRaises(ValueError):
                calibration(ticks, sizes)

    def test_disjoint_panels(self):
        self.assertEqual(panel_offsets(48), (0, 16, 32))
        self.assertEqual(panel_offsets(53), (0, 18, 37))
        with self.assertRaises(ValueError):
            panel_offsets(47)


class SourceBoundaries(unittest.TestCase):
    def test_tied_cutoff_and_paris_midnight(self):
        # Cumulative counts 13, 15, 17, 20 put the 70% cutoff inside the second group.
        self.assertEqual(_boundaries("mooc", range(4), [13, 2, 2, 3], 20), (1, 3))
        # The two times on Dec 3 UTC fall on different recording days in Paris.
        ticks = [
            int(datetime(2013, 12, day, hour, tzinfo=UTC).timestamp())
            for day, hour in ((1, 8), (2, 8), (3, 20), (3, 23), (4, 23))
        ]
        self.assertEqual(_boundaries("highschool2013", ticks, [1] * 5, 5), (3, 4))

    def test_reuse_identical_table(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "summary.csv"
            _write(path, [{"events": 10}])
            before = path.stat()
            _write(path, [{"events": 10}])
            self.assertEqual(path.stat().st_ino, before.st_ino)
            _write(path, [{"events": 11}])
            self.assertEqual(path.read_bytes(), b"events\n11\n")
