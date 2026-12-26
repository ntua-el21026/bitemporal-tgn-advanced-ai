"""Resumption may not reconstruct missing authorization dependencies."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.admission import generated
from aai.design import read_design
from aai.journal import Journal
from aai.worker import Worker


class RestartDependency(unittest.TestCase):
    def test_missing_immutable_member(self):
        with TemporaryDirectory() as work:
            root = Path(work)
            case = generated("M2", "mooc")
            worker = Worker(read_design(), case, Journal(root, "development", True))
            unit = worker.units["mooc/M2/27611:controls:no_delay:-:-"]
            worker.execute(unit, limit=1)
            series = worker.read(unit, partial=True)
            self.assertEqual(len(series.pins), 1)
            first = next(iter(series.pins))
            before = worker._open(unit, series, first)
            self.assertEqual(before.live.identity(), series.boundaries[first]["pin"])
            member = worker.journal.base / "immutable" / case.key
            member.rename(member.with_suffix(".missing"))
            reopened = Worker(read_design(), case, Journal(root, "development"))
            with self.assertRaises(FileNotFoundError):
                reopened.execute(unit)
            self.assertFalse(member.exists())
