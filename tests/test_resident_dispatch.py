"""Generated rolling grants preserve every registered boundary and child identity."""

import shutil
import unittest
from itertools import accumulate
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.admission import generated
from aai.design import read_design
from aai.fleet import budget, continuation, graph, resident
from aai.journal import Journal
from aai.worker import Worker


class ResidentDispatch(unittest.TestCase):
    def test_contiguous_anchors_after_interruption(self):
        for total, width, prefix, ends in (
            (293, 32, 0, [*range(25, 282, 32), 293]),
            (31, 9, 0, [9, 17, 25, 31]),
            (12, 9, 0, [9, 12]),
            (31, 9, 12, [17, 25, 31]),
            (31, 9, 18, [25, 31]),
        ):
            groups = list(range(total))
            task = {"family": "dense", "groups": groups, "exclusive": False}
            slot = {"align_restart": True, "chunk": width}
            pieces = list(budget.segments(task, slot, groups[prefix:]))
            self.assertEqual(
                list(accumulate(map(len, pieces), initial=prefix))[1:], ends
            )
            self.assertEqual([g for piece in pieces for g in piece], groups[prefix:])
            self.assertLessEqual(max(map(len, pieces)), width)
        with self.assertRaises(ValueError):
            list(budget.segments(task, slot, groups[1:3]))

    def test_disjoint_grants(self):
        study = read_design()
        case = generated("M1", "collegemsg")
        key = "collegemsg/M1/27611:isolated:independent/lower:7615:-"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            origin = root / "origin"
            origin.mkdir(mode=0o700)
            source = Worker(study, case, Journal(origin, "development", True))
            unit = source.units[key]
            parent = source.units[unit.parents[0]]
            for control in parent.parents:
                source.execute(source.units[control])
            source.execute(parent)
            package = None
            telemetry = {}
            for n, g in enumerate([1, 9]):
                owner = shutil.copytree(origin, root / str(g))
                grant = {
                    "standing": "placement",
                    "decision": "placement",
                    "lane": "worker",
                    "boot": "boot",
                    "runtime": "cpu",
                    "admission": case.key,
                    "task": {
                        "family": "isolated",
                        "unit": key,
                        "key": f"{key}#{g}",
                        "groups": [g],
                        "parents": [parent.key],
                        "profile": "cut-1",
                    },
                    "generation": 1,
                    "resident_width": 2,
                }
                package = resident.Package.next(package, grant)
                self.assertEqual(len(package.ids), n + 1)
                journal = Journal(owner, "development")
                worker = continuation.reader(
                    owner, study, case, journal, package=package
                )
                with resident.service(telemetry):
                    worker.execute(unit, (g,))
                self.assertTrue(telemetry["complete"])
                independent = Worker(study, case, journal)
                reference = independent.read(parent)
                result = independent.isolated_reader(unit, [reference])(g)
                self.assertEqual(set(result.pins), {g})
                self.assertEqual(reference.seal, package.series[parent.key].seal)
            self.assertEqual(telemetry["request_calls"], 2)
            self.assertEqual(telemetry["successor_calls"], 2)
            self.assertIsNot(resident.Package.next(package, grant), package)
            path = journal.path(parent, next(iter(reference.pins)))
            path.write_bytes(path.read_bytes()[:-1])
            with self.assertRaises(ValueError):
                worker.read(parent)

    def test_production_shape_disjoint_rolling_intervals(self):
        jobs = graph.compile_plan()
        packages = {}
        for task in jobs.values():
            if task["family"] != "isolated":
                continue
            grant = {
                "standing": "placement",
                "decision": "placement",
                "lane": "worker",
                "runtime": "cpu",
                "admission": task["member"],
                "boot": "boot",
                "generation": 1,
                "resident_width": 4,
                "task": task,
            }
            group = task["unit"], task["profile"]
            packages[group] = resident.Package.next(packages.get(group), grant)
        self.assertTrue(any(len(p.ids) == 4 for p in packages.values()))
