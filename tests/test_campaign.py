"""One bounded registered worker covers interruption, lineage, and table integrity."""

import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from aai.admission import generated
from aai.assignment import parameters
from aai.design import read_design
from aai.displays import figures
from aai.journal import Journal
from aai.plan import plan, ready
from aai.publication import open_edition, reduce_store
from aai.worker import Worker


class Campaign(unittest.TestCase):
    def test_population(self):
        study = read_design()
        p = plan(study)
        self.assertEqual(
            Counter(u.family for u in p.values()),
            {
                "original": 1000,
                "controls": 100,
                "one_factor": 14,
                "intervention": 2,
                "catalog": 6,
                "isolated": 110,
                "dense": 110,
            },
        )
        self.assertEqual(
            len({u.assignment for u in p.values() if u.family == "original"}), 60
        )
        ext = [u for u in p.values() if u.family == "isolated"]
        ready_work = list(
            ready(study, {u.member for u in ext}, {u.parents[0] for u in ext}, set())
        )
        self.assertEqual(
            sum(
                r["estimated_requests"]
                for r in ready_work
                if p[r["key"]].family == "isolated"
            ),
            31680,
        )
        for u in p.values():
            if u.family != "one_factor":
                continue
            base = parameters(study, p[u.parents[0]])
            v = parameters(study, u)
            self.assertEqual(
                {k for k in base if base[k] != v[k]},
                set() if u.variant == "within_window_shuffle" else {u.variant[0]},
            )

    def test_committed_prefix_and_discarded_children(self):
        study = read_design()
        units = plan(study)
        origin = units["collegemsg/M1/27611:controls:tie_only:7611:-"]
        child = next(
            u
            for u in units.values()
            if u.family == "isolated" and u.parents == (origin.key,)
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = Journal(root, "development", True)
            case = generated("M1", "collegemsg")
            w = Worker(study, case, store)
            with self.assertRaises(FileNotFoundError):
                w.execute(child, [2])
            self.assertEqual(w.execute(origin, limit=1), 1)
            first = store.path(origin, 0).read_bytes()
            # New reader, same admitted predictor, no duplicate at the restart.
            w = Worker(study, case, Journal(root, "development"))
            self.assertEqual(w.execute(origin), 3)
            self.assertEqual(first, store.path(origin, 0).read_bytes())
            series = w.read(origin)
            self.assertGreater(series.pre[1]["queued"], 0)
            self.assertTrue(series.boundaries[20]["cursor"]["pending"])
            self.assertEqual(w.execute(child, [1, 21]), 2)
            self.assertEqual(w.read(origin).seal, series.seal)
            self.assertEqual(
                [g["group"] for g in w.read(child, partial=True).post], [1, 21]
            )
            out = root / "tables"
            stats = reduce_store(study, units, root, True, out, origin.key)
            self.assertEqual(stats["verified"], 1)
            self.assertEqual(stats["dispositions"]["partial"], 1)
            view = open_edition(study, out, development=True)
            with self.assertRaises(ValueError):
                open_edition(study, out)
            view.tables[origin.key]["trace"]["delta"] = 0.5
            with self.assertRaises(ValueError):
                list(figures(view, study))
            data = json.loads((out / "estimates.json").read_text())
            data["tables"][origin.key]["trace"]["state"] = 0
            (out / "estimates.json").write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                open_edition(study, out, development=True)
            # Even an intact group from the same signed store cannot replace its parent.
            store.path(origin, 12).write_bytes(first)
            with self.assertRaises(ValueError):
                w.read(child, partial=True)
            stats = reduce_store(study, units, root, True, out, origin.key)
            self.assertEqual(stats["verified"], 0)
            self.assertEqual(stats["withheld"], 2)
            self.assertFalse(open_edition(study, out, development=True).tables)
