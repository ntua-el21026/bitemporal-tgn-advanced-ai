"""The generated operands exercise matched branches without training or real exposure."""

import json
import unittest
from collections import Counter
from copy import deepcopy
from types import SimpleNamespace

from aai.acquire import inputs, observe
from aai.assignment import Cursor, Frame
from aai.design import read_design
from aai.evaluation import Point, queries
from aai.interventions import catalog, check_catalog, check_swaps, selected, swaps
from aai.operators import Event, generated
from aai.outcomes import Warmup
from aai.plan import Unit
from aai.readback import Event as Physical


class Matched(unittest.TestCase):
    def test_selected_swaps_reduction_and_absence(self):
        items = tuple(range(5, 14))
        case = SimpleNamespace(op=generated("M1", "mooc", 27611, 14, items), nodes=14)
        layout = queries((Point(20, 0, 5, 21),), items)
        endpoints = [(0, 5), (0, 6), (1, 7), (2, 8)] + [(0, 9)] * 8
        events = [
            Event(i, a, b, max(i, 4), max(i, 4), (1.0, 0.0, 0.0, 0.0))
            for i, (a, b) in enumerate(endpoints, 1)
        ]
        frame = SimpleNamespace(
            unit=Unit(
                "mooc", "M1", 27611, 7611, "node-correlated/higher", "intervention"
            ),
            positions=(0, 12),
            prefix="generated",
            dev=True,
            ordered=events,
            tick=lambda g: 21 if g else 4,
            queries=lambda g: layout,
        )
        self.assertEqual(selected(events), (2, 0))
        self.assertIsNone(swaps(case, frame, 0, []))
        self.assertEqual(check_swaps(None, frame, 0, []), [])
        pin = case.op.identity()
        record = json.loads(json.dumps(swaps(case, frame, 12, events)))
        self.assertEqual(pin, case.op.identity())
        rows = check_swaps(record, frame, 12, events)
        self.assertEqual(len(rows), 6)
        self.assertEqual([r["shared"] for r in rows], [False] * 3 + [True] * 3)
        self.assertEqual(rows[0]["affected"], 0)
        self.assertGreater(rows[3]["affected"], 0)
        self.assertGreater(rows[0]["conflicts"], 0)  # global insertion counter
        with self.assertRaises(ValueError):
            check_swaps(None, frame, 12, events)
        record["pairs"][1]["branch"]["trace"][2][1]["before"]["-1"]["cursor"] += 1
        with self.assertRaises(ValueError):
            check_swaps(record, frame, 12, events)

    def test_full_and_exhausted_catalogs(self):
        study = read_design()
        for ds, n, width in (("mooc", 102, 4), ("wikipedia", 115, 172)):
            with self.subTest(dataset=ds):
                items = tuple(range(5, n))
                spec = study.spec["streams"][ds]
                events = []
                for i in range(1, 22):
                    t = spec["t0"] + i
                    events.append(Physical(i, "a", "b", 0, 6, t, t, (0.0,) * width))
                op = generated("M1", ds, 27611, n, items)
                case = SimpleNamespace(
                    namespace="development",
                    model="M1",
                    op=op,
                    nodes=n,
                    events=events,
                    catalog=items,
                )
                unit = Unit(ds, "M1", 27611, 7611, "node-correlated/lower", "catalog")
                frame = Frame(study, unit, case)
                probe, _, layout = inputs(
                    frame, 0, Cursor(), "post", case, Warmup(()), set()
                )
                observed = observe([], layout, op, Counter(), Counter())
                probe["arms"] = {
                    name: deepcopy(observed) for name in ("D", "CP", "CA", "CH")
                }
                record = json.loads(
                    json.dumps(catalog(case, frame, 0, op.fork(), op.fork()))
                )
                rows = check_catalog(record, frame, 0, probe)
                self.assertEqual([r["arm"] for r in rows], ["D", "CA"])
                for row in rows:
                    self.assertEqual(row["sampled_size"], min(len(items), 101))
                    self.assertEqual(row["full_size"], len(items))
                    self.assertEqual(row["sampled_delta"], 0)
                    self.assertEqual(row["full_delta"], 0)
                    if ds == "mooc":
                        self.assertEqual(row["changed_scores"], 0)
                        self.assertEqual(row["full_rank"], row["sampled_rank"])
                record["arms"]["CA"]["requests"][0]["queries"][1]["mask"][0] = True
                with self.assertRaisesRegex(ValueError, "masks"):
                    check_catalog(record, frame, 0, probe)
