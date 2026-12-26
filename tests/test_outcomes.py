"""Generated decision probes, including the eight-query v1.3 paired counterexample."""

import json
import unittest
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace

from aai.descriptive import describe
from aai.evaluation import Point, queries
from aai.exposure import controls
from aai.outcomes import (
    ARMS,
    association,
    checked,
    compact,
    context,
    reduce_probe,
    runs,
    stratify,
    trace,
    validate,
)
from aai.statistics import crossed

EPS = 2**-20


def scores(p, arm, pair):
    q = p["queries"][0]
    values = {1: 0.0, 2: pair[0], 3: pair[1]}
    p["arms"][arm]["scores"] = [[values[i] for i in q["input"]["candidates"]]]


def probe(i=0, *, seed=(27611, 7611), regime="independent/lower", width=3):
    tick = i + 10
    (q,) = queries([Point(100 + i, 0, 1, tick)], range(1, width + 1))
    state = {
        str(n): {
            "memory": [0.0],
            "clock": 0,
            "incidence": [],
            "neighbors": [],
            "indexes": [],
            "messages": [-1, -1],
        }
        for n in range(width + 1)
    }
    state["-1"] = {"cursor": 3}
    access = {
        "reads": [0],
        "writes": [],
        "components": {"0": ["memory"]},
        "retrieved": {},
    }
    canonical = [[1, 1, 5], [2, 2, 2], [3, 3, 6]]
    actual = [[2, 2, 2], [1, 1, 5], [3, 3, 6]]
    arms = {}
    for key in ARMS:
        arms[key] = {
            "state": deepcopy(state),
            "scores": [[0.0] * width],
            "access": [access],
            "current": [0],
            "reads": [0],
            "updated": [1],
            "history": deepcopy(actual if key == "D" else canonical),
            "read_counts": {"0": i + 1},
            "write_counts": {"1": i + 1},
        }
    base = {
        "dataset": "collegemsg",
        "model": "M1",
        "training_seed": seed[0],
        "arrival_seed": seed[1],
        "group": i,
        "tick": tick,
        "phase": "post",
        "schedule": "original",
        "regime": regime,
        "nodes": width + 1,
        "catalog": list(range(1, width + 1)),
        "history": {"P": actual, "A": canonical, "H": canonical},
        "arms": arms,
        "queries": [asdict(q)],
        "heuristics": {"edgebank": [[0] * width], "frequency": [[0] * width]},
        "strata": [
            {
                "query_id": q.query_id,
                "repeat": False,
                "multiplicity": 1,
                "warm_source": 1,
                "warm_destination": 0,
                "tied": False,
            }
        ],
    }
    if width == 3:
        for key in ARMS:
            pair = (
                (-EPS, 0.0)
                if key == "D" or i < 3
                else (EPS, -EPS)
                if i < 6
                else (-EPS, -EPS)
            )
            scores(base, key, pair)
    return base


class Outcomes(unittest.TestCase):
    def test_display_and_compact(self):
        def series(p):
            return SimpleNamespace(
                post=[reduce_probe(p)],
                pre=[reduce_probe(p | {"phase": "pre"})],
                namespace="development",
            )

        parent = series(probe())
        isolated = series(probe(3) | {"schedule": "isolated"})
        data = describe(parent, 1)
        self.assertEqual(data["groups"][0]["delta"], 0)
        self.assertNotIn("query_id", json.dumps(data))
        for rule in ("edgebank", "frequency"):
            self.assertAlmostEqual(
                data["trace"][rule + "_minus_CA"],
                data["trace"][rule] - data["trace"]["CA"],
            )
        child = describe(isolated, 1, parent=parent)
        self.assertEqual(child["groups"][0]["gap_seconds"], 3)
        self.assertEqual(child["runs"], [])
        post = parent.post[0]
        cell = compact(post)
        self.assertEqual(
            crossed({(27611, 7611): [cell]}),
            crossed({(27611, 7611): [post]}),
        )
        with self.assertRaises(ValueError):
            crossed({(27611, 7611): [dict(cell)]})
        parent.post = [dict(post)]
        with self.assertRaises(ValueError):
            describe(parent, 1)

    def test_v13_four_arm_operands_and_rejections(self):
        raw = [probe(i) for i in range(8)]
        scores(raw[0], "CP", (-2 * EPS, 0.0))  # Tolerable drift, identical predicates.
        rows = [reduce_probe(p) for p in raw]
        estimate = trace(rows)
        self.assertAlmostEqual(estimate["D"], 2 / 3)
        self.assertAlmostEqual(estimate["CA"], 11 / 16)
        self.assertAlmostEqual(estimate["delta"], -1 / 48)
        p0, r0 = json.loads(json.dumps([raw[0], rows[0]], sort_keys=True))
        self.assertEqual(checked(p0, r0), rows[0])
        for substitution in [(-1.0, -1.0), (0.0, -EPS), (0.0, 0.0)]:
            altered = deepcopy(p0)
            scores(altered, "CP", substitution)
            with self.assertRaises(ValueError):
                reduce_probe(altered)
            with self.assertRaises(ValueError):
                checked(altered, r0)
        for fault in ("mask", "history", "missing", "invalid", "state"):
            altered = deepcopy(p0)
            if fault == "mask":
                altered["queries"][0]["mask"][0] = True
            elif fault == "history":
                altered["arms"]["CP"]["history"][1][0] = 200
            elif fault == "missing":
                del altered["arms"]["CH"]
            elif fault == "invalid":
                altered["arms"]["D"]["scores"][0][1] = float("nan")
            else:
                altered["arms"]["CP"]["state"]["0"]["memory"][0] = 1.0
            with self.assertRaises(ValueError):
                checked(altered, r0)
        with self.assertRaises(ValueError):
            validate(r0)
        rows[0]["queries"][0]["outcomes"]["CP"]["tied"].append(99)
        for run in (lambda: trace(rows), lambda: crossed({(27611, 7611): rows})):
            with self.assertRaises(ValueError):
                run()

    def test_pre_ingestion_backlog_and_cancellation(self):
        p = probe()
        p["phase"] = "pre"
        p["history"]["P"] = p["arms"]["D"]["history"] = p["arms"]["CP"]["history"] = []
        scores(p, "CP", (-EPS, -EPS))
        scores(p, "D", (-EPS, -EPS))
        r = reduce_probe(p)
        self.assertEqual(r["queued"], 3)
        self.assertAlmostEqual(r["backlog_sum"], 1 / 3)
        self.assertAlmostEqual(r["delta_sum"], 1 / 3)
        left, right, same = probe(0), probe(1), probe(2)
        scores(left, "D", (-EPS, -EPS))
        scores(right, "D", (EPS, -EPS))
        for k in ("CA", "CP"):
            scores(left, k, (EPS, -EPS))
            scores(right, k, (-EPS, -EPS))
        scores(same, "D", (-2 * EPS, 0.0))
        result = trace([reduce_probe(p) for p in (left, right, same)])
        self.assertTrue(result["cancellation"])
        self.assertEqual(
            (result["delta"], result["absolute"], result["score_only"]), (0.0, 1 / 3, 1)
        )

    def test_retrieval_only_change(self):
        raw = probe()
        for arm in raw["arms"].values():
            arc = deepcopy(arm["access"][0])
            arc["components"]["0"].append("neighbors")
            arc["retrieved"]["0"] = [1, 2]
            arm["access"] = [arc]
        self.assertEqual(reduce_probe(raw)["components"]["retrieved"], 0)
        raw["arms"]["D"]["access"][0]["retrieved"]["0"] = [2, 1]
        g = reduce_probe(raw)
        self.assertEqual(g["components"]["retrieved"], 1)
        self.assertTrue(g["queries"][0]["changed_read"])
        self.assertEqual(g["queries"][0]["reads"]["CA"], [[0, "retrieved"]])

    def test_tied_and_boundary_crossing(self):
        p = probe(width=34)
        q = p["queries"][0]["input"]
        self.assertEqual(q["chunks"][-1], (32, 34))
        self.assertNotEqual(q["candidates"][32], 1)
        p["arms"]["D"]["scores"][0][32] = 1.0
        result = reduce_probe(p)["queries"][0]
        self.assertEqual(result["outcomes"]["CA"]["top10"], 10 / 34)
        self.assertFalse(result["top10"]["exit"])
        self.assertEqual(result["outcomes"]["D"]["rank"], 18.0)
        self.assertLess(result["delta"], 0)
        self.assertEqual(
            trace([reduce_probe(probe(width=1))])["reason"], "zero_eligible_weight"
        )

    def test_state_coverage_censoring_and_association(self):
        series = []
        for i in range(5):
            p = probe(i)
            row = p["arms"]["D"]["state"]
            if i != 3:
                row["0"].update(memory=[1.0], clock=1)
            row["3"]["memory"] = [EPS]
            series.append(reduce_probe(p))
        g = series[0]
        self.assertEqual(
            (g["affected"], g["nodes"], g["exposed"], g["changed_reads"]), (1, 4, 2, 1)
        )
        self.assertEqual(g["patterns"], {"clock+memory": 1})
        self.assertEqual(g["errors"]["memory"]["inside"], 1)
        series[2] = None
        a, b = runs(series, 1)
        self.assertTrue(
            a["left_censored"] and a["missing_after"] and b["right_censored"]
        )
        self.assertEqual((a["decisions"], a["reads"], b["onset"]), (2, 1, (13, 14)))
        self.assertIsNone(association([0, 0], [1, 2])["rho"])
        self.assertEqual(association([2, 2, 1], [0, 0, 1])["rho"], -1.0)
        self.assertIn("mixed", [row["level"] for row in stratify([g])])
        p = probe()
        p["schedule"] = "isolated"
        with self.assertRaises(ValueError):
            runs([reduce_probe(p)], 1)

    def test_lawful_heuristics_and_strict_repeat(self):
        def event(i, t, a, b):
            return SimpleNamespace(event_id=i, src=a, dst=b, tick=t)

        warm = [event(1, 1, 0, 2)]
        # Missing earlier event 2 is a physical repeat only, never a lawful EdgeBank hit.
        events = [
            event(2, 2, 0, 1),
            event(3, 3, 0, 1),
            event(4, 3, 0, 3),
            event(5, 3, 0, 3),
        ]
        layout = queries(
            [Point(e.event_id, e.src, e.dst, e.tick) for e in events[1:]], range(1, 4)
        )
        heuristics, strata = context(warm, events, [], layout)
        self.assertEqual([s["repeat"] for s in strata], [True, False, False])
        self.assertEqual(
            heuristics["edgebank"][0], [int(i == 2) for i in layout[0].input.candidates]
        )
        examples = controls()
        self.assertTrue(examples["independent"]["independent"])
        self.assertEqual(examples["noncommuting"]["first_changed_read"]["event"], 2)
