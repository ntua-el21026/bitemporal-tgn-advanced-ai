"""Small calculable controls for the crossed and sampled-calendar estimands."""

import json
import unittest
from types import SimpleNamespace

from test_outcomes import probe, scores

from aai.design import read_design
from aai.outcomes import reduce_probe
from aai.plan import Unit
from aai.statistics import GRID, _bootstrap, _directed_mass, crossed, grids, isolated


def miniature():
    """A six-group artificial frame with one stratum and a certainty at each end."""
    spec = {
        "analysis": {
            "bootstrap_draws": 2000,
            "bootstrap_seed": 27611,
            "percentiles": [2.5, 97.5],
        },
        "cohort": {"training_seeds": list(range(27611, 27616))},
        "diagnosis": {
            "arrival_seeds": list(range(7611, 7616)),
            "regimes": ["independent/lower", "node-correlated/lower"],
            "extension": {
                "dataset": "collegemsg",
                "model": "M1",
                "residual_per_stratum": [4],
                "draw_per_stratum": 2,
                "frame_groups": 6,
            },
        },
    }
    extension = [
        {
            "group_index": i,
            "queries": 1,
            "stratum": 0,
            "role": role,
            "inclusion_probability": prob,
            "window": "selected" if i in (1, 2) else "",
        }
        for i, role, prob in [
            (0, "original", "1"),
            (1, "sample", "1/2"),
            (2, "window_only", ""),
            (3, "sample", "1/2"),
            (5, "terminal", "1"),
        ]
    ]
    return SimpleNamespace(
        spec=spec,
        extension=extension,
        primary=[{"dataset": "collegemsg", "group_index": 0, "queries": 1}],
        roster=lambda role: [("collegemsg", "M1", 27611)],
    )


class Inference(unittest.TestCase):
    def test_equal_weight_independent_of_denominator_and_paired_draws(self):
        # A trace with mass 100 contributes 1/25, not 100/124.
        unequal = [[(100, 100)]] + [[(0, 1)] for _ in range(24)]
        self.assertAlmostEqual(_bootstrap(unequal, [0], False)["point"], 1 / 25)
        # One of two complete groups has no eligible weight. The hand-counted
        # draws use 10 seed indices followed by two blocks for each occurrence.
        result = _bootstrap([[(0, 0), (1, 1)] for _ in GRID], [0, 1], False)
        self.assertEqual(
            (result["attempted"], result["defined"], result["undefined"]),
            (2000, 476, 1524),
        )
        self.assertEqual(result["synchronized"]["defined"], 1538)
        self.assertIsNone(result["interval"])
        self.assertIsNone(result["omit_group"]["1"])
        self.assertEqual(result["seed_only"]["interval"], [1, 1])

    def test_common_support_and_incomplete_grid(self):
        series = {}
        for regime in ("independent/lower", "node-correlated/lower"):
            for key in GRID:
                p = probe(seed=key, regime=regime)
                if regime.startswith("node"):
                    p["arms"]["D"]["state"]["0"]["memory"][0] = 1.0
                series[Unit("collegemsg", "M1", *key, regime, "original")] = [
                    reduce_probe(p)
                ]
        result = list(grids(miniature(), series))
        json.dumps(result, allow_nan=False)
        (paired,) = [r for r in result if r["endpoint"] == "paired_state"]
        self.assertEqual((paired["point"], paired["interval"]), (0.25, [0.25, 0.25]))
        self.assertTrue(all(len(r["grid"]) == 25 for r in result))
        subset = {
            (u.training_seed, u.arrival_seed): v
            for u, v in series.items()
            if u.regime == "independent/lower"
        }
        del subset[GRID[-1]]
        missing = crossed(subset)
        self.assertEqual(missing["bounds"], [0.0, 1 / 25])
        self.assertIsNone(missing["point"])
        self.assertIsNone(missing["interval"])
        self.assertEqual(missing["grid"][-1]["reason"], "missing")
        unknown = crossed(subset, "delta", expected={0: 1, 1: 1})
        self.assertIsNone(unknown["bounds"])

    def test_directed_denominator(self):
        self.assertEqual(
            _directed_mass(read_design()),
            {"full": 8976, "original": 4488, "tail": 4488},
        )
        self.assertIsNone(_directed_mass(miniature()))

    def test_shared_design_variance_and_domains(self):
        frame = miniature()
        inputs = {}
        for key in GRID:
            groups = []
            for row in frame.extension:
                i = row["group_index"]
                p = probe(i, seed=key)
                p["schedule"] = "isolated" if i else "original"
                if i != 3:  # window-only group also differs, but carries no weight
                    p["arms"]["D"]["state"]["0"]["clock"] = 1
                for arm in p["arms"]:
                    scores(
                        p, arm, (-1.0, -1.0) if arm == "D" and i == 1 else (1.0, -1.0)
                    )
                groups.append(reduce_probe(p))
            inputs[key] = groups
        results = isolated(inputs, frame)
        # HT total = 1 + 2*1 + 2*0 + 1. X = 6*4, z = (1/24,0).
        # Correction 4**2 * (1-2/4) * var(z)/2. One shared draw, never /25.
        self.assertAlmostEqual(results["full"]["point"], 1 / 6)
        self.assertAlmostEqual(results["full"]["variance"], 1 / 288)
        self.assertAlmostEqual(results["original"]["point"], 1 / 4)
        self.assertAlmostEqual(results["tail"]["point"], 3 / 20)
        delta = isolated(inputs, frame, "delta")["full"]
        self.assertAlmostEqual(delta["point"], 1 / 6)
        self.assertAlmostEqual(delta["variance"], 1 / 72)
        # One more eligible query known independently at an unsampled group.
        direct = isolated(
            inputs,
            frame,
            "delta",
            known_denominator={"full": 7, "original": 1, "tail": 6},
        )["full"]
        self.assertAlmostEqual(direct["point"], 1 / 7)
        self.assertAlmostEqual(direct["variance"], 1 / 98)
        p = probe(1)
        p["schedule"] = "dense"
        with self.assertRaises(ValueError):
            isolated({GRID[0]: [reduce_probe(p)]}, frame)
        # With one sampled loss only the affected domains lose their estimates.
        inputs[GRID[-1]].pop(1)
        incomplete = isolated(inputs, frame)
        self.assertIsNone(incomplete["tail"]["point"])
        self.assertIsNotNone(incomplete["full"]["bounds"])
        self.assertEqual(incomplete["original"]["point"], 1 / 4)
