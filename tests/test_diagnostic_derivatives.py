"""Small counterexamples at the offline release boundary."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from test_outcomes import probe
from test_statistics import miniature

from aai.descriptive import describe
from aai.design import read_design
from aai.displays import _export, _panel, _panels
from aai.outcomes import compact, reduce_probe, runs
from aai.plan import Unit, plan
from aai.publication import _record, _write, history_files, history_rows, open_edition
from aai.statistics import GRID, _primary_mass, crossed, grids, reconcile


def trajectory(items):
    return SimpleNamespace(
        pre=[reduce_probe(p | {"phase": "pre"}) for p in items],
        post=[reduce_probe(p) for p in items],
        namespace="development",
    )


class Derivatives(unittest.TestCase):
    def test_partition_access_and_gap(self):
        items = [probe(i) for i in range(4)]
        for p in (items[0], items[2]):
            row = p["arms"]["D"]["state"]
            row["0"].update(incidence=[2, 1], memory=[1.0])
            row["1"]["incidence"] = [2, 1]
            row["2"]["clock"] = 1
            p["arms"]["D"]["access"] = [
                p["arms"]["D"]["access"][0] | {"retrieved": {"0": [1]}}
            ]
        series = trajectory(items)
        t = describe(series, 1)["trace"]
        self.assertEqual(
            (t["incidence_only"], t["other"], t["overlap"], t["affected"]), (2, 4, 2, 6)
        )
        self.assertEqual(t["lookup_count"], t["lookup_support"])
        self.assertNotIn("previous_item", t["fields"])
        first, _, third, _ = series.post
        rows = runs([first, None, third], 1, decompose=True)
        self.assertEqual(
            {r["measure"] for r in rows},
            {"union", "incidence_only", "other", "overlap", "lookup"},
        )
        self.assertTrue(
            all(r["return_interval"] is None and r["onset"] is None for r in rows)
        )
        lookup = [
            r for r in runs(series.post, 1, decompose=True) if r["measure"] == "lookup"
        ]
        self.assertTrue(lookup[0]["missing_after"] and lookup[1]["missing_before"])

    def test_missing_everywhere(self):
        study = read_design()
        sources = history_rows(history_files(), "n01/sources.csv")
        masses = {ds: _primary_mass(study, ds, sources) for ds in study.spec["streams"]}
        self.assertEqual(sum(map(len, masses.values())), 48)
        self.assertEqual(
            {d: sum(v.values()) for d, v in masses.items()},
            {"collegemsg": 5, "mooc": 43, "wikipedia": 13},
        )
        m = masses["collegemsg"]
        observed = {
            key: [reduce_probe(probe(seed=key) | {"group": i}) for i in list(m)[:-1]]
            for key in GRID
        }
        row = crossed(observed, "delta", expected=m, eligible_mass=m)
        self.assertEqual(row["bounds"], [-0.2, 0.2])
        self.assertIsNone(row["point"])
        self.assertIsNone(row["interval"])
        self.assertTrue(
            all(
                r["missing_mass"] == 1 and r["reason"] == "incomplete"
                for r in row["grid"]
            )
        )

    def test_prefix_has_no_full_estimate(self):
        study = read_design()
        units = plan(study)
        u = next(
            u
            for u in units.values()
            if u.family == "controls" and u.regime == "tie_only"
        )
        p = probe(regime=u.regime)
        p["arms"]["D"]["state"]["0"].update(incidence=[2, 1])
        series = trajectory([p])
        series.seal, series.extra, series.exposures = "generated", [], [{}]
        series.mapping = {"nominal": {}, "disorder": {}}
        row = _record(series, study, u, {}, partial=True)
        self.assertFalse(row["trace"])
        self.assertTrue(all(r["missing_after"] for r in row["runs"]))
        status = {u.key: {"disposition": "partial", "acquired": 1, "verified": 1}}
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            _write(
                study,
                units,
                folder,
                {u.member},
                status,
                {},
                [],
                "development",
                fragments={u.key: row},
            )
            e = open_edition(study, folder, development=True)
            self.assertFalse(e.tables)
            panel = next(
                axes
                for name, _, _, axes in _panels(e.tables, e.fragments)
                if name == "F09"
            )
            self.assertEqual(panel[0][-1], [(1, 0, "Gap")])
            row["groups"][0]["group"] = 12
            _write(
                study,
                units,
                folder,
                {u.member},
                status,
                {},
                [],
                "development",
                fragments={u.key: row},
            )
            with self.assertRaisesRegex(ValueError, "partial evidence"):
                open_edition(study, folder, development=True)

    def test_derivatives_cannot_diverge_from_groups(self):
        study = miniature()
        series, records = {}, {}
        for regime in study.spec["diagnosis"]["regimes"]:
            for key in GRID:
                u = Unit("collegemsg", "M1", *key, regime, "original")
                p = probe(seed=key, regime=regime)
                if regime.startswith("node"):
                    p["arms"]["D"]["state"]["0"]["incidence"] = [2, 1]
                observation = trajectory([p])
                series[u] = [compact(observation.post[0])]
                records[u.key] = describe(observation, 1)
        units = {u.key: u for u in series}
        rows = list(grids(study, series))
        paired = next(r for r in rows if r["endpoint"] == "paired_state")
        self.assertEqual(paired["point"], 0.25)
        self.assertEqual(
            next(r for r in rows if r["endpoint"] == "paired_other")["point"], 0
        )
        self.assertEqual(
            next(r for r in rows if r["endpoint"] == "paired_incidence_only")["point"],
            0.25,
        )

        def check():
            reconcile(study, units, records, {}, rows, ())

        check()
        for row, field, new in [
            (paired, "point", 0.125),
            (paired["grid"][0], "denominator", 8),
            (paired["grid"][0], "arrival_seed", 7612),
            (paired, "interval", None),
            (rows[1], "reason", "zero_weight"),
        ]:
            value = row[field]
            row[field] = new
            with self.assertRaises(ValueError):
                check()
            row[field] = value
        rows.append(rows[0])
        with self.assertRaises(ValueError):
            check()

    def test_full_label_export_and_withdrawal(self):
        tables = {}
        for j in range(1, 6):
            model = f"M{j}"
            g = {
                "group": 0,
                "state": 0,
                "nodes": 4,
                "incidence_only": 0,
                "other": 0,
                "overlap": 0,
                "lookup_count": None,
                "lookup_support": 0,
                "margin": j,
                "ca_margin": -j,
                "tie_mass": 0,
                "ca_tie_mass": 0.25,
                "top1_delta": 0.1 * j,
                "top10_delta": 0.0,
                "pre_order": 0,
                "order": 0,
                "pre_backlog": 0,
                "backlog": 0,
                "pre_absence": 0,
                "absence": 0,
            }
            tables[model] = {
                "family": "original",
                "model": model,
                "dataset": "generated",
                "arrival_seed": 7611,
                "training_seed": 27611,
                "regime": "independent/lower",
                "disorder": {
                    "fraction": 0,
                    "late": 0,
                    "n": 1,
                    "inversions": 0,
                    "mean_displacement": 0,
                },
                "groups": [g],
                "components": [],
                "runs": [],
            }

        def separation():
            name, title, caption, axes = next(
                r for r in _panels(tables) if r[0] == "F16"
            )
            return name, _panel(name + "   " + title, caption, axes, True), caption

        name, fig, caption = separation()
        self.assertEqual(
            [[t.get_text() for t in l.get_texts()] for l in fig.legends],
            [["Actual", "Canonical"], ["M1", "M2", "M3", "M4", "M5"]],
        )
        with TemporaryDirectory() as tmp, patch("IPython.display.display"):
            folder = Path(tmp)
            _export([(name, fig, caption)], folder)
            path = folder / "F16.svg"
            self.assertIn("<dc:title>F16</dc:title>", path.read_text())
            for row in tables.values():
                row["groups"][0].update(margin=None, ca_margin=None, top1_delta=None)
            self.assertIsNone(separation()[1])
            _export([], folder)
            self.assertIn("unavailable", path.read_text())

    def test_registered_empty_grid_bounds_and_dimensions(self):
        study = read_design()
        sources = history_rows(history_files(), "n01/sources.csv")
        rows = list(grids(study, {}, sources))
        self.assertEqual(len(rows), 360)
        self.assertTrue(
            all(
                len(r["grid"]) == 25 and r["point"] is None and r["interval"] is None
                for r in rows
            )
        )
        original = [r for r in rows if r["schedule"] == "original"]
        for r in original:
            self.assertEqual(
                r["bounds"],
                [-1, 1]
                if r["endpoint"] == "delta" or r["endpoint"].startswith("paired_")
                else [0, 1],
            )
        self.assertEqual(
            {
                r["grid"][0]["missing_mass"]
                for r in original
                if r["endpoint"] == "delta"
            },
            {5, 43, 13},
        )
        single = next(
            r for r in original if r["dataset"] == "mooc" and r["endpoint"] == "state"
        )
        self.assertEqual(single["grid"][0]["missing_mass"], 31 * (7047 + 97))

    def test_partial_dense_and_isolated_operands(self):
        study = miniature()
        series, records, fragments = {}, {}, {}
        originals = {}
        for family, ids in (("original", [0]), ("dense", [0, 1]), ("isolated", [1, 3])):
            u = Unit("collegemsg", "M1", *GRID[0], "independent/lower", family)
            items = [probe(i) | {"schedule": family} for i in ids]
            obs = trajectory(items)
            series[u] = [compact(g) for g in obs.post]
            if family == "original":
                originals[u.member] = obs
                records[u.key] = describe(obs, 1)
            else:
                parent = originals[u.member] if family == "isolated" else None
                fragments[u.key] = describe(obs, 1, parent=parent, partial=True)
        units = {u.key: u for u in series}
        rows = list(grids(study, series))
        reconcile(study, units, records, fragments, rows, ())
        for schedule, domain, missing in (
            ("dense", None, [2, 3, 5]),
            ("isolated", "full", [5]),
        ):
            row = next(
                r
                for r in rows
                if r["schedule"] == schedule
                and r["domain"] == domain
                and r["endpoint"] == "delta"
            )
            self.assertEqual(row["grid"][0]["missing"], missing)
            self.assertIsNone(row["point"])
        row["grid"][0].update(missing=[], reason=None, value=0)
        with self.assertRaisesRegex(ValueError, "disagrees"):
            reconcile(study, units, records, fragments, rows, ())

    def test_stale_exports_after_failure(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "F08.svg"
            path.write_text("<dc:title>F08</dc:title>")

            def broken():
                raise ValueError("unreadable inputs")
                yield

            with self.assertRaisesRegex(ValueError, "unreadable"):
                _export(broken(), Path(tmp))
            self.assertIn("unavailable", path.read_text())
