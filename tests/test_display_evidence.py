"""Small discriminating examples for calendar, swap and response displays."""

import json
import unittest
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from test_diagnostic_derivatives import trajectory
from test_outcomes import probe

from aai.admission import _generated_events
from aai.assignment import Frame
from aai.derivatives import check_displays
from aai.descriptive import describe
from aai.design import read_design
from aai.displays import _calendar
from aai.evaluation import Point, queries
from aai.exposure import dependency
from aai.interventions import check_swaps, swaps
from aai.plan import Unit, plan
from aai.publication import _record, _write, open_edition
from aai.statistics import _released


def comparisons(study):
    d = {
        "dataset": "collegemsg",
        "model": "M1",
        "training_seed": 27611,
        "arrival_seed": 7611,
        "regime": "independent/lower",
    }
    parent = Unit(**d, family="original")
    tables = {}
    fragments = {}
    for family in ("original", "isolated", "dense"):
        groups = []
        anchor = None
        for r in study.extension:
            i, n = r["group_index"], r["queries"]
            if family == "isolated" and r["role"] == "original":
                anchor = i
            if family != "dense" and (
                (r["role"] == "original") != (family == "original") or i == 2204
            ):
                continue
            groups.append(
                {
                    "group": i,
                    "weight": n,
                    "eligible": n,
                    "offered": n,
                    "nodes": 1899,
                    "historical": i,
                    "available": i,
                    "absent": 0,
                    "gap_seconds": None if anchor is None else i - anchor,
                    "delta": 0,
                    "state": 0,
                }
            )
            if family != "isolated":
                anchor = i
        u = Unit(**d, family=family)
        table = fragments if family == "isolated" else tables
        table[u.key] = d | {
            "family": family,
            "groups": groups,
            "parents": [parent.key] if family != "original" else [],
        }
    return tables, fragments


def exposure(dataset):
    from aai.operators import Event, generated

    items = tuple(range(5, 14))
    case = SimpleNamespace(op=generated("M1", dataset, 27611, 14, items), nodes=14)
    layout = queries((Point(20, 0, 5, 21),), items)
    endpoints = [(0, 5), (0, 6), (1, 7), (2, 8)] + [(0, 9)] * 8
    width = 4 if dataset == "mooc" else 172
    events = [
        Event(i, a, b, max(i, 4), max(i, 4), (0.0,) * width)
        for i, (a, b) in enumerate(endpoints, 1)
    ]
    frame = SimpleNamespace(
        unit=Unit(dataset, "M1", 27611, 7611, "node-correlated/higher", "intervention"),
        positions=(12,),
        prefix="generated",
        dev=True,
        ordered=events,
        tick=lambda _: 21,
        queries=lambda _: layout,
    )
    record = swaps(case, frame, 12, events)
    rows = check_swaps(record, frame, 12, events)
    return {"dataset": dataset, "model": "M1", "family": "intervention", "extra": rows}


class Evidence(unittest.TestCase):
    def test_calendar(self):
        study = read_design()
        tables, fragments = comparisons(study)
        rows = list(_calendar(study, tables, fragments))
        index = {r["group"]: r for r in rows}
        self.assertEqual(len(rows), 292)
        self.assertEqual(sum(r["weight"] for r in rows), 422)
        self.assertNotIn(2204, index)
        self.assertEqual(
            (index[2211]["reference_gap"], index[2211]["dense_gap"]), (507, 1)
        )
        self.assertEqual(sum(r["inclusion_probability"] is not None for r in rows), 262)
        self.assertEqual(
            [
                index[2211][k]
                for k in ("window", "role", "reference", "inclusion_probability")
            ],
            ["1_center", "sample", "Isolated", "32/1103"],
        )
        self.assertEqual(sum(r["reference"] == "Original" for r in rows), 5)
        key = next(k for k in tables if tables[k]["family"] == "dense")
        dense = fragments[key] = tables.pop(key)
        dense["groups"] = [g for g in dense["groups"] if g["group"] <= 2211]
        prefix = list(_calendar(study, tables, fragments))
        self.assertEqual(prefix, [r for r in rows if r["group"] <= 2211])
        dense["groups"].append(dense["groups"][-1])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            list(_calendar(study, tables, fragments))
        dense["groups"].pop()
        dense["groups"][-1]["weight"] = 2
        with self.assertRaisesRegex(ValueError, "support"):
            list(_calendar(study, tables, fragments))
        dense["arrival_seed"] = 7612
        with self.assertRaisesRegex(ValueError, "parent"):
            list(_calendar(study, tables, fragments))

    def test_branch_position(self):
        def step(read, before, after):
            def values(x):
                return {"1": {"memory": x, "clock": x}}

            return {
                "before": values(before),
                "after": values(after),
                "components": {"1": ["clock", "memory"]} if read else {},
                "write_fields": {"1": ["clock", "memory"]},
                "evicted": {},
                "retrieved": {},
                "rng_before": 1,
                "rng_after": 1,
            }

        # The second branch event sees the changed owner. The first is a blind write.
        a = [(1, step(True, 0, 2)), (2, step(False, 2, 1))]
        b = [(2, step(False, 0, 1)), (1, step(True, 1, 2))]
        for paths, expected in (((a, b), 2), ((b, a), 1)):
            f = dependency(*paths)["first_changed_read"]
            self.assertEqual(
                (f["position"], f["after"], f["read_owners"], f["affected_owners"]),
                (expected, 0, 1, 1),
            )
            self.assertEqual(f["fields"], ["clock", "memory"])

    def test_bipartite(self):
        study = read_design()
        for ds in ("mooc", "wikipedia"):
            with self.subTest(ds=ds):
                u = Unit(
                    ds, "M1", 27611, 7611, "node-correlated/higher", "intervention"
                )
                warm, events = _generated_events(ds, study.spec["streams"][ds])
                case = SimpleNamespace(
                    catalog=tuple(range(5, 14)),
                    namespace="development",
                    warmup=warm,
                    events=events,
                )
                Frame(study, u, case)
                case.warmup = (replace(warm[0], src=5), *warm[1:])
                with self.assertRaisesRegex(ValueError, "non-bipartite"):
                    Frame(study, u, case)
                table = exposure(ds)
                check_displays({u.key: table}, {})
                for r in table["extra"]:
                    self.assertEqual(
                        (r["first_position"], r["first_read_after"]), (1, 0)
                    )
                    self.assertEqual(
                        (r["retained_messages"], r["selected_retained"]), (0, 0)
                    )
                    self.assertEqual(r["first_read_owners"], int(r["shared"]))
                    self.assertEqual(r["first_global_read"], ["cursor"])
                    self.assertNotIn("event", r)
                    self.assertNotIn("coordinates", r)

    def test_single_query_support(self):
        unit = Unit("collegemsg", "M1", 27611, 7611, "independent/lower", "original")
        row = describe(trajectory([probe(i) for i in (0, 3, 6)]), 1)
        self.assertEqual(len(_released(unit, row, {})), 3)
        g = row["groups"][0]
        for field, value in (
            ("tie_mass", 0.5),
            ("ca_margin", 0.125),
            ("distinct", 3),
            ("top10_delta", 0.25),
        ):
            old = g[field]
            g[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                _released(unit, row, {})
            g[field] = old

    def test_ties_and_reconciliation(self):
        # Use the development edition writer and reader, including an independently
        # rehashed derivative with correct arm means and a wrong contrast.
        study = read_design()
        units = plan(study)
        u = units["collegemsg/M1/27611:controls:tie_only:7611:-"]
        series = trajectory([probe(i, regime=u.regime, width=12) for i in (0, 12, 20)])
        series.seal, series.extra, series.exposures = "generated", [], [{}] * 3
        series.mapping = {"nominal": {}, "disorder": {}}
        row = _record(series, study, u, {})
        g, t = row["groups"][0], row["trace"]
        self.assertEqual((g["top1"], g["top10"]), (1 / 12, 10 / 12))
        status = {u.key: {"disposition": "valid", "acquired": 3, "verified": 3}}
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            args = (
                study,
                units,
                folder,
                {u.member},
                status,
                {u.key: row},
                [],
                "development",
            )
            _write(*args)
            open_edition(study, folder, development=True)
            for target, field, value in (
                (g, "top1_delta", 2),
                (g, "top1_delta", 0.125),
                (g, "top10_delta", -0.25),
                (g, "top1_entry", 1),
                (g, "top10", float("nan")),
                (g, "gain", 0.25),
                (g, "pre_hindsight", 1),
                (g, "margin", float("inf")),
                (t, "gains", 1),
                (t, "absolute_sum", 0.5),
                (t, "cancellation", True),
                (t["read_association"], "rho", 0.9),
            ):
                old = target[field]
                target[field] = value
                with self.subTest(field=field), self.assertRaises(ValueError):
                    _write(*args)
                target[field] = old
            payload = folder / "estimates.json"
            data = json.loads(payload.read_bytes())
            data["tables"][u.key]["groups"][1]["top1_delta"] = 0.25
            payload.write_text(json.dumps(data))
            stamp = folder / "edition.json"
            manifest = json.loads(stamp.read_bytes())
            manifest["inputs"][payload.name] = sha256(payload.read_bytes()).hexdigest()
            stamp.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "top-k"):
                open_edition(study, folder, development=True)
        for items in ([probe(3), probe(6)], [probe(0, width=1)]):
            summary = describe(trajectory(items), 1)
            check_displays({"original": summary}, {})
            self.assertEqual(summary["trace"]["cancellation"], len(items) > 1)
