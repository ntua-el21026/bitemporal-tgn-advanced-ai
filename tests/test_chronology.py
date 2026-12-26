"""Small chronological, panel, and source-edition counterexamples."""

import json
import unittest
from collections import Counter
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aai import sources
from aai.admission import _generated_events, generated
from aai.assignment import Cursor, Frame, disorder
from aai.design import read_design
from aai.evaluation import Point, queries
from aai.evidence import current_summary, inspect_target, source
from aai.fleet import capsule
from aai.journal import Journal
from aai.outcomes import validate
from aai.plan import Unit
from aai.readback import Event, canonical, chronological_response, compare_chronology
from aai.sources import FREEZE, _digest, _panel_actor_share, source_design
from aai.worker import Worker


class HistoricalAgreement(unittest.TestCase):
    def test_last_response_can_disagree_after_exact_initial_agreement(self):
        with TemporaryDirectory() as work:
            root = Path(work)
            case = generated("M1", "collegemsg")
            journal = Journal(root, "development", True)
            capsule.seal(root, case)
            member = "collegemsg/M1/27611"
            installed = capsule.install(journal, case.key, member)
            self.assertEqual(installed.chronology, case.chronology)
            worker = Worker(read_design(), installed, journal)
            unit = worker.units[member + ":controls:no_delay:-:-"]
            worker.execute(unit)
            posts = [validate(g) for g in worker.read(unit).post]
            self.assertEqual(
                [g["historical_terminal"] for g in posts], [False, False, True]
            )
            self.assertTrue(all(g["historical_queries"] == g["offered"] for g in posts))
            seen = []

            def shared_error(reference, group, history, layout, arms):
                seen.append(group)
                if group == 20:
                    # All copies return the same wrong final vector. Comparing
                    # the copies with each other would miss this failure.
                    same = [row.copy() for row in arms["D"]["scores"]]
                    same[-1][-1] += 0.125
                    arms = {name: {"scores": same} for name in arms}
                compare_chronology(reference, group, history, layout, arms)

            with (
                patch("aai.outcomes.compare_chronology", side_effect=shared_error),
                self.assertRaisesRegex(ValueError, "historical .* group 20"),
            ):
                worker.read(unit)
            self.assertEqual(seen, [0, 12, 20])

    def test_dense_comparison_requires_the_same_chronological_prefix(self):
        study = read_design()
        _, events = _generated_events("collegemsg", study.spec["streams"]["collegemsg"])
        case = SimpleNamespace(
            events=events, catalog=tuple(range(45)), namespace="development"
        )
        unit = Unit("collegemsg", "M1", 27611, None, "no_delay", "controls")
        controls = Frame(study, unit, case)
        dense = Frame(study, replace(unit, family="dense"), case)
        isolated = Frame(study, replace(unit, family="isolated"), case)
        self.assertEqual(dense.chronological_positions, controls.positions)
        self.assertEqual(isolated.chronological_positions, ())
        for frame in (controls, dense):
            cursor = Cursor()
            for group in frame.positions:
                r = frame.tick(group)
                cursor, _ = frame.advance(cursor, r)
                if group in frame.chronological_positions:
                    self.assertEqual(
                        cursor.processed, tuple(e.eid for e in events if e.tick < r)
                    )
                    self.assertEqual(frame.queries(group), controls.queries(group))

    def test_mask_tie_identity_and_signed_score_words(self):
        layout = queries((Point(1, 0, 1, 10), Point(2, 0, 2, 10)), (1, 2, 3))
        scores = [[0.0] * 3 for _ in layout]
        reference = chronological_response(0, sha256(), layout, scores)
        arms = {k: {"scores": scores} for k in ("D", "CA", "CP", "CH")}
        rows = json.loads(reference)[-1]
        for row in rows:
            self.assertEqual(row["tied"], [3])
            self.assertEqual(row["rank"], 1.5)
            self.assertEqual(sum(row["query"]["mask"]), 1)
        compare_chronology(reference, 0, [], layout, arms)
        for key, value in (("tied", [2]), ("rank", 1.0)):
            changed = json.loads(reference)
            changed[-1][0][key] = value
            with self.assertRaisesRegex(ValueError, "historical"):
                compare_chronology(canonical(changed).decode(), 0, [], layout, arms)
        # The tied IDs and ranks alone cannot distinguish +0.0 from -0.0.
        scores[-1][-1] = -0.0
        with self.assertRaisesRegex(ValueError, "historical"):
            compare_chronology(reference, 0, [], layout, arms)


class SourceMembership(unittest.TestCase):
    def test_failed_refresh_leaves_only_other_stream_eligible(self):
        register = source_design()
        success = {
            "design": register["spec"]["id"],
            "freeze_sha256": FREEZE,
            "sources": ["collegemsg.json", "mooc.json"],
            "missing_or_invalid": {},
            "summaries": {},
        }
        splits = [
            {
                "split": s,
                "n": 1,
                "start_tick": i,
                "end_tick": i,
                "mask_sha256": "e" * 64,
            }
            for i, s in enumerate(("train", "validation", "test"))
        ]
        data = {
            "extent": "full",
            "splits": splits,
            "manifest_sha256": "b" * 64,
            "processed_sha256": "c" * 64,
        }
        with TemporaryDirectory() as work:
            root = Path(work)
            for name in ("collegemsg", "mooc"):
                tables = {
                    "sources": [{"dataset": name}],
                    "splits": [dict(row, events=1) for row in splits],
                }
                record = {
                    "identity": {
                        "freeze_sha256": FREEZE,
                        "manifest": data["manifest_sha256"],
                        "design": _digest(register),
                    },
                    "tables": tables,
                    "summary_sha256": _digest(tables),
                    "warmup_sha256": "a" * 64,
                }
                success["summaries"][name] = _digest(record)
                (root / f"{name}.json").write_bytes(canonical(record))
            index = root / "index.json"
            index.write_bytes(canonical(success))
            self.assertEqual(current_summary(root, "mooc"), record)
            success["sources"].remove("mooc.json")
            success["missing_or_invalid"]["mooc"] = "failed"
            index.write_bytes(canonical(success))
            with self.assertRaisesRegex(ValueError, "no current N01 success"):
                source(root, root, "mooc", data)
            stream, local = source(
                root,
                root,
                "collegemsg",
                dict(data, dataset_variant_id="collegemsg-pcore-full-v1"),
            )
            self.assertEqual(stream.name, "collegemsg")
            self.assertFalse(local)
            success["sources"].append("mooc.json")
            index.write_bytes(canonical(success))
            with self.assertRaisesRegex(ValueError, "no current N01 success"):
                current_summary(root, "mooc")
            success["missing_or_invalid"].clear()
            index.write_bytes(canonical(success))
            record["warmup_sha256"] = "d" * 64
            (root / "mooc.json").write_bytes(canonical(record))
            with self.assertRaisesRegex(ValueError, "source edition"):
                current_summary(root, "mooc")
            record["identity"]["design"] = "f" * 64
            (root / "mooc.json").write_bytes(canonical(record))
            with self.assertRaisesRegex(ValueError, "design"):
                current_summary(root, "mooc")

    def test_refresh_withholds_stale_stream_before_scan_and_bypasses_cached_metrics(
        self,
    ):
        with TemporaryDirectory() as work:
            root = Path(work)
            private = root / "sources"
            private.mkdir(mode=0o700)
            tables = {"sources": [{"dataset": "collegemsg"}]}
            record = {
                "identity": {
                    "freeze_sha256": FREEZE,
                    "design": _digest(source_design()),
                },
                "tables": tables,
                "summary_sha256": _digest(tables),
            }
            (private / "collegemsg.json").write_bytes(canonical(record))
            (private / "index.json").write_bytes(
                canonical(
                    {
                        "sources": ["collegemsg.json"],
                        "missing_or_invalid": {},
                        "design": "AAI-A-1.0",
                        "freeze_sha256": FREEZE,
                    }
                )
            )
            self.assertEqual(current_summary(private, "collegemsg"), record)

            def scan(name, *_):
                if name == "collegemsg":
                    with self.assertRaisesRegex(ValueError, "no current"):
                        current_summary(private, name)
                    return record
                self.assertEqual(current_summary(private, "collegemsg"), record)
                raise ValueError("unavailable")

            argv = [
                "sources",
                "--storage",
                str(root / "storage"),
                "--freeze",
                str(root / "freeze"),
                "--private",
                str(private),
                "--output",
                str(root / "output"),
            ]
            with (
                patch("sys.argv", argv),
                patch("aai.sources._pinned", return_value={}),
                patch("aai.sources._one", side_effect=scan),
                self.assertRaisesRegex(SystemExit, "withheld"),
            ):
                sources.main()
            self.assertEqual(current_summary(private, "collegemsg"), record)
            with self.assertRaisesRegex(ValueError, "no current"):
                current_summary(private, "mooc")
            index = json.loads((private / "index.json").read_text())
            self.assertEqual(index["summaries"], {"collegemsg": _digest(record)})
            cache = private / "old.json"
            cache.write_text("obsolete")
            value, _ = inspect_target(None, {}, None, {}, False, None, cache, "invalid")
            self.assertEqual(value["observation"]["metric_status"], "invalid")
            self.assertEqual(value["observation"]["accessible"], 0)
            self.assertNotIn("mrr", value["observation"])

    def test_all_event_and_marked_denominators(self):
        panel = [(k, str(min(k, 12)), "z", k) for k in range(1, 17)]
        self.assertEqual(_panel_actor_share(panel), 5 / 16)
        events = [Event(k, src, dst, int(src), 0, t, t, ()) for k, src, dst, t in panel]
        warm = SimpleNamespace(source=Counter())

        def measure():
            return disorder(
                events, [e.eid for e in events], {"t0": 0, "L": 10}, warm, 20
            )

        empty = measure()
        self.assertIsNone(empty["max_marked_source_share"])
        self.assertEqual(empty["peak_marked_count"], 0)
        for i in (-1, -2, -6):
            events[i] = replace(events[i], available=events[i].tick + 1)
        marked = measure()
        self.assertEqual((marked["marked"], marked["peak_marked_count"]), (3, 2))
        self.assertEqual(marked["max_marked_source_share"], 2 / 3)
