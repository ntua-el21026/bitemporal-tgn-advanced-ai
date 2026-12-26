"""Small adversarial resource and decision checks. No study observations."""

import unittest
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import budget, graph, material
from aai.fleet.rehearsal import rehearsal_slots
from aai.journal import Journal
from aai.lineage import digest

HOUR = 3600 * 10**9


class Fleet(unittest.TestCase):
    def setUp(self):
        slots = rehearsal_slots([Path("one"), Path("two")], "match", "qualified")[
            "slots"
        ]
        self.slots = slots
        self.jobs = list(graph.compile_plan(True).values())
        self.first, self.second = self.jobs[:2]

    def test_selective_import_restart(self):
        # A tiny catalog replaces the historical registry and predictor reader.
        # Use the actual plan, intent, dependencies, digest and atomic import.
        with TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / "controlled"
            evidence = private / "evidence"
            evidence.mkdir(parents=True)
            private.chmod(0o700)
            source = root / "source"
            data = b"generated"
            key = sha256(data).hexdigest()
            path = source / key[:2] / key
            path.parent.mkdir(parents=True)
            path.write_bytes(data)
            name = "environment.json"
            member = ("mooc", "M2", 27611)
            item = {
                "failures": [("s0", name, "missing")],
                "parents": {"s0": {"training": "accepted"}},
                "files": {"s0": {name: {"paths": [], "bytes": len(data), "key": key}}},
            }
            index = SimpleNamespace(
                study=SimpleNamespace(spec={"id": "generated"}),
                ids={member: "target"},
                row=lambda _: item,
                dependencies=lambda _: ["diagnosis", "recovery"],
            )
            missing = evidence / "missing.csv"
            header = "dataset,model,seed,stage,item,reason,bytes,expected_key\n"
            missing.write_text(
                header + f"mooc,M2,27611,s0,{name},missing,{len(data)},{key}\n"
            )
            accepted = {
                "parents": item["parents"]["s0"],
                "result_artifacts": {name: key},
            }
            reader = SimpleNamespace(
                stores=SimpleNamespace(sizes={key: len(data)}), task=lambda *_: accepted
            )

            def refresh(_, affected, stores, output):
                self.assertEqual(affected, [member])
                self.assertEqual((stores[0] / key[:2] / key).read_bytes(), data)
                self.assertEqual(output, evidence / "n02")
                item["failures"] = []
                missing.write_text(header)

            def run(priority=0):
                return material.stage(private, source, priority, lambda: None)

            with (
                patch.object(material.Index, "open", return_value=index),
                patch.object(material, "Controlled", return_value=reader),
                patch.object(
                    material,
                    "Journal",
                    return_value=Journal(private, "development", True),
                ),
                patch.object(
                    material, "refresh", side_effect=InterruptedError
                ) as update,
            ):
                self.assertEqual(run(2), {"objects": 0})
                with self.assertRaises(InterruptedError):
                    run()
                path.unlink()
                with self.assertRaisesRegex(ValueError, "priority"):
                    run(1)
                update.side_effect = refresh
                status = run()
                self.assertEqual((status["objects"], status["bytes"]), (1, 0))
                self.assertEqual(run(), {"objects": 0})

    def test_constraints(self):
        a, b = self.first, self.second
        slots = self.slots
        del slots["two"]["profiles"][b["profile"]]
        self.assertEqual(
            graph.place([a, b], slots, set(), 0)[0], {"one": b["key"], "two": a["key"]}
        )
        slots["one"]["runtime"] = "other"
        self.assertEqual(graph.reason(b, slots["one"], 0), "numerical class")
        slots["two"]["memory"] = 1
        self.assertEqual(graph.reason(a, slots["two"], 0), "memory")
        self.assertFalse(graph.place([a, b], slots, set(), 0)[0])
        slots["one"]["runtime"] = "match"
        r = self.jobs[-1]
        self.assertFalse(graph.place([r], slots, {slots["one"]["boot"]}, 0)[0])
        self.assertFalse(graph.place([r | {"strata": ["new"]}], slots, set(), 0)[0])
        slots["one"]["trial"]["limits"]["memory"] = 1
        with self.assertRaisesRegex(ValueError, "combined memory"):
            graph.capacity(slots)

    def test_progress(self):
        # Two serial operations cost three and five hours in total including
        # two one-second overheads. These are arithmetic inputs, not rates.
        a, b = self.first, self.second
        jobs = {a["key"]: a, b["key"]: b | {"parents": [a["key"]]}}
        slots = self.slots
        for lane, s in slots.items():
            s["boot"] = lane
            for t, h in ((a, 3), (b, 5)):
                ns = dict.fromkeys(budget.PHASES, 10**9)
                ns["live"] = h * HOUR - (6 if h == 3 else 8) * 10**9
                s["profiles"][t["profile"]] = {
                    "ns": ns,
                    "groups": 3,
                    "peak_bytes": 1000,
                    "bytes": 1000,
                    "elapsed_ns": sum(ns.values()),
                    "slower_ppm": 1100000,
                    "memory": 2**20,
                    "scratch": 1000,
                    "bandwidth": 1000,
                }
        overheads = {
            k: {
                "pending": int(k in ("assessment", "close")),
                "observed_ns": 10**9,
                "slower_ppm": 1100000,
            }
            for k in budget.OVERHEAD
        }

        def decision(progress, at):
            cut = {"done": progress, "running": {}}
            doc = {
                "issued_ns": at,
                "cut": cut,
                "cut_id": digest(cut),
                "slots": slots,
                "overheads": overheads,
                "expires_ns": 10 * HOUR,
                "scope": {"clock": {"deadline_ns": 10 * HOUR}},
            }
            return doc | budget.assessment(doc, jobs)

        initial = decision({}, 0)
        self.assertEqual(initial["remaining_ns"]["expected"], 8 * HOUR)
        budget.fresh(initial, 0, initial["cut_id"])
        after = decision([a["key"]], 3 * HOUR)
        self.assertEqual(after["remaining_ns"]["expected"], 5 * HOUR)
        budget.fresh(after, 3 * HOUR, after["cut_id"])
        with self.assertRaisesRegex(ValueError, "stale progress"):
            budget.fresh(initial, 3 * HOUR, after["cut_id"])
        with self.assertRaisesRegex(ValueError, "insufficient residual"):
            budget.fresh(initial, 3 * HOUR, initial["cut_id"])
        for slot in slots.values():
            slot["profiles"][b["profile"]]["slower_ppm"] = 1600000
        self.assertFalse(decision([a["key"]], 3 * HOUR)["fit"])
        slots["two"]["held"] = True
        lost = decision([a["key"]], 3 * HOUR)["scenarios"]["lost_worker"]
        self.assertEqual(lost["lost"], "one")
        self.assertIsNone(lost["ns"])
        self.assertIn(b["profile"], lost["unplaced"])
        # Timing readback uses the historical grant instant.
        budget.fresh(initial, 0, initial["cut_id"])

    def test_measurement_integrity(self):
        task = self.jobs[-1]
        obs = {
            "ns": dict.fromkeys(budget.PHASES, 1),
            "elapsed_ns": 7,
            "slower_ppm": 1100000,
            "groups": 4,
            "audits": 3,
            "bytes": 42,
            "peak_bytes": 12,
        }
        with self.assertRaisesRegex(ValueError, "audit coverage"):
            budget.duration(task, obs, False)
        bad = deepcopy(obs)
        bad["elapsed_ns"] = 8
        with self.assertRaisesRegex(ValueError, "phase measurement"):
            budget.duration(task, bad, False)
        complete = obs | {"audits": 4, "a_applications": task["minimum_a"] - 1}
        with self.assertRaisesRegex(ValueError, "incomplete A"):
            budget.duration(task, complete, False)
        complete["a_applications"] += 1
        self.assertEqual(budget.duration(task, complete, False), 7)
        self.assertIsNone(budget.preview({"namespace": "development"}, {})["fit"])
        scope = graph.structural()
        self.assertEqual(
            (
                scope["planning_units"],
                scope["children"],
                scope["A_with_profiles_and_audits"],
            ),
            (1550, 31680, 42855900),
        )
