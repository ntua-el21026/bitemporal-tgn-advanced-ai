"""Small physical calendars and hand-counted matched costs for course recovery."""

import unittest
from dataclasses import replace
from types import SimpleNamespace

from aai.admission import _generated_events
from aai.design import read_design
from aai.recovery.reduction import reduce_attempts
from aai.recovery.workload import (
    blocks,
    build,
    check_common,
    exercise,
    inventory,
    metadata,
)


def block(j, a, p, attempt=0):
    rows = []
    for s in blocks()[f"R08/{j}"]:
        duration = {"A": a, "B": p, "C": 0, "D": 1}[s.policy]
        rows.append(
            {
                "slot": s.key,
                "attempt": f"{s.key}-{attempt}",
                "block_attempt": attempt,
                "block_id": f"{j}-{attempt}",
                "stratum": "h",
                "workload": "w",
                "actual_position": s.position,
                "status": "complete",
                "eligible": True,
                "audit": True,
                "served": 3,
                "offered": 3,
                "verified": 3,
                "service_ns": duration * 10**9,
                "pool_bytes": 400,
                "gaps": [7],
                "ticks_per_second": 1,
                "block_valid": True,
                "counts": {
                    "groups": 2,
                    "queries": 3,
                    "repeats": 0,
                    "peak_pool_bytes": 0,
                },
            }
        )
    return rows


def summary(data, policy):
    return next(
        row
        for row in data["summary"]
        if row["schedule"] == "R08" and row["policy"] == policy
    )


class Recovery(unittest.TestCase):
    def test_registered_counts_and_calendar(self):
        study = read_design()
        totals = inventory(study)
        self.assertEqual(
            (totals["groups"], totals["queries"], totals["positions"]),
            (6220, 6431, 643047),
        )
        self.assertEqual(
            (totals["process_slots"], totals["private_audits"]), (208, 192)
        )
        self.assertEqual(len(exercise(study)), 5)
        for ds, model, wide_id, fine_id in (
            ("collegemsg", "M1", "R03", "R04"),
            ("mooc", "M2", "R07", "R08"),
        ):
            warm, events = _generated_events(ds, study.spec["streams"][ds], "recovery")
            case = SimpleNamespace(
                dataset=ds,
                seed=27611,
                model=model,
                role="recovery",
                namespace="development",
                key="generated",
                warmup=warm,
                events=events,
                catalog=tuple(range(45))
                if ds == "collegemsg"
                else tuple(range(5, 102)),
            )
            wide, fine = build(case, wide_id, study), build(case, fine_id, study)
            check_common(wide, fine)
            self.assertEqual(fine.midpoint, fine.frame[11])
            self.assertEqual(fine.groups[-1].tick, events[-1].tick)
            self.assertTrue(0 < metadata(fine)["marked"] < fine.horizon)
            self.assertTrue(
                any(e.available > fine.groups[-1].tick for e in fine.events)
            )
            with self.assertRaises(ValueError):
                check_common(
                    wide,
                    replace(
                        fine,
                        groups=(
                            *fine.groups[:-1],
                            replace(fine.groups[-1], queries=()),
                        ),
                    ),
                )
            case.role = "diagnosis"
            with self.assertRaises(ValueError):
                build(case, fine_id, study)

    def test_paired_sum_and_obligation_loss(self):
        rows = block(1, 10, 5) + block(2, 3, 1)
        valid = reduce_attempts(rows)
        b = summary(valid, "B")
        self.assertEqual(b["speedup"], 13 / 6)
        self.assertNotEqual(b["speedup"], (2 + 3) / 2)
        self.assertEqual(
            (b["min_seconds"], b["median_seconds"], b["max_seconds"]), (-5, -3.5, -2)
        )
        self.assertIsNone(summary(valid, "C")["speedup"])
        self.assertEqual(summary(valid, "C")["reason"], "zero_denominator")
        self.assertTrue(all(r["repeats"] == 0 for r in valid["resources"]))
        bad = next(r for r in rows if r["slot"] == "R08/minimal/1/B")
        del bad["audit"]
        reduced = reduce_attempts(rows)
        self.assertEqual(summary(reduced, "B")["speedup"], 3)
        self.assertEqual(summary(reduced, "D")["support"], 2)
        self.assertEqual(reduced["coverage"]["minimal"]["planned"], 160)
        self.assertEqual(reduced["coverage"]["audit"]["missing"], 192 - 7)
        rows[-1]["stratum"] = "other"
        wrong = reduce_attempts(rows)
        self.assertIsNone(summary(wrong, "B")["speedup"])
        self.assertEqual(summary(wrong, "B")["reason"], "empty_support")
        self.assertFalse(any(r["policy"] == "B" for r in wrong["resources"]))
        self.assertTrue(
            all(
                r["delta_seconds"] is None for r in wrong["pairs"] if r["policy"] == "B"
            )
        )

    def test_replacements_and_profile(self):
        one, two, three = [block(1, a, 2, i) for i, a in enumerate((8, 5, 4))]
        for r in one + two:
            r["disturbed"] = True
            r["block_valid"] = False
        m = next(r for r in three if r["slot"].endswith("/B"))
        profile = m | {
            "slot": "R08/profile/B",
            "block_attempt": 0,
            "attempt": "profile",
            "profile_of": m["attempt"],
            "actual_position": None,
        }
        data = reduce_attempts([*one, *two, *three, profile])
        self.assertEqual(summary(data, "B")["speedup"], 2)
        self.assertEqual(len(data["attempts"]), 13)
        self.assertEqual(len(data["profiles"]), 1)
        profile["profile_of"] = one[0]["attempt"]
        self.assertFalse(reduce_attempts([*one, *two, *three, profile])["profiles"])
        # A fourth attempt can never replace an outcome.
        self.assertEqual(
            summary(reduce_attempts(one + two + three + block(1, 1, 1, 3)), "B")[
                "speedup"
            ],
            2,
        )
