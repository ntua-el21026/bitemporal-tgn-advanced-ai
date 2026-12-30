"""Replayed eligibility and callback order, including distinct lane deferrals."""

from random import Random
from unittest import TestCase

from aai.fleet import graph, standing


class MatchingTest(TestCase):
    def test_partial_availability_and_lane_deferral(self):
        jobs = {
            k: {
                "exclusive": False,
                "parents": [],
                "unit": k,
                "member": k[0],
                "profile": "p",
            }
            for k in ("a1", "a2", "a3", "b1", "c1")
        }
        slots = {
            name: {"lane": name, "allowed": keys}
            for name, keys in (
                ("x", ["a1", "a2", "a3"]),
                ("y", ["a1", "a2", "a3"]),
                ("z", ["a3", "b1"]),
                ("w", ["c1"]),
            )
        }
        reference = graph.DiagnosticIndex(
            jobs, {"slots": slots, "windows": {"p": {"work_ns": 10}}}
        )
        measured = standing.ReachableIndex(
            jobs, {"slots": slots, "windows": {"p": {"work_ns": 10}}}
        )

        def run(index, ready, free):
            calls = []

            def refuse(job, slot):
                calls.append((job["unit"], slot["lane"]))
                return len(calls) % 3 == 0

            return list(index.match(jobs, ready, free, refuse).items()), calls

        rng = Random(431)
        for mask in range(16):
            for _ in range(8):
                free = {
                    lane: slot
                    | {"deferred": {k for k in slot["allowed"] if rng.randrange(2)}}
                    for i, (lane, slot) in enumerate(slots.items())
                    if mask & 1 << i
                }
                ready = {k: rng.randrange(10) for k in jobs if rng.randrange(3)}

                self.assertEqual(
                    run(reference, ready, free), run(measured, ready, free)
                )
