"""Small forced exposures supplement the registered development process slots."""

import base64
import json
import subprocess
import sys
import unittest
from copy import deepcopy
from dataclasses import replace
from pathlib import Path

from aai.admission import generated
from aai.evaluation import Point, queries
from aai.lineage import digest
from aai.recovery import continuation, service
from aai.recovery.policies import first_difference, rules
from aai.recovery.workload import Group, build

BUDGET = 5_000_000


def challenge():
    """Generated tie at cutoff, two interior holes, and a delayed terminal row."""
    case = generated("M1", "collegemsg", role="recovery")
    w = build(case, "R04")
    base = w.events[0].tick
    # Position 6 arrives after the second save but leaves the first prefix
    # intact. The later arrival of position 1 invalidates every retained entry.
    delayed = {1: 17, 4: 5, 6: 13, 10: 11, 26: 30}
    events = tuple(
        replace(e, tick=base + i, available=base + delayed.get(i, i))
        for i, e in enumerate(w.events)
    )
    groups = []
    for i in [5, 11, 18, 24, 27]:
        e = events[i]
        layout = queries([Point(e.eid, e.src, e.dst, e.tick)], case.catalog)
        groups.append(Group(i, e.tick, layout, 27 - i))
    return replace(
        w,
        events=events,
        groups=tuple(groups),
        midpoint=base + 13,
        frame=tuple(e.tick for e in events),
        key=digest([w.key, "tiny delayed challenge"]),
    )


def _child():
    w = challenge()
    result = {}
    for policy, (b64, receipt) in json.load(sys.stdin).items():
        restored = continuation.resume(
            w, policy, BUDGET, base64.b64decode(b64), receipt
        )
        result[policy] = digest(restored.complete())
    print(json.dumps(result))


class Recovery(unittest.TestCase):
    def test_cold_restart_and_safeguards(self):
        w = challenge()
        ref = service.reference(w)
        restart, expected = {}, {}
        for policy in ("B", "D"):
            run = service.Execution(w, rules(w, policy, BUDGET), audit=True)
            run.prepare()
            run.serve()
            run.prepare()
            self.assertNotIn(1, run.policy.committed)
            self.assertNotIn(6, run.policy.committed)
            self.assertIn(9, run.policy.committed)
            if policy == "B":
                self.assertEqual(len(run.policy.pool), 2)
                self.assertEqual(run.policy.pool[0]["tick"], w.groups[0].tick)
                self.assertEqual(run.policy.deferred, [11])
                cp = run.policy.pool[0]
                corrupt = deepcopy(cp)
                corrupt["positions"][1] = 1
                self.assertEqual(
                    first_difference(cp["positions"], corrupt["positions"]), 1
                )
                with self.assertRaisesRegex(ValueError, "checkpoint context"):
                    run.effects.inspect(corrupt, True)
            else:
                self.assertGreater(run.policy.counts["expiry_flushes"], 0)
                self.assertEqual(run.policy.pending, [10])
                self.assertEqual(run.policy.deadline, w.groups[1].tick + 1)
            blob, receipt = continuation.capture(run)
            restart[policy] = (base64.b64encode(blob).decode("ascii"), receipt)
            with self.assertRaisesRegex(ValueError, "contract"):
                continuation.resume(w, policy, BUDGET + 1, blob, receipt)
            audit = run.complete()
            expected[policy] = digest(audit)
            measured = service.run(w, policy, BUDGET)
            totals = service.verify(w, policy, BUDGET, measured, audit, ref)
            if policy == "B":
                self.assertGreater(totals["checkpoint_restores"], 0)
                self.assertGreater(totals["s0_restores"], 0)
                self.assertGreater(totals["invalidations"], 0)
                self.assertGreater(totals["evictions"], 0)
                self.assertGreater(totals["replayed"], totals["repeats"])
                self.assertEqual(measured["terminal"]["delayed"], [26])
                self.assertEqual(measured["terminal"]["policy"]["deferred"], [27])
                self.assertTrue(measured["terminal"]["native"]["source"])
                # Corrupt an operand even with unchanged rank and a matching audit.
                for side in (measured, audit):
                    side["groups"][0]["answers"][0]["outcome"]["ties"].append(81)
                with self.assertRaisesRegex(ValueError, "incorrect service"):
                    service.verify(w, policy, BUDGET, measured, audit, ref)
        proc = subprocess.run(
            [sys.executable, "-B", str(Path(__file__).resolve()), "--resume"],
            text=True,
            input=json.dumps(restart),
            capture_output=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout), expected)

        oversized = service.Execution(w, rules(w, "B", 1), audit=True)
        oversized.prepare()
        self.assertEqual(oversized.policy.counts["oversize"], 1)
        self.assertEqual(oversized.effects.blobs, {})
        oversized.effects.op.op.loader.neighbors[0, 0] = -1
        with self.assertRaisesRegex(ValueError, "active neighbor"):
            oversized.serve()

    def test_overflow_and_expiry_order(self):
        w = challenge()
        tick = w.groups[0].tick
        events = tuple(
            replace(e, available=tick) if i < 5 else e for i, e in enumerate(w.events)
        )
        # Capacity two forces the boundary without a large fixture.
        run = service.Execution(
            replace(w, events=events), rules(w, "D", BUDGET, capacity=2), audit=True
        )
        run.prepare()
        self.assertEqual(run.policy.counts["overflow_flushes"], 2)
        self.assertEqual(run.policy.pending, [4])
        self.assertEqual(run.policy.deferred, [5])
        run.serve()
        run.prepare()
        # Position 8 arrives at the exact expiry of position 7.
        self.assertIn(
            {"action": "expiry", "tick": events[8].available, "positions": [7]},
            run.policy.actions,
        )
        first = run.policy.actions[0]
        self.assertEqual(
            first, {"action": "expiry", "tick": tick + 1, "positions": [5]}
        )


if __name__ == "__main__" and sys.argv[1:] == ["--resume"]:
    _child()
