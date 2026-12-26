"""Small counterexamples with generated operators and physical identities."""

import unittest
from copy import deepcopy

from aai.evaluation import ScoreInput
from aai.exposure import (
    compare_state,
    dependency,
    differences_read,
    divergence_sets,
    lookup_changes,
    potential_differences_read,
    retrieval_sets,
)
from aai.interventions import _verify_update, neighborhood_changes
from aai.operators import Event, generated


def event(eid, src, dst, tick):
    return Event(eid, src, dst, tick, max(tick, eid), (0.0,))


ITEMS = tuple(range(3, 8))
REQUEST = ScoreInput(0, 5, (3, 4, 5), ((0, 3),))


class MechanismEvidence(unittest.TestCase):
    def test_shared_reversal_and_continuation(self):
        for model in ("M4", "M5"):
            with self.subTest(model=model):
                a = generated(model, "collegemsg", 27611, 8, ITEMS)
                b = a.fork()
                x, y, z = (event(i, 0, i + 2, i) for i in range(1, 4))
                for op, path in ((a, (x, y, z)), (b, (y, x, z))):
                    for e in path:
                        op.step(e)
                left, right = a.live(), b.live()
                self.assertEqual(left["0"]["incidence"], [1, 2, 3])
                self.assertEqual(right["0"]["incidence"], [2, 1, 3])
                state = compare_state(right, left, 8, model)
                self.assertEqual(state["changed"], {"0": ["incidence"]})
                self.assertEqual(
                    [
                        state[k]
                        for k in ("affected", "incidence_only", "other", "overlap")
                    ],
                    [1, 1, 0, 0],
                )
                self.assertNotIn("memory", state["components"])
                s, t = a.score(REQUEST), b.score(REQUEST)
                self.assertEqual(s, t)
                owners, changed = retrieval_sets(s[1], t[1])
                self.assertIn("0", owners)
                self.assertFalse(changed or lookup_changes(s[1], t[1]))

    def test_indexed_cutoffs_and_role_partition(self):
        left = {
            "components": {"0": ["neighbors", "indexes"]},
            "retrieved": {"0": [1, 2]},
            "lookups": [[0, 2, [1]], [0, 3, [2]]],
        }
        right = left | {"lookups": [[0, 2, []], [0, 3, [1, 2]]]}
        self.assertEqual(retrieval_sets(left, right), ({"0"}, set()))
        self.assertEqual(lookup_changes(left, right), {"0"})
        changed = {"0": ["neighbors"]}
        self.assertEqual(differences_read(left, changed), [])
        self.assertEqual(potential_differences_read(left, changed), [[0, "neighbors"]])
        sets = divergence_sets(
            {
                "0": ["user.incidence"],
                "1": ["item.incidence", "item.clock"],
                "2": ["user.previous_item"],
            }
        )
        self.assertEqual(sets["incidence_only"], {"0"})
        self.assertEqual(sets["other"], {"1", "2"})
        self.assertEqual(sets["overlap"], {"1"})

    def test_native_overwrite_and_retention(self):
        for model in ("M1", "M3"):
            with self.subTest(model=model):
                op = generated(model, "collegemsg", 27611, 8, ITEMS)
                path = (event(1, 0, 4, 1), event(2, 5, 0, 3), event(3, 0, 3, 2))
                for e in path[:2]:
                    op.step(e)
                step = op.step(path[2], trace=True)
                self.assertEqual(
                    step["overwritten"], [{"owner": 0, "role": "source", "event": 1}]
                )
                self.assertNotIn("messages.source", step["components"]["0"])
                self.assertIn("messages.destination", step["components"]["0"])
                self.assertIn("messages.source", step["write_fields"]["0"])
                self.assertNotIn("messages.destination", step["write_fields"]["0"])
                self.assertEqual(
                    [
                        (r["event"], r["origin"], r["selected"])
                        for r in step["message_inputs"]
                        if r["owner"] == 0
                    ],
                    [(3, "incoming", False), (2, "retained", True)],
                )
                self.assertEqual(bool(step["retrieved"]), model == "M3")
                access = op.score(REQUEST)[1]
                self.assertEqual(bool(retrieval_sets(access, access)[0]), model == "M1")
                if model == "M1":
                    events = {e.eid: e for e in path}
                    _verify_update(step, path[2], events)
                    bad = deepcopy(step)
                    bad["message_inputs"][0]["event"] = 1
                    with self.assertRaisesRegex(ValueError, "misattributed role"):
                        _verify_update(bad, path[2], events)

    def test_joint_reads_and_order_without_removal(self):
        a = generated("M1", "collegemsg", 27611, 8, ITEMS)
        b = a.fork()
        x, y = event(1, 0, 3, 1), event(2, 0, 4, 1)
        traces = [
            [(e.eid, op.step(e, trace=True)) for e in path]
            for op, path in ((a, (x, y)), (b, (y, x)))
        ]
        audit = dependency(*traces)
        self.assertEqual(audit["first_changed_read"]["event"], 2)
        self.assertEqual(
            audit["first_changed_read"]["fields"], ["clock", "cursor", "memory"]
        )
        self.assertEqual(audit["first_owner_read"]["fields"], ["clock", "memory"])
        self.assertEqual(audit["first_global_read"]["fields"], ["cursor"])
        self.assertEqual(
            audit["first_maintenance_read"]["fields"], ["indexes", "neighbors"]
        )
        self.assertNotIn(["0", "messages.destination"], audit["conflicts"])
        self.assertIn(["0", "messages.source"], audit["conflicts"])
        changes = neighborhood_changes(a.live(), b.live())
        self.assertEqual(
            [
                changes[k]
                for k in (
                    "ordered_changed",
                    "reordered",
                    "removed",
                    "removals",
                    "source_messages",
                    "destination_messages",
                )
            ],
            [1, 1, 0, 0, 1, 0],
        )

    def test_incidence_loss_with_duplicate_and_repeated_peer(self):
        left = {
            "0": {
                "neighbors": [1, 1, 2, 3],
                "indexes": [0, 0, 2, 3],
                "messages": [1, 2],
            }
        }
        right = {
            "0": {"neighbors": [1, 4, 2], "indexes": [0, 2, 2], "messages": [1, 2]}
        }
        changes = neighborhood_changes(left, right)
        self.assertEqual(
            [
                changes[k]
                for k in (
                    "ordered_changed",
                    "reordered",
                    "removed",
                    "removals",
                    "peer_removals",
                )
            ],
            [1, 0, 1, 2, 1],
        )
