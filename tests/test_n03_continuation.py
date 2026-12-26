"""Private, generated point-stream checks of original and isolated transitions."""

import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

from aai import acquire
from aai.assignment import Cursor, Frame
from aai.design import read_design
from aai.lineage import digest
from aai.operators import generated
from aai.outcomes import Warmup
from aai.plan import Unit
from aai.readback import Event
from aai.worker import Worker


class Continuation(unittest.TestCase):
    # Exercise the actual child routine with independent in-memory parents.
    _prior = Worker._prior

    def _open(self, unit, series, group):
        return self.owners[group].fork()

    def _parent_record(self, unit, series, group):
        return self.records[group]

    def test_calendar_and_cold_anchors(self):
        study = read_design()
        college = [r for r in study.primary if r["dataset"] == "collegemsg"]
        first = college[0]["group_index"]
        self.assertEqual((len(college), first), (5, 895))
        self.assertEqual(sum(r["group_index"] < first for r in study.extension), 25)

        # A small calendar with a nonzero first position and a larger catalog
        # than a single request can expose. IDs are positive source-row keys.
        # The independent draw at 7611 marks ID 9 and leaves ID 1 on time.
        stream = study.spec["streams"]["collegemsg"]
        stream["lower"] = {"p": [1, 2], "d": 2}
        stream["t0"] = 0
        ids = list(range(1, 25))
        ids[0], ids[10] = ids[10], ids[0]
        events = tuple(
            Event(eid, "a", str(i), 0, i + 1, i, i, (0.0,)) for i, eid in enumerate(ids)
        )
        catalog = tuple(range(125))
        self.case = SimpleNamespace(
            op=generated("M1", "collegemsg", 27611, len(catalog), catalog),
            nodes=len(catalog),
            catalog=catalog,
            events=events,
            namespace="development",
        )
        self.warm = Warmup(())
        u = Unit("collegemsg", "M1", 27611, 7611, "independent/lower", "original")
        iso = replace(u, family="isolated", parents=(u.key,))
        self.units = {u.key: u}
        frame = Frame(study, u, self.case)
        frame.positions = (3, 7, 10, 15, 20)
        extra = Frame(study, iso, self.case)
        extra.positions = tuple(i for i in range(24) if i not in frame.positions)
        self.assertEqual(extra.prefix, frame.prefix)
        dense = Frame(study, replace(u, family="dense"), self.case)
        self.assertEqual((frame.midpoint, dense.midpoint), (9, 11))
        self.assertEqual([x for x in dense.arrivals if x in (9, 1)], [1, 9])
        self.assertEqual([dense.by_id[x].available for x in (9, 1)], [10, 10])
        decision = acquire._cold_histories(dense, 10, False)
        self.assertIn(dense.by_id[9], decision["P"])
        self.assertNotIn(dense.by_id[1], decision["P"])
        for g in (10, dense.midpoint):
            h = acquire._cold_histories(dense, g, True)
            self.assertEqual([e.eid for e in h["P"] if e.eid in (9, 1)], [9, 1])
            anchor = acquire._anchor(self.case, dense, g)
            self.assertEqual(anchor["phase"], "post_observe")
            self.assertEqual(
                anchor["actual"], acquire.cold(self.case, h["P"])[0].identity()
            )

        b = acquire.restore(self.case, None, None)
        self.owners = {None: b.fork()}
        self.records = {}
        for g in frame.positions:
            before, prior = b.cursor, b.reference.copy()
            rec = acquire.request(self.case, frame, g, b, self.warm)
            acquire.read_request(self.case, frame, g, before, rec, self.warm, prior)
            self.owners[g] = b.fork()
            self.records[g] = rec
        self.assertEqual([i for i in b.cursor.processed if i in (9, 1)], [9, 1])
        self.assertTrue(self.owners[10].cursor.pending)
        self.assertEqual(self.records[20]["terminal"]["actual"], b.live.identity())
        self.assertEqual(self.owners[None].cursor, Cursor())
        self.assertTrue(self.owners[7].reference - self.owners[3].reference)

        parent = SimpleNamespace(
            pins={g: digest(r["boundary"]) for g, r in self.records.items()},
            boundaries={g: r["boundary"] for g, r in self.records.items()},
        )
        original = {g: b.identity() for g, b in self.owners.items()}
        for g, k, nxt in ((2, None, 3), (6, 3, 7), (21, 20, None)):
            child, _ = Worker._child(self, iso, extra, g, parent)
            self.assertEqual(child["isolation"]["predecessor"], k)
            self.assertEqual(child["isolation"]["successor"], nxt)
        self.assertEqual(original, {g: b.identity() for g, b in self.owners.items()})

        # Reproduce the omitted reference update with otherwise exact words.
        successor = acquire.successor

        def incomplete(case, frame, group, b):
            prior = b.reference.copy()
            observed = successor(case, frame, group, b)
            b.reference = prior
            return observed

        with (
            patch.object(acquire, "successor", side_effect=incomplete),
            self.assertRaisesRegex(ValueError, "parent continuation"),
        ):
            acquire.check_successor(
                self.case, frame, 3, self.owners[None].fork(), self.records[3]
            )
        self.owners[20].reference.clear()
        with self.assertRaisesRegex(ValueError, "changed original parent"):
            Worker._child(self, iso, extra, 21, parent)
