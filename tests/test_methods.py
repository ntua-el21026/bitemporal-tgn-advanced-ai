"""Known answers and small independent checks. All events are constructed."""

import math
import random
import unittest
from dataclasses import replace
from fractions import Fraction
from hashlib import sha256

from aai.evaluation import (
    Point,
    evaluate,
    in_band,
    queries,
    require_paired,
    weighted_mrr,
)
from aai.temporal import EXAMPLE, Event, assign, decision_reference, observe, replay


class Timing(unittest.TestCase):
    def test_equal_cutoffs_tied_request_and_terminal_queue(self):
        # The cold calculation uses no queue or arrival cursor.
        self.assertEqual(decision_reference(EXAMPLE, 15), (("A", "B"), ("B",), ("C",)))
        self.assertEqual(
            decision_reference(EXAMPLE, 20),
            (("A", "B", "C", "F"), ("A", "B", "C"), ("D", "E")),
        )
        first, last = observe(reversed(EXAMPLE), (15, 20))
        self.assertEqual(
            (first.before, first.queue, first.actual), ((), ("B",), ("B",))
        )
        self.assertEqual(first.pending, ("C",))
        self.assertEqual((last.before, last.queue), (("B",), ("C", "A")))
        self.assertEqual(last.actual, ("B", "C", "A"))
        self.assertEqual(last.scores, ("BCA", "BCA"))
        self.assertEqual(replay(last.canonical), "ABC")
        self.assertEqual((last.pending, last.outside), (("D", "E"), ("F",)))
        for d in (first, last):
            self.assertEqual(d.canonical, d.available)
            self.assertEqual(set(d.actual), set(d.available))
            self.assertLessEqual(set(d.available), set(d.hindsight))
        with self.assertRaises(ValueError):
            observe((*EXAMPLE, EXAMPLE[0]), (15, 20))
        with self.assertRaises(ValueError):
            observe(EXAMPLE, (20, 15))

    def test_shared_marks_and_exact_types(self):
        rows = [(1, "7", "a", 0), (4, "7", "b", 9), (2, "7", "b", 10)]

        def delayed(family, p, depth):
            events = assign(rows, family, seed=7611, p=p, d=depth, L=10)
            return tuple(e.available - e.tick for e in events)

        # First 64 bits divided by 2**64 for literal keys [7611,["event",1]],
        # [7611,["event",4]], [7611,["event",2]] give 0.5562, 0.2577, 0.3739.
        self.assertEqual(delayed("independent", Fraction(1, 8), 3), (0, 0, 0))
        self.assertEqual(delayed("independent", Fraction(5, 16), 5), (0, 5, 0))
        boundary = Fraction.from_float(0.2576637319911848)
        self.assertEqual(delayed("independent", boundary, 3), (0, 0, 0))
        self.assertEqual(
            delayed("independent", boundary + Fraction(1, 2**54), 3), (0, 3, 0)
        )
        # Actor "7" draws 0.042871169343256556 and 0.4260729740124647.
        self.assertEqual(delayed("node-correlated", Fraction(1, 8), 3), (3, 3, 0))
        self.assertEqual(delayed("node-correlated", Fraction(5, 16), 5), (5, 5, 0))
        for bad in [(True, "7", "a", 0), (1, 7, "a", 0), (1, "7", "a", 0.0)]:
            with self.assertRaises(ValueError):
                assign([bad], "independent", seed=7611, p=Fraction(1, 8), d=1)

    def test_tie_control_changes_only_within_tick(self):
        rows = [(i, "u", "v", 1) for i in (3, 4, 5)] + [(6, "u", "v", 2)]
        (base,) = observe(assign(rows, "no_delay"), [2])
        (tie,) = observe(assign(rows, "tie_only", seed=7611), [2])
        self.assertEqual(base.actual, (3, 4, 5))
        self.assertEqual(tie.actual, (5, 3, 4))
        self.assertEqual(tie.canonical, base.canonical)
        self.assertEqual(tie.pending, (6,))

    def test_contact_equality_and_single_update(self):
        contacts = (Event(1, "u", "v", 20, 20), Event(2, "v", "w", 40, 40))
        first, last = observe(contacts, (0, 20), contact_scale=1)
        self.assertEqual(first.actual, ())
        self.assertEqual(last.actual, (1,))
        self.assertEqual(last.scores, ("1", "1"))
        self.assertEqual(last.targets, (2,))


class Evaluation(unittest.TestCase):
    def test_query_order_exact_ties_and_support(self):
        q, other = queries((Point(2, 0, 2, 20), Point(1, 0, 1, 20)), range(5))
        self.assertEqual(
            q.query_id,
            "9d094b4c9d05d215488e2757e42b91c199cecb18eb8c5cc92fc727291dd5f2aa",
        )
        self.assertEqual(q.input.candidates, (3, 0, 4, 2, 1))
        self.assertEqual(other.input.candidates, (2, 3, 1, 4, 0))
        self.assertEqual(q.mask, (False, False, False, True, False))
        self.assertEqual(other.mask, (False, False, True, False, False))
        self.assertFalse(hasattr(q.input, "target"))
        obs = evaluate(q, (1, 0, math.nextafter(1.0, math.inf), 9, 1))
        self.assertTrue(in_band(obs.scores[2], 1))
        self.assertEqual(obs.signs, (0, -1, 1, 1, 0))
        self.assertEqual((obs.tied, obs.rank, obs.reciprocal_rank), ((3,), 2.5, 0.4))
        swap = evaluate(q, (0, 1, 2, 9, 1))
        self.assertEqual(swap.rank, obs.rank)
        self.assertNotEqual(swap.tied, obs.tied)
        require_paired([obs], [swap])
        with self.assertRaises(ValueError):
            require_paired([obs], [replace(swap, query=replace(q, mask=(False,) * 5))])
        with self.assertRaises(ValueError):
            evaluate(q, (1, 0, 1, math.nan, 1))
        with self.assertRaises(ValueError):
            in_band(math.inf, math.inf)

    def test_filtered_catalog_and_chunk_remainder(self):
        # Separate reference uses an explicitly materialized negative pool.
        catalog = list(range(5, 310, 2))
        key = b'["development-query-v1",314,"forward",7,11,45]'
        rng = random.Random(int.from_bytes(sha256(key).digest(), "big"))
        expected = [11, *rng.sample([c for c in catalog if c != 11], 100)]
        rng.shuffle(expected)
        (q,) = queries((Point(314, 7, 11, 45),), reversed(catalog))
        self.assertEqual(q.input.candidates, tuple(expected))
        self.assertEqual(q.input.chunks, ((0, 32), (32, 64), (64, 96), (96, 101)))

    def test_orientation_weights_and_undefined_queries(self):
        group = (Point(1, 0, 1, 40), Point(2, 0, 2, 40))
        directed = queries(group, range(3), contact_scale=1)
        self.assertEqual([q.orientation for q in directed], ["forward", "reverse"] * 2)
        for q in directed:
            self.assertNotIn(q.input.source, q.input.candidates)
            self.assertEqual((q.weight, q.input.decision_time), (0.5, 20))
        results = [evaluate(q, [0, 0]) for q in directed]
        self.assertEqual(results[0].reason, "NO_VALID_NEGATIVES")
        self.assertIsNone(results[0].reciprocal_rank)
        self.assertIsNone(weighted_mrr(results[::2]).value)
        with self.assertRaises(ValueError):
            require_paired(results[::2], results[::2])
        summary = weighted_mrr(results)
        self.assertEqual(
            (summary.offered, summary.eligible, summary.denominator), (4, 2, 1)
        )
        self.assertEqual(summary.value, 2 / 3)
        with self.assertRaises(ValueError):
            weighted_mrr(results * 2)
