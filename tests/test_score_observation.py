"""Nonempty, fixed query layouts and post-score ownership checks."""

import unittest
from collections import Counter
from unittest.mock import patch

from aai.acquire import observe
from aai.evaluation import Point, queries
from aai.operators import Event, generated


class Observation(unittest.TestCase):
    def test_owner_checks(self):
        op = generated("M1", "collegemsg", 27611, 6, range(3, 6))
        layout = queries((Point(1, 0, 3, 5), Point(2, 0, 4, 5)), range(3, 6))

        def capture(items):
            return observe((), items, op, Counter(), Counter())

        with patch.object(op, "identity", wraps=op.identity) as identity:
            fixed = capture(layout)
            self.assertEqual(identity.call_count, len(layout) + 1)
            identity.reset_mock()
            self.assertEqual(fixed, capture(iter(layout)))
            self.assertEqual(identity.call_count, len(layout) + 2)

        event = Event(3, 1, 3, 1, 1, (0.0,))

        def delayed():
            yield from layout
            op.step(event)

        score = op.score

        def changed(query):
            answer = score(query)
            op.step(event)
            return answer

        with (
            patch.object(op, "score", changed),
            self.assertRaisesRegex(ValueError, "mutating score"),
        ):
            capture(layout)
        op = generated("M1", "collegemsg", 27611, 6, range(3, 6))
        with self.assertRaisesRegex(ValueError, "changed observation"):
            capture(delayed())
