"""Differential checks. Run with a separately built and pinned CPU extension."""

import os
import random
import unittest
from unittest.mock import patch

from aai import operators as ops
from aai import scan
from aai.evaluation import ScoreInput
from aai.operators import access, live
from aai.operators.fingerprints import fingerprint


@unittest.skipUnless(live._SCAN is not None, "requires explicit scanner qualification")
class TypedHistory(unittest.TestCase):
    def test_exact_owners(self):
        for model in ("M1", "M2", "M3"):
            with self.subTest(model=model):
                f = ops.generated(model, "mooc", 27611, 16, range(12, 16))
                for i in range(1, 24):
                    f.step(
                        ops.Event(
                            i, i % 2, 12 + i % 3, i // 2, i + 1, (0.0, -0.0, 1.3, -1e-8)
                        )
                    )
                query = ScoreInput(0, 100, (12, 13, 14, 15), ((0, 4),))
                with patch.object(live, "_SCAN", None):
                    pin = f.identity()
                    expected = fingerprint((access.components(f.op), f.score(query)))
                self.assertEqual(f.identity(), pin)
                self.assertEqual(fingerprint((f.live(), f.score(query))), expected)
                child = f.fork()
                child.step(ops.Event(24, 0, 13, 99, 100, (1, -2, 3, 4)), trace=True)
                self.assertEqual(pin, f.identity())
                actual = child.identity()
                with patch.object(live, "_SCAN", None):
                    self.assertEqual(child.identity(), actual)
                row = f.events[9]
                values = row.feature
                object.__setattr__(row, "feature", (-0.0, *values[1:]))
                self.assertNotEqual(f.identity(), pin)
                object.__setattr__(row, "feature", (True, *values[1:]))
                with self.assertRaises(ValueError):
                    f.identity()
                object.__setattr__(row, "feature", values)
                if model == "M2":
                    f.op.user_clock[0] += 1
                    with self.assertRaises(ValueError):
                        f.identity()
                else:
                    f.op.ordinals[8] = 10
                    with self.assertRaises(ValueError):
                        f.identity()
                    f.op.ordinals[8] = 9
                    f.op.memory.msg_s_store[0][3][0, 0] = -0.0
                    with self.assertRaises(ValueError):
                        f.identity()

    def test_guard_and_producer(self):
        f = ops.generated("M1", "mooc", 27611, 16, range(12, 16))
        original = f.op.score

        def corrupt(*args):
            result = original(*args)
            f.op.loader.cur_e_id += 1
            return result

        with patch.object(f.op, "score", corrupt), self.assertRaises(ValueError):
            f.score(ScoreInput(0, 100, (12,), ((0, 1),)))
        f.op.loader.cur_e_id -= 1
        state = random.getstate()
        try:
            random.random()
            with self.assertRaises(ValueError):
                f.identity()
        finally:
            random.setstate(state)
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            scan.qualification()


class Comparison(unittest.TestCase):
    def test_exact_recurrence_and_types(self):
        from math import hypot

        from aai.evaluation import in_band
        from aai.exposure import compare_state

        x = [0.0, -0.0, 0.125, 1.00001, 2.0, -4.0, 1e-250]
        y = [-0.0, 0.0, 0.125, 1.0, 2.0, -4.1, 1e-250]
        actual = {"0": {"memory": x, "incidence": [1, 2, 3]}}
        ref = {"0": {"memory": y, "incidence": [1, 2, 3]}}
        result = compare_state(actual, ref, 1, "M1")
        delta = scale = 0.0
        for a, b in zip(x, y, strict=True):
            delta = hypot(delta, abs(a - b))
            scale = hypot(scale, b)
        err = result["errors"]["memory"]
        self.assertEqual((err["l2"], err["reference_l2"]), (delta, scale))
        self.assertEqual(
            err["outside"], sum(not in_band(a, b) for a, b in zip(x, y, strict=True))
        )
        self.assertEqual((err["inside"], err["coordinates"]), (1, len(x)))
        actual["0"]["incidence"][0] = True
        self.assertIn("incidence", compare_state(actual, ref, 1, "M1")["changed"]["0"])
        for bad in (0, False, float("nan"), float("inf")):
            x[0] = bad
            with self.assertRaises(ValueError):
                compare_state(actual, ref, 1, "M1")
