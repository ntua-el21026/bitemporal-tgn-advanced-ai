"""Private, generated observations only. No timing-host calibration is run."""

import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.recovery import host


class HostTest(unittest.TestCase):
    def test_reserved_process_and_position_specific_guards(self):
        affinity = os.sched_getaffinity(0)
        pairs = [(100, 300)] * 15
        with TemporaryDirectory() as work:
            root = Path(work)
            q = host.qualify(root, "development", (min(affinity),), readings=pairs)
            self.assertEqual([x["half_width"] for x in q["bands"]], [5, 15])
            self.assertEqual(host.verify(root, q, "development"), q["stratum"])
            with self.assertRaises(ValueError):
                host.verify(root, q | {"pairs": [[1, 2]] * 15}, "development")
            with self.assertRaises(ValueError):
                host.bands(pairs[:-1])
            with self.assertRaises(ValueError):
                host.bands([(0, 2)] * 15)
            with (
                self.assertRaises(BlockingIOError),
                host.shared(root),
                host.reserve(root, q),
            ):
                self.fail("reserved while diagnostics were active")
            with host.reserve(root, q) as reserved:
                self.assertEqual(os.sched_getaffinity(0), {min(affinity)})
                with self.assertRaises(BlockingIOError), host.shared(root):
                    self.fail("diagnostics overlapped timing")
                before = reserved.pre(95)
                # A fresh worker cannot serve an unissued ticket even with an
                # otherwise valid reservation. Retain its attempted launch.
                with self.assertRaises(host.LaunchError) as failure:
                    reserved.launch(
                        {
                            "namespace": "development",
                            "root": str(root),
                            "exercise": False,
                            "path": "missing",
                        }
                    )
                self.assertNotEqual(failure.exception.launch["pid"], os.getpid())
                self.assertEqual(failure.exception.served, 0)
                self.assertFalse(failure.exception.external)
                self.assertIn("ticket", failure.exception.launch["error_tail"])
                after = reserved.post(315)
                self.assertTrue(reserved.check(before, after)["valid"])
                for changed, reason in (
                    ({"reading_ns": 316}, "post_sentinel"),
                    ({"foreign_ticks": {"x": 1}}, "foreign_load"),
                    ({"synchronized": False}, "synchronization"),
                    ({"swap_pages": 1}, "swap_pages"),
                    ({"throttled_us": 1}, "throttled_us"),
                    ({"affinity": []}, "affinity"),
                ):
                    with self.subTest(reason=reason):
                        decision = host.check(q, before, after | changed)
                        self.assertFalse(decision["valid"])
                        self.assertIn(reason, decision["reasons"])
                self.assertIn(
                    "pre_sentinel",
                    host.check(q, before | {"reading_ns": 94}, after)["reasons"],
                )
                with self.assertRaises(ValueError):
                    host.check(q, after, before)
            self.assertEqual(os.sched_getaffinity(0), affinity)
