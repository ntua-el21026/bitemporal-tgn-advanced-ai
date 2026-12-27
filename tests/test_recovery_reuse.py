"""Authenticated reuse outside physical experiments and measured intervals."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_recovery_service import BUDGET, challenge

from aai.exposure import compare_state
from aai.fleet import transport
from aai.recovery import commands, service, workload
from aai.recovery.chunks import Rows, stream_to
from aai.recovery.store import Store


class Review(unittest.TestCase):
    def test_controller_rechecks(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp), "development", create=True)
            w = challenge()
            slot = workload.plan()[w.schedule + "/minimal/1/B"]
            with stream_to(store, "measured"):
                store.put("measured", service.run(w, slot.policy, BUDGET))
            with stream_to(store, "audit"):
                store.put("audit", service.run(w, slot.policy, BUDGET, audit=True))
            with stream_to(store, "reference"):
                store.put("reference", service.reference(w))
            measured, audit, ref = (
                store.get(k) for k in ("measured", "audit", "reference")
            )
            seen = {}
            totals = service.verify(
                w, slot.policy, BUDGET, measured, audit, ref, exposure=seen
            )
            self.assertTrue(seen)
            operands = store, w, slot, BUDGET, {"attempt": "one"}, {"attempt": "two"}

            def check(review, source=ref):
                counters, exposure = review.check(*operands, measured, audit, source)
                self.assertEqual((counters, exposure), (totals, seen))
                counters.clear()
                exposure.clear()

            review = commands._Review(provisional=True)
            final = commands._Review()
            with patch.object(Rows, "_decode", wraps=Rows._decode) as decode:
                check(review)
                check(review)
                self.assertEqual(decode.call_count, 3 * len(w.groups))
                check(final)
                check(final)
                self.assertEqual(decode.call_count, 8 * len(w.groups))
            # Changes to any descriptor or authenticated input invalidate prior work.
            with self.assertRaisesRegex(ValueError, "measurement roles"):
                check(review, ref | {"initial": "changed"})
            for item in (measured, audit, ref):
                path = store.base / item["groups"].record["prefix"] / "2"
                original = path.read_bytes()
                path.write_bytes(original[:-1])
                with self.assertRaisesRegex(ValueError, "authentication"):
                    check(review)
                path.write_bytes(original)
            bad = store.get("reference")
            bad["groups"].record["tail"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "changed evidence chain"):
                check(review, bad)
            with self.assertRaisesRegex(ValueError, "incorrect service"):
                with stream_to(store, "mismatch"):
                    writer = service.collect(w)
                    for item in ref["groups"]:
                        writer.append(item | {"positions": []})
                    store.put("mismatch", ref | {"groups": writer.descriptor()})
                check(review, store.get("mismatch"))

    def test_reference_transfer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = Store(root, "development", create=True)
            store.put("releases/Q", {"scope": {"model": "M1", "stratum": "S"}})
            store.put("references/R04", {"witness": True})
            store.put("references/R04.groups/chunk", b"proof", binary=True)
            for role in ("native", "diagnostic", "minimal/1/A", "profile/B"):
                slot = workload.plan()["R04/" + role]
                task = {
                    "key": slot.block or slot.key,
                    "member": "collegemsg/M1/27611",
                    "exclusive": True,
                    "audits": [slot.audit] if slot.audit else [],
                }
                job = root / slot.role
                job.mkdir(mode=0o700)
                grant = {"task": task, "release": "Q", "stratum": "S"}
                transport.transfer(root, job, grant, "development")
                dst = Store(job, "development")
                self.assertTrue(dst.has("releases/Q"))
                self.assertEqual(dst.has("references/R04"), bool(slot.audit))
                self.assertEqual(
                    dst.has("references/R04.groups/chunk"), bool(slot.audit)
                )

    def test_unreported_norms(self):
        left = {"0": {"memory": [1.01, 2.0], "incidence": [1, 2]}}
        right = {"0": {"memory": [1.0, 2.00001], "incidence": [2, 1]}}
        full = compare_state(left, right, 1, "M1")
        with patch("aai.exposure.hypot", side_effect=AssertionError):
            self.assertEqual(
                compare_state(left, right, 1, "M1", collect_errors=False),
                full | {"errors": {}},
            )
            for invalid in (False, 1, float("nan"), float("inf"), -1e308):
                right["0"]["memory"][1] = 1e308
                left["0"]["memory"][1] = invalid
                with self.assertRaises(ValueError):
                    compare_state(left, right, 1, "M1", collect_errors=False)
