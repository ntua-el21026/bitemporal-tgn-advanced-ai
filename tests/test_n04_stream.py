"""One generated full-replay schedule. No calibration or performance claims."""

import json
import tempfile
import unittest
from base64 import b64decode, b64encode
from pathlib import Path

from aai.admission import generated
from aai.lineage import digest
from aai.recovery import continuation, service
from aai.recovery.chunks import Rows, stream_to
from aai.recovery.policies import rules
from aai.recovery.store import Store
from aai.recovery.workload import build


class Stream(unittest.TestCase):
    def test_group_chain(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp), "development", create=True)
            case = generated("M1", "collegemsg", role="recovery")
            w = build(case, "R02")
            pool = 1_000_000
            unbounded = service.run(w, "A", pool)
            with stream_to(store, "reference"):
                store.put("reference", service.reference(w))
            with stream_to(store, "minimal"):
                store.put("minimal", service.run(w, "A", pool))
            with stream_to(store, "audit"):
                execution = service.Execution(w, rules(w, "A", pool), audit=True)
                execution.prepare()
                execution.serve()
                execution.prepare()
                blob, pin = continuation.capture(execution)
                del execution
                resumed = continuation.resume(w, "A", pool, blob, pin, store=store)
                store.put("audit", resumed.complete())
            measured = store.get("minimal")
            audit = store.get("audit")
            ref = store.get("reference")
            self.assertIsInstance(measured["groups"], Rows)
            counts = service.verify(w, "A", pool, measured, audit, ref)
            self.assertEqual(
                digest(unbounded),
                digest(measured | {"groups": list(measured["groups"])}),
            )
            info = measured["groups"].record
            print(
                json.dumps(
                    {
                        "route": w.schedule,
                        "group_chunks": info["count"],
                        "applications": counts["applications"],
                        "journal_bytes": info["journal_bytes"],
                        "answer_queries": counts["queries"],
                        "receipt_bytes": len(blob),
                        "identical_group_operands": True,
                    }
                )
            )
            # Alter the same interior traversal in both paths and issue fresh chunk links.
            for key, source in (("bad", measured), ("bad-audit", audit)):
                with stream_to(store, key):
                    writer = service.collect(w)
                    for i, row in enumerate(source["groups"]):
                        if i == 3:
                            raw = bytearray(b64decode(row["steps"]))
                            raw[3] ^= 1
                            row["steps"] = b64encode(raw).decode("ascii")
                        writer.append(row)
                    store.put(key, source | {"groups": writer.descriptor()})
            with self.assertRaisesRegex(ValueError, "incorrect service"):
                service.verify(
                    w, "A", pool, store.get("bad"), store.get("bad-audit"), ref
                )
            stale = store.get("minimal", raw=True)
            stale["groups"]["tail"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "chain"):
                list(Rows(store, "minimal", stale["groups"]))
