"""Two generated, authenticated returns. No trained data or service credentials."""

import json
import os
import resource
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aai import admission
from aai.fleet import capsule, transport
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.controller import Controller
from aai.fleet.rehearsal import rehearsal_slots
from aai.fleet.verification import VerificationPool, _core
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery.host import _ENV
from aai.recovery.store import Store


def _allocated(root):
    return sum(p.stat().st_blocks * 512 for p in root.rglob("*"))


def _outputs(c):
    return dict(c.db.execute("select id,output from attempts where status='accepted'"))


class TestVerification(unittest.TestCase):
    def test_receipt_recovery_pinned_readback(self):
        affinity = os.sched_getaffinity(0)
        cpus = list({_core(cpu): cpu for cpu in sorted(affinity)}.values())
        if len(cpus) < 3:
            self.skipTest("two readers and one writer require three physical cores")
        self.addCleanup(os.sched_setaffinity, 0, affinity)
        self.enterContext(patch.dict(os.environ, _ENV))
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        root = folder / "controller"
        lanes = [folder / "first", folder / "second"]
        for directory in (root, *lanes):
            directory.mkdir(mode=0o700)
        Store(root, "development", create=True)
        case = admission.generated("M1", "collegemsg")
        capsule.seal(root, case)
        settings = rehearsal_slots(lanes, digest(case.decision["runtime"]))
        atomic(root / "fleet/lanes.json", encode(settings))
        agents = {}
        for lane in lanes:
            enroll(root, lane.name, True)
            agents[lane.name] = Agent(lane, True)
            self.addCleanup(agents[lane.name].lock.close)
        c = Controller(root, True, create=True)
        self.addCleanup(c.db.close)
        delivered = []
        send = transport.send

        def interrupted(path, *args, **kwargs):
            send(path, *args, **kwargs)
            if path.name == "grant" and path.parent == lanes[1] and not delivered:
                delivered.append(path)
                raise InterruptedError("lost notification after rename")

        with patch.object(transport, "send", interrupted):
            c.schedule()
        self.assertCountEqual(
            [r["status"] for r in c._pending()], ["transfer", "issued"]
        )

        def capture():
            for row in c._pending():
                self.assertTrue(agents[row["lane"]].once())
                os.sched_setaffinity(0, affinity)
                self.assertTrue(c._handoff(row, row["expires"], capture=True))
            for row in c._pending():
                self.assertEqual(row["status"], "publishing")
                self.assertIsNone(json.loads(row["receipt"])["error"])

        capture()
        self.assertEqual(
            c.db.execute(
                "select count(*) from events where event='recovered grant'"
            ).fetchone()[0],
            1,
        )
        # Reuse the identical two sealed returns from the same receipt boundary.
        # Neither path executes another model or reissues a grant.
        serial = Controller(shutil.copytree(root, folder / "serial"), True)
        single = Controller(shutil.copytree(root, folder / "single"), True)
        self.addCleanup(single.db.close)
        self.addCleanup(serial.db.close)
        serial._reader(json.loads(serial._pending()[0]["grant"])["task"])
        timings = {}

        def measure(controller, label):
            before = _allocated(controller.root)
            started = time.monotonic_ns()
            busy = 0
            depth = 0
            retained = 0
            while True:
                begin = time.monotonic_ns()
                controller.reconcile()
                busy += time.monotonic_ns() - begin
                if not controller._pending():
                    break
                self.assertLess(time.monotonic_ns() - started, 30_000_000_000)
                waiting = controller.verification.pending
                depth = max(depth, len(waiting))
                retained = max(retained, sum(p.snapshot[1] for p in waiting.values()))
                for job in waiting.values():
                    job.future.result(timeout=30)
            wall = time.monotonic_ns() - started
            self.assertEqual(len(_outputs(controller)), 2)
            timings[label] = {
                "wall_ns": wall,
                "writer_ns": busy,
                "accepted_per_second": 2e9 / wall,
                "peak_pending": depth,
                "retained_bytes": retained,
                "writer_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "allocated_delta": _allocated(controller.root) - before,
            }

        measure(serial, "serial")
        limits = {
            "retained_bytes": 2**27,
            "temporary_bytes": 2**25,
            "memory_bytes": 2**34,
        }
        start = time.monotonic_ns()
        with VerificationPool(single, cores=(cpus[-1],), **limits):
            timings["single_start_ns"] = time.monotonic_ns() - start
            measure(single, "single")
        self.assertEqual(_outputs(single), _outputs(serial))
        self.assertEqual(timings["single"]["peak_pending"], 1)
        start = time.monotonic_ns()
        pool = self.enterContext(VerificationPool(c, cores=tuple(cpus[-2:]), **limits))
        timings["pool_start_ns"] = time.monotonic_ns() - start
        reader = next(iter(pool.readers.values()))
        with self.assertRaises(PermissionError):
            reader.submit(os.open, c.folder / "control.sqlite", os.O_RDONLY).result(
                timeout=5
            )
        with self.assertRaises(PermissionError):
            reader.submit(
                os.open, c.journal.base / "authority.key", os.O_WRONLY
            ).result(timeout=5)
        measure(c, "parallel")
        self.assertEqual(_outputs(c), _outputs(serial))
        self.assertEqual(timings["parallel"]["peak_pending"], 2)
        events = [
            json.loads(d)
            for (d,) in c.db.execute(
                "select detail from events where event='verification'"
            )
        ]
        self.assertEqual(len({e["pid"] for e in events}), 2)
        timings["readers"] = events
        timings["workers"] = [
            json.loads(r)["elapsed_ns"]
            for (r,) in c.db.execute("select receipt from attempts")
        ]
        print(json.dumps(timings, sort_keys=True))
        # Change an accepted parent's ledger operand after child readback.
        # The writer must refuse the cached answer and retain its receipt.
        c.schedule()
        self.assertEqual(len(c._pending()), 1)
        capture()
        os.sched_setaffinity(0, pool.writer)
        with patch.object(pool, "temporary", 1):
            c.reconcile()
        self.assertFalse(pool.pending)
        (row,) = c._pending()
        token = row["token"]
        self.assertEqual(row["status"], "publishing")
        self.assertEqual(
            c.db.execute(
                "select failures from handoff where token=?", (token,)
            ).fetchone()[0],
            1,
        )
        c.reconcile()
        pool.pending[token].future.result(timeout=30)
        parent = json.loads(row["grant"])["task"]["parents"][0]
        output = _outputs(c)[parent]
        with c.db:
            c.db.execute(
                "update attempts set output=? where id=?", (encode({}), parent)
            )
        c.reconcile()
        self.assertNotIn(token, pool.pending)
        self.assertEqual(c._active(row)["receipt"], row["receipt"])
        self.assertEqual(c._active(row)["status"], "publishing")
        with c.db:
            c.db.execute("update attempts set output=? where id=?", (output, parent))
        c.reconcile()
        pool.pending[token].future.result(timeout=30)
        c.reconcile()
        self.assertFalse(c._pending())
        self.assertEqual(len(_outputs(c)), 3)
        self.assertEqual(c.db.execute("select count(*) from attempts").fetchone()[0], 3)
