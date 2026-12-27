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
from aai.fleet import capsule, graph, transport
from aai.fleet.__main__ import dispatch, enroll
from aai.fleet.agent import Agent
from aai.fleet.controller import Controller
from aai.fleet.rehearsal import rehearsal_slots
from aai.fleet.verification import SerialVerification, VerificationPool, _core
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
        if len(cpus) < 2:
            self.skipTest("one reader and one writer require two physical cores")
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
        # Separate grants for the two original development siblings.
        plan = graph.compile_plan(True).copy()
        original = next(t for t in plan.values() if t["family"] == "isolated")
        del plan[original["key"]]
        for group in original["groups"]:
            key = original["unit"] + "#" + str(group)
            plan[key] = original | {"key": key, "groups": [group]}
        self.enterContext(patch.object(graph, "compile_plan", return_value=plan))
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
        self.assertEqual(len(c.step()), 1)
        capture()
        self.assertEqual(len(c.step()), 2)
        for row in c._pending():
            self.assertTrue(agents[row["lane"]].once())
            os.sched_setaffinity(0, affinity)
        limits = {"retained_bytes": 2**27, "temporary_bytes": 2**25}

        def clone(name):
            target = Controller(shutil.copytree(root, folder / name), True)
            self.addCleanup(target.db.close)
            target._reader(original)
            return target

        single = clone("single")
        interrupted = clone("interrupted")
        timings = {}

        def measure(controller, label, pool):
            start = controller.db.execute("select max(seq) from events").fetchone()[0]
            before = _allocated(controller.root)
            began = time.monotonic_ns()
            with pool:
                startup = time.monotonic_ns() - began
                run = time.monotonic_ns()
                dispatch(controller, time.time_ns() + 5 * 10**9)
                wall = time.monotonic_ns() - run
            total = time.monotonic_ns() - began
            events = [
                (e, json.loads(d))
                for e, d in controller.db.execute(
                    "select event,detail from events where seq>? order by seq", (start,)
                )
            ]
            self.assertEqual(len(_outputs(controller)), 5, events[-8:])
            self.assertFalse(controller._pending())
            self.assertFalse(
                any(
                    e in ("verification discarded", "verification lost")
                    for e, _ in events
                )
            )
            costs = {
                event: [count, ns] for event, count, ns, _ in controller.cut()["costs"]
            }
            self.assertEqual(costs["verification"][0], 2)
            self.assertEqual(costs["capture"][0], 2)
            self.assertEqual(costs["receipt"][0], 2)
            self.assertEqual(costs["commit"][0], 2)
            self.assertEqual(costs["revalidation"][0], 2)
            self.assertEqual(
                [d["reused_inputs"] for e, d in events if e == "verification"],
                [False, True],
            )
            self.assertEqual(controller.cut()["verification_queue"]["observed"], 2)
            timings[label] = {
                "startup_ns": startup,
                "loop_ns": wall,
                "including_shutdown_ns": total,
                "verified_per_second": 2e9 / wall,
                "costs": costs,
                "busy_ns": sum(d["elapsed_ns"] for e, d in events if e == "controller"),
                "queue_ns": [d["queue_ns"] for e, d in events if e == "verification"],
                "reader_peak_kib": max(
                    d.get("peak_kib", 0) for e, d in events if e == "verification"
                )
                if label == "detached"
                else None,
                "parent_cache_hits": sum(
                    d["reused_inputs"] for e, d in events if e == "verification"
                ),
                "paired_transfer_ns": [
                    json.loads(d)["elapsed_ns"]
                    for (d,) in controller.db.execute(
                        "select detail from events where event='transfer' order by seq desc limit 2"
                    )
                ],
                "paired_worker_ns": [
                    json.loads(r)["elapsed_ns"]
                    for (r,) in controller.db.execute(
                        "select receipt from attempts order by started desc limit 2"
                    )
                ],
                "lease_renewals": sum(
                    d["renewal"] for e, d in events if e == "receipt"
                ),
                "allocated_delta": _allocated(controller.root) - before,
                "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "refill_ns": [
                    json.loads(d)["wait_ns"]
                    for (d,) in controller.db.execute(
                        "select detail from events where event='reserved' order by seq desc limit 2"
                    )
                ],
            }
            if label == "detached":
                order = [e for e, d in events]
                self.assertLess(
                    max(
                        i for i, e in enumerate(order) if e == "verification submitted"
                    ),
                    order.index("commit"),
                )

        options = {"cores": (cpus[-1],), "memory_bytes": 2**33, **limits}
        os.sched_setaffinity(0, {cpus[0]})
        measure(c, "serial", SerialVerification(c, **limits))
        os.sched_setaffinity(0, {cpus[0], cpus[-1]})
        measure(single, "detached", VerificationPool(single, **options))
        self.assertEqual(_outputs(c), _outputs(single))
        c = interrupted
        with VerificationPool(c, **options) as pool:
            reader = next(iter(pool.readers.values()))
            for path in (
                c.folder / "control.sqlite",
                c.folder / "keys" / lanes[0].name,
                c.journal.base / "authority.key",
            ):
                with self.assertRaises(PermissionError):
                    reader.submit(os.open, path, os.O_RDONLY).result(timeout=5)
            with self.assertRaises(PermissionError):
                reader.submit(
                    os.open, c.journal.base / "authority.key", os.O_WRONLY
                ).result(timeout=5)
            with patch.object(pool, "temporary", 1):
                c.reconcile()
            self.assertFalse(pool.pending)
            self.assertTrue(all(r["status"] == "publishing" for r in c._pending()))
            c.reconcile()
            self.assertEqual(len(pool.pending), 2)
            for task in pool.pending.values():
                task.future.result(timeout=5)
            row = c._pending()[0]
            token = row["token"]
            task = json.loads(row["grant"])["task"]
            # Even an authenticated addition to *this* child invalidates the
            # old result. A disjoint sibling's receipt is still valid.
            with c.journal.writer(c.units[task["unit"]], task["groups"][0]):
                pass
            c.reconcile()
            self.assertNotIn(token, pool.pending)
            self.assertEqual(c._active(row)["receipt"], row["receipt"])
            self.assertEqual(len(_outputs(c)), 4)
            self.assertEqual(c._active(row)["status"], "publishing")
            c.reconcile()
            pool.pending[token].future.result(timeout=5)
            parent = task["parents"][0]
            original_output = _outputs(c)[parent]
            with c.db:
                c.db.execute(
                    "update attempts set output=? where id=?", (encode({}), parent)
                )
            c.reconcile()
            self.assertNotIn(token, pool.pending)
            self.assertEqual(c._active(row)["status"], "publishing")
            with c.db:
                c.db.execute(
                    "update attempts set output=? where id=?", (original_output, parent)
                )
            # Lose a real reader process. Retry the captured receipt without
            # reissuing any grant or misclassifying the missing service time.
            from concurrent.futures.process import BrokenProcessPool

            with self.assertRaises(BrokenProcessPool):
                reader.submit(os._exit, 17).result(timeout=5)
            c.reconcile()
            self.assertEqual(c._active(row)["status"], "publishing")
            c.reconcile()
            self.assertEqual(_outputs(c), _outputs(single))
            self.assertEqual(
                c.db.execute("select count(*) from attempts").fetchone()[0], 5
            )
            costs = {e: [n, ns] for e, n, ns, _ in c.cut()["costs"]}
            self.assertEqual(costs["verification discarded"][0], 2)
            self.assertEqual(costs["verification lost"], [1, None])
            self.assertEqual(costs["verification"][0], 4)
            timings["faults"] = costs
        print(json.dumps(timings, sort_keys=True))

    def test_interrupted_submission_has_unknown_cost(self):
        import sqlite3

        from aai.fleet.controller import SCHEMA

        # A writer can disappear after recording submission. Reopening must
        # count this work once and retain the observed duration of other work.
        self.enterContext(patch.dict(os.environ, _ENV))
        c = Controller.__new__(Controller)
        c.db = sqlite3.connect(":memory:")
        self.addCleanup(c.db.close)
        c.db.row_factory = sqlite3.Row
        c.db.executescript(SCHEMA)
        c.dev, c.ns, c.version = True, "development", "dev"
        c.config = {"namespace": c.ns, "slots": {}, "code": c.version}
        with c.db:
            c.db.execute(
                "insert into control values('running','development','dev',null,0)"
            )
            c.log("verification submitted", token="abandoned")
            seq = c.log("verification submitted", token="completed")
            c.log(
                "verification",
                token="completed",
                submission=seq,
                elapsed_ns=34,
                queue_ns=8,
            )
        for _ in range(2):
            with SerialVerification(c, retained_bytes=1, temporary_bytes=1):
                costs = {event: [n, ns] for event, n, ns, _ in c.cut()["costs"]}
                self.assertEqual(costs["verification lost"], [1, None])
                self.assertEqual(costs["verification"], [1, 34])
                self.assertEqual(
                    c.cut()["verification_queue"], {"observed": 1, "elapsed_ns": 8}
                )
