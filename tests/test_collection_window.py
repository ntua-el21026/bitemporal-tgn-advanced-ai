"""Small regressions for deadline, reader, and allocation handling."""

import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from test_successor import END, FIRST, N, T, machines

from aai import admission
from aai.fleet import (
    capsule,
    capture,
    controller,
    physical,
    standing,
    storage,
    verification,
)
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.rehearsal import rehearsal_slots
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery.host import _ENV
from aai.recovery.store import Store


class Collection(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def test_capacity_rematch_requires_swap(self):
        permit, _, cap, resources = machines(digest("runtime"), digest("member"), {})
        at = T + 30 * N
        keys = ["first", "second"]
        jobs = {k: FIRST | {"key": k} for k in keys}
        slots = {k: cap["slots"]["legacy"] | {"allowed": keys} for k in ("x", "y")}
        cap.update(
            windows=resources["windows"],
            slots=slots,
            pricing="diagnosis",
            standing={"capture": {"depth": 2, "memory": 8192, "bytes": 8192}},
        )
        c = controller.Controller.__new__(controller.Controller)
        c.folder = c.root = self.base
        c.db = sqlite3.connect(":memory:")
        self.addCleanup(c.db.close)
        c.db.row_factory = sqlite3.Row
        c.db.executescript(controller.SCHEMA)
        c.db.execute("create table captures(token primary key,size)")
        c.db.executemany(
            "insert into tasks values(?,'ready',0,?,'[]',null)",
            [(k, T + i) for i, k in enumerate(keys)],
        )
        member = standing.member_path(self.base, FIRST["member"])
        member.parent.mkdir(parents=True)
        member.touch()
        c.graph, c.slots, c.reviewed = jobs, slots, True
        c.present = lambda *_: True
        c.row = lambda: {"mode": "running", "assessment": None}
        c.supervise_until = END
        c.standing = cap["standing"] | {
            "renewed_until": END,
            "permit": permit,
            "capacity": cap,
            "identity": digest(cap),
        }
        attempts = []

        def claim(lane, t, doc):
            key = t["key"]
            self.assertEqual(doc["wave"][lane]["key"], key)
            attempts.append((lane, key))
            if (lane, key) == ("x", "first"):
                raise physical.CapacityHeld("local pressure")
            return lane, key

        c.claim = claim
        with (
            patch.object(standing, "time_ns", return_value=at),
            patch.object(controller, "time_ns", return_value=at),
        ):
            self.assertEqual(c.schedule(), [("y", "first"), ("x", "second")])
        self.assertEqual(attempts, [("x", "first"), ("y", "first"), ("x", "second")])

    def test_memory_and_member_scope(self):
        # Warm cache is larger than the next read. All four operand classes
        # count, even when only one uncached packet crosses the wire.
        sizes = {"file": 11, "projection": 12, "history": 13, "parents": 14}
        cache = {"old": 100}
        limits = ({"sizes": sizes}, cache, ["file"], 17, 5, 11)
        with self.assertRaisesRegex(verification.ReadCapacity, "reader input"):
            verification._read_budget(*limits, 116, 2**30)
        total, wire, peak = verification._read_budget(*limits, 117, 2**30)
        self.assertEqual((total, wire), (50, 33))
        with self.assertRaisesRegex(verification.ReadCapacity, "concurrent"):
            verification._read_budget(*limits, 117, peak - 1)
        p = capture._Readers.__new__(capture._Readers)
        p.binding = {"memory": peak + 100}
        p.active = {"token": SimpleNamespace(reserved=peak, pending=[])}
        p.idle = {"reader": SimpleNamespace(cache=cache)}
        self.assertEqual(p.available_bytes(), 0)
        p.retry = {}
        base = {"boot": "a", "profiles": ["common"], "members": ["assigned"]}
        p.positions = {
            "wrong": base,
            "ok": base | {"members": ["other"]},
            "self": base | {"members": ["other"], "boot": "b"},
        }
        g = {"task": {"profile": "common", "member": "other"}, "boot": "b"}
        self.assertEqual(list(p.available(SimpleNamespace(dev=False), g)), ["ok"])

    def test_volume_rename_destination_first(self):
        old, new = self.base / "one", self.base / "two"
        old.write_bytes(b"one")
        meter = storage.Volume(self.base)
        self.addCleanup(meter.close)
        meter.snapshot()
        old.rename(new)
        # Deliver the same dirty paths in the problematic order deterministically.
        changes = dict.fromkeys((new, old))
        with patch.object(meter, "_events", side_effect=[changes, set()]):
            report, initial, changed = meter.snapshot()
        self.assertFalse(initial)
        self.assertEqual(changed, 2)
        reference = storage.sample(self.base)
        for key in ("files", "allocated", "logical", "aliases"):
            self.assertEqual(report.get(key, 0), reference.get(key, 0))

    def test_volume_publication_and_recovery(self):
        root = self.base
        c = SimpleNamespace(root=root, folder=root)
        source = root / "source"
        source.write_bytes(b"a" * 4096)
        os.link(source, root / "cache")

        def compare(expected):
            report = physical._report(c)
            reference = storage.sample(root)
            print(
                "Generated snapshot",
                report["method"],
                report["inventory_ns"],
                report["changed"],
            )
            self.assertEqual(report["method"], expected)
            for key in ("files", "allocated", "logical", "aliases"):
                self.assertEqual(report.get(key, 0), reference.get(key, 0))

        compare("initial")
        self.addCleanup(c._volume.close)
        nested = root / "unit"
        nested.mkdir()
        (nested / "one").write_bytes(b"b" * 12)
        with source.open("ab") as out:
            out.write(b"c" * 8192)
        (root / "control.sqlite-wal").write_bytes(b"d" * 1024)
        compare("delta")
        (root / "control.sqlite-wal").unlink()
        (nested / "one").rename(nested / "two")
        compare("delta")
        nested.rename(root / "changed")
        compare("reconcile")
        compare("initial")
        self.addCleanup(c._volume.close)
        (root / "cache").unlink()
        compare("reconcile")

    def test_receipt_at_stop_to_idle_reader(self):
        allowed = os.sched_getaffinity(0)
        cpus = list({verification._core(i): i for i in sorted(allowed)}.values())
        if len(cpus) < 2:
            self.skipTest("requires two isolated physical cores")
        self.addCleanup(os.sched_setaffinity, 0, allowed)
        os.sched_setaffinity(0, {cpus[0]})
        self.enterContext(patch.dict(os.environ, _ENV))
        root, lane = self.base / "controller", self.base / "lane"
        root.mkdir(mode=0o700)
        lane.mkdir(mode=0o700)
        Store(root, "development", create=True)
        case = admission.generated("M1", "collegemsg")
        capsule.seal(root, case)
        cfg = rehearsal_slots([lane], digest(case.decision["runtime"]))
        slot = cfg["slots"]["lane"]
        amounts = {"retained": 2**26, "temporary": 2**26}
        slot.update(
            chunk=1,
            envelopes={
                k: dict(**v, worker=amounts, controller=amounts)
                for k, v in slot["profiles"].items()
            },
        )
        atomic(root / "fleet/lanes.json", encode(cfg))
        enroll(root, lane.name, True)
        agent = Agent(lane, True)
        self.addCleanup(agent.lock.close)
        c = controller.Controller(root, True, create=True)
        self.addCleanup(c.db.close)
        self.addCleanup(capture.shutdown, c)
        volumes = {
            k: {"initial": 0, "limit": 2**31, "protected": 2**20}
            for k in ("controller", slot["boot"])
        }
        c.standing = {
            "capacity": {"storage": volumes},
            "outside": dict.fromkeys(volumes, 0),
            "capture": {
                "memory": 2**31,
                "bytes": 2**26,
                "depth": 1,
                "reserve": 2**20,
                "reader_cpu": cpus[1],
            },
        }
        self.enterContext(patch.object(c, "configure"))
        stop = time.time_ns() + 60 * N
        until = stop + 30 * N
        self.enterContext(
            patch.object(
                standing,
                "proposal",
                lambda c, jobs, now: {
                    "wave": {lane: {"key": k} for lane, k in jobs.items()}
                },
            )
        )
        self.enterContext(
            patch.object(
                standing,
                "bind",
                lambda c, g, doc: g.update(stop=stop, collect_until=until),
            )
        )
        (token,) = c.schedule()
        self.assertTrue(agent.once())
        receipt = lane / "jobs" / token / "receipt"
        os.utime(receipt, ns=(stop, stop))
        pool = capture._pool(c)
        name, spec = next(iter(pool.positions.items()))
        idle = verification.Channel(pool.epoll, spec, c.version)
        pool.idle[name] = idle
        self.enterContext(patch.object(controller, "time_ns", return_value=stop + 1))
        self.enterContext(patch.object(capture, "time_ns", return_value=stop + 1))
        observed = []
        drain = capture.drain

        def before(c):
            observed.append(c.wakeup(stop + 1, until))
            drain(c)

        with patch.object(capture, "drain", before):
            c.step()
        self.assertTrue(
            c._pending(),
            [
                tuple(r)
                for r in c.db.execute(
                    "select event, detail from events order by seq desc limit 4"
                )
            ],
        )
        (row,) = c._pending()
        self.assertEqual(row["status"], "captured")
        self.assertEqual(json.loads(row["receipt"])["written_ns"], stop)
        self.assertLess(observed[0], until)
        # A receipt first written one nanosecond later may not use that
        # remaining interval. Check admission without committing the mutation.
        late = encode(json.loads(row["receipt"]) | {"written_ns": stop + 1})
        c.db.execute("savepoint boundary")
        try:
            c.db.execute("update attempts set receipt=? where token=?", (late, token))
            with self.assertRaisesRegex(ValueError, "receipt outside captured lease"):
                c.publish(c._pending()[0], None)
        finally:
            c.db.execute("rollback to boundary")
            c.db.execute("release boundary")
        self.assertIs(pool.active[token], idle)
        self.assertEqual(idle.until, until)
        deadline = time.monotonic() + 12
        while idle.response is None and time.monotonic() < deadline:
            pool.epoll.poll(0.1)
            capture.supervise(c)
            self.assertIn(token, pool.active)
        self.assertIsNotNone(idle.response)
        capture.drain(c)
        self.assertFalse(c._pending())
        result = c.db.execute(
            "select status,ended from attempts where token=?", (token,)
        ).fetchone()
        self.assertIn(result["status"], ("continued", "accepted"))
        self.assertLess(result["ended"], until)
        print(
            "Generated at-stop return",
            result["status"],
            "wire",
            idle.sent,
            "input",
            idle.inputs,
            "reserved",
            idle.reserved,
        )
