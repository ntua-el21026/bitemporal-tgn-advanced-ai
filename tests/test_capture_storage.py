"""One generated lane. Exercise the normal durable dispatch and return path."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from aai import admission
from aai.fleet import capsule, capture, physical, standing, storage
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.controller import Controller
from aai.fleet.rehearsal import rehearsal_slots
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery.host import _ENV
from aai.recovery.store import Store


class Captured(unittest.TestCase):
    def test_native_inbox(self):
        affinity = os.sched_getaffinity(0)
        self.addCleanup(os.sched_setaffinity, 0, affinity)
        self.enterContext(patch.dict(os.environ, _ENV))
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        root, lane = folder / "controller", folder / "lane"
        root.mkdir(mode=0o700)
        lane.mkdir(mode=0o700)
        Store(root, "development", create=True)
        member = admission.generated("M1", "collegemsg")
        capsule.seal(root, member)
        cfg = rehearsal_slots([lane], digest(member.decision["runtime"]))
        slot = cfg["slots"]["lane"]
        bound = {"retained": 2**26, "temporary": 2**26}
        slot.update(
            chunk=1,
            envelopes={
                k: dict(**v, worker=bound, controller=bound)
                for k, v in slot["profiles"].items()
            },
        )
        atomic(root / "fleet/lanes.json", encode(cfg))
        enroll(root, lane.name, True)
        agent = Agent(lane, True)
        self.addCleanup(agent.lock.close)
        volumes = {
            k: {"initial": 0, "limit": 2**31, "protected": 2**20}
            for k in ("controller", slot["boot"])
        }
        terms = {
            "capacity": {"storage": volumes},
            "capture": {"memory": 2**26, "bytes": 2**26, "depth": 1, "reserve": 2**20},
            "outside": dict.fromkeys(volumes, 0),
        }

        def controller(create=False):
            c = Controller(root, True, create=create)
            self.addCleanup(c.db.close)
            c.standing = terms
            self.enterContext(patch.object(c, "configure"))
            return c

        # Development grants have no production credentials or policy clock.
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
                lambda c, g, doc: g.update(
                    stop=slot["until_ns"] - 10**9, collect_until=slot["until_ns"]
                ),
            )
        )
        c = controller(True)

        def run():
            self.assertTrue(agent.once())
            os.sched_setaffinity(0, affinity)
            c.reconcile()

        def trace():
            return [
                tuple(x)
                for x in c.db.execute(
                    "select event,detail from events order by seq desc limit 3"
                )
            ]

        self.assertTrue(c.schedule(), trace())
        run()
        (first,) = c._pending()
        self.assertEqual(first["status"], "captured", trace())
        self.assertFalse(
            c.db.execute("select 1 from tasks where state='accepted'").fetchone()
        )
        with patch("aai.fleet.storage.available", return_value=0):
            self.assertFalse(c.schedule())
        self.assertEqual(len(c._pending()), 1)
        self.assertTrue(c.schedule(), trace())
        self.assertEqual(len(c._pending()), 2)
        replacement = next(r for r in c._pending() if r["token"] != first["token"])
        self.assertEqual(
            physical._read(c, "issue/" + replacement["token"])["overlap"], []
        )
        run()
        self.assertCountEqual(
            [r["status"] for r in c._pending()], ["captured", "publishing"], trace()
        )
        c.db.close()
        c = controller()
        # A detached or corrupted old lane can no longer influence this publication.
        folder = lane / "jobs" / first["token"]
        folder.rename(lane / "offline")
        capture.drain(c)
        self.assertEqual(
            c.db.execute(
                "select status from attempts where token=?", (first["token"],)
            ).fetchone()[0],
            "continued",
            trace(),
        )
        c.publish(first, None)
        c.reconcile()
        self.assertEqual(c._pending()[0]["status"], "captured", trace())
        capture.drain(c)
        self.assertTrue(c.schedule(), trace())
        run()
        (latest,) = c._pending()
        self.assertEqual(latest["status"], "captured", trace())
        captures = [
            json.loads(r[0])
            for r in c.db.execute("select detail from events where event='capture'")
        ]
        self.assertGreater(captures[-1]["reused_bytes"], 0)
        self.assertGreater(storage.sample(lane, lane=True)["aliases"], 0)
        self.assertEqual(len(captures), 3)
        # Simulate the settlement gap and verify idempotence.
        with c.db:
            c.db.execute("delete from allocation where id=?", (first["token"],))
        physical.settle(c)
        physical.settle(c)
        self.assertEqual(
            c.db.execute(
                "select count(*) from allocation where id=?", (first["token"],)
            ).fetchone()[0],
            1,
        )
        footprint = physical.retained(c)
        self.assertGreater(footprint["controller"]["allocated"], 0)
        self.assertTrue(footprint[slot["boot"]]["growth"])
        with c.db:
            c.db.execute(
                "update captures set body=x'00' where token=?", (latest["token"],)
            )
        capture.drain(c)
        self.assertEqual(
            c.db.execute(
                "select status from attempts where token=?", (latest["token"],)
            ).fetchone()[0],
            "failed",
        )
        print("Generated durable captures", captures)

    def test_shared_and_ambiguous_peak(self):
        limits = {"boot": {"initial": 10, "protected": 20, "limit": 200}}
        footprint = {"boot": {"allocated": 42, "free": 121, "ambiguous": 12}}
        grant = {"boot": {"retained": 8, "temporary": 32}}
        report = storage.physical(limits, footprint, [grant, grant], 4)
        self.assertEqual(report["boot"]["outstanding"], 80)
        self.assertEqual(report["boot"]["free_after"], 5)
        with self.assertRaises(ValueError):
            storage.physical(limits, footprint, [grant] * 3, 4)

    def test_planner_and_rpc(self):
        from unittest.mock import mock_open

        from test_fleet_decisions import cut, simulated

        from aai.fleet import budget, graph, transport

        lane = Path("/lane")
        stats = """device test:/lane mounted on /lane with fstype nfs4 statvers=1.1
        per-op statistics
        READ: 5 7 0 12 256 0 0 0 0
        WRITE: 9 10 0 1024 12 0 0 0 0
        """
        with patch("builtins.open", mock_open(read_data=stats)):
            self.assertEqual(
                transport._rpc(lane),
                {"rpc_sent": 1036, "rpc_received": 268, "rpc_retransmissions": 3},
            )
            self.assertIsNone(transport._rpc(Path("/other")))
        task = next(
            t for t in graph.compile_plan(True).values() if t["family"] == "controls"
        )
        tasks = {task["key"]: task}
        slots, overhead = simulated(tasks)
        limit = {
            key: {"initial": 8, "protected": 16, "limit": 108}
            for key in ("first", "second", "controller")
        }
        state = cut() | {
            "retained": dict.fromkeys(limit, 3),
            "physical": {k: {"growth": {task["profile"]: 7}} for k in limit},
        }
        for slot in slots.values():
            charge = {"retained": 32, "temporary": 18}
            slot["envelopes"][task["profile"]].update(controller=charge, worker=charge)

        def preview():
            return budget.forecast(
                tasks,
                state,
                slots,
                overhead,
                1,
                phase="diagnosis",
                storage_limits=limit,
            )["expected"]

        result = preview()
        self.assertEqual(result["retained_bytes"]["controller"], 3)
        self.assertEqual(result["projected_growth_bytes"]["controller"], 7)
        self.assertEqual(result["peak_writes_bytes"]["controller"], 50)
        state["physical"]["controller"]["growth"].clear()
        self.assertIsNone(preview()["ns"])

    def test_handoff_cut(self):
        import sqlite3
        from types import SimpleNamespace

        from aai.fleet.handoff import Writer

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        old, target, lane = (root / k for k in ("old", "target", "lane"))
        for path in (old, target, lane):
            path.mkdir(mode=0o700)
        db = sqlite3.connect(target / "ledger")
        self.addCleanup(db.close)
        db.execute("create table grants(charge,terminal)")
        charge = {"controller": {"retained": 1024, "temporary": 128}}
        db.execute("insert into grants values(?,null)", (encode(charge),))
        raw = lane / "job"
        raw.write_bytes(bytes(16384))
        os.link(raw, lane / "alias")
        limits = {"controller": {"initial": 0}, "worker": {"initial": 0}}
        owner = SimpleNamespace(
            db=db,
            folder=old / "fleet",
            doc={"resources": {"storage": limits}},
            layout={"slots": {"a": {"boot": "worker", "root": str(lane)}}},
            links={"a": (lane, None)},
        )
        retained, active, volumes = Writer.accounting(owner, measured=True)
        self.assertEqual(active, [charge])
        self.assertEqual(
            retained["worker"], (raw.stat().st_blocks + lane.stat().st_blocks) * 512
        )
        self.assertGreater(volumes["controller"]["free"], 0)
