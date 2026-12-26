"""One generated disturbance and replacement, reusing the same durable results."""

import json
import os
import shutil
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import controller, transport
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.rehearsal import rehearsal_slots
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery import (
    commands,
    figures,
    gates,
    host,
    inputs,
    reduction,
    report,
    service,
)
from aai.recovery.ledger import Ledger
from aai.recovery.store import Store

KEY = "R02/2"
DEV = "development"


class Accounting(unittest.TestCase):
    def test_ceiling_and_false_totals(self):
        # The final event is available but cannot be admitted at its own score.
        w = SimpleNamespace(
            events=[SimpleNamespace(eid=i, tick=i, available=i) for i in range(2048)],
            groups=[SimpleNamespace(tick=2047, queries=[])],
        )
        self.assertEqual(service._creation_count(w, 1024), 1)
        w.events[1023:2047] = [
            SimpleNamespace(eid=i, tick=i, available=2048) for i in range(1023, 2047)
        ]
        self.assertEqual(service._creation_count(w, 1024), 0)
        # Two explicit expiries, a full buffer, a retroactive terminal update.
        events = [
            SimpleNamespace(eid=i, tick=min(i, a), available=a)
            for i, a in enumerate((0, 5, 2, 2, 2, 5, 6))
        ]
        group = SimpleNamespace(tick=6, queries=[])
        w = SimpleNamespace(events=events, groups=[group])
        cfg = {"policy": "D", "capacity": 2, "expiry_ticks": 2, "stride": 4}
        actions = [
            {"action": "expiry", "positions": [0], "tick": 2},
            {"action": "overflow", "positions": [2, 3], "tick": 2},
            {"action": "expiry", "positions": [4], "tick": 4},
            {"action": "terminal", "positions": [1, 5], "tick": 6},
            {"action": "restore", "source": "S0", "reused": 0},
        ]
        base = {"arrived": 7, "deferred": [6], "pool": []}
        before = {
            "admissions": 6,
            "applications": 4,
            "repeats": 0,
            "buffer_peak": 2,
            "expiry_flushes": 2,
            "overflow_flushes": 1,
            "wait_ticks": 4,
        }
        after = dict(
            before,
            applications=10,
            terminal_flushes=1,
            wait_ticks=6,
            groups=1,
            repairs=1,
            s0_restores=1,
            prefix_events_reused=0,
            replayed=6,
            repeats=4,
            buffer_fallbacks=1,
            candidates=0,
            eligible=0,
            queries=0,
        )
        prepared = dict(
            base,
            group=0,
            committed=[0, 2, 3, 4],
            pending=[1, 5],
            deadline=7,
            counts=before,
        )
        post = dict(
            base,
            group=1,
            committed=list(range(6)),
            pending=[],
            deadline=None,
            counts=after,
        )
        row = {"actions": actions, "prepared": {"policy": prepared}, "post": post}
        steps = [0, 2, 3, 4, *range(6)]
        ledger = Ledger(w, cfg)
        ledger.check(group, row, steps, 0)
        ledger.finish({"terminal": {"delayed": []}, "counts": after})
        after["repeats"] = 6
        with self.assertRaisesRegex(ValueError, "independent service counters"):
            Ledger(w, cfg).check(group, row, steps, 0)

    def test_distinct_restore_sources(self):
        # Admission order 0 2 3 5 4 1 6 7. Event 8 is the terminal target.
        events = [
            SimpleNamespace(eid=i, tick=i if i < 8 else 9, available=a)
            for i, a in enumerate((0, 7, 2, 3, 6, 5, 8, 9, 9))
        ]
        group = SimpleNamespace(tick=9, queries=[])
        w = SimpleNamespace(events=events, groups=[group])
        cfg = {"policy": "B", "slots": 2, "pool_bytes": 20, "stride": 2}

        def cp(pin, size, tick, positions):
            return {
                "pin": pin,
                "bytes": size,
                "positions": positions,
                "group": 0,
                "tick": tick,
                "phase": "ingress",
            }

        short, long = cp("short", 8, 2, [0, 2]), cp("long", 9, 5, [0, 2, 3, 5])
        large = cp("large", 22, 7, list(range(6)))
        last = cp("last", 7, 9, list(range(8)))
        actions = [
            {"action": "write", "entry": short},
            {"action": "write", "entry": long},
            {"action": "invalidation", "pin": "long", "rank": 3},
            {"action": "restore", "source": "short", "reused": 2},
            {"action": "invalidation", "pin": "short", "rank": 1},
            {"action": "restore", "source": "S0", "reused": 0},
            {"action": "write", "entry": large},
            {"action": "oversize", "pin": "large"},
            {"action": "write", "entry": last},
        ]
        counts = {
            "admissions": 8,
            "applications": 15,
            "replayed": 9,
            "repeats": 7,
            "repairs": 2,
            "buffer_fallbacks": 0,
            "s0_restores": 1,
            "checkpoint_restores": 1,
            "checkpoints": 4,
            "oversize": 1,
            "invalidations": 2,
            "prefix_events_reused": 2,
            "checkpoint_reads": 3,
            "checkpoint_read_bytes": 25,
            "checkpoint_bytes": 46,
            "peak_staged_archive_bytes": 22,
            "peak_pool_bytes": 17,
            "pool_bytes": 7,
        }
        data = {
            "arrived": 9,
            "committed": list(range(8)),
            "pending": [],
            "deadline": None,
            "deferred": [8],
            "pool": [last],
        }
        totals = counts | {"groups": 1, "eligible": 0, "queries": 0, "candidates": 0}
        row = {
            "actions": actions,
            "prepared": {"policy": data | {"counts": counts, "group": 0}},
            "post": data | {"counts": totals, "group": 1},
        }
        ledger = Ledger(w, cfg)
        ledger.check(group, row, [0, 2, 3, 5, 3, 4, 5, *range(8)], 0)
        exposure = ledger.finish({"counts": totals, "terminal": {"delayed": []}})
        self.assertEqual(
            (
                exposure["retained"],
                exposure["terminal_retained"],
                exposure["repairs_with_checkpoint"],
                exposure["fifo_opportunities"],
            ),
            (3, 1, 2, 0),
        )

    def test_receipt_identity_and_progress(self):
        with TemporaryDirectory() as tmp:
            staging = Path(tmp) / "staging"
            target = Path(tmp) / "receipt"
            key = os.urandom(32)
            transport.send(staging, key, {"at": 1})
            os.utime(staging, ns=(1, 1))
            staging.replace(target)
            self.assertEqual(
                transport.receive(target, key, timestamp=True)["written_ns"],
                target.stat().st_ctime_ns,
            )
        attempts = [
            {
                "offered": 10,
                "audit_attempted": True,
                "audit_served": n,
                "audit": False,
                "eligible": False,
                "verified": None,
            }
            for n in (None, 3)
        ]
        support = reduction._audits(attempts)
        self.assertEqual(
            (
                support["started"],
                support["start_unknown"],
                support["served_queries"],
                support["served_unknown"],
                support["served_partial"],
                support["verified_queries"],
            ),
            (1, 1, 3, 1, 1, None),
        )
        # The detached exercise and provisional checks cannot populate RQ4.
        for publication in ("independent", "provisional", "excluded_or_pending"):
            raw = {
                "status": "complete",
                "eligible": True,
                "publication": publication,
                "offered": 0,
                "served": 0,
                "verified": 0,
            }
            slot = next(
                s[0] for s in commands.batches().values() if s[0].role == "native"
            )
            self.assertFalse(reduction._row(slot, raw)["eligible"])
        raw["publication"] = "standalone"
        self.assertTrue(reduction._row(slot, raw)["eligible"])

    def test_release_refuses_uncommitted_projection(self):
        for state in (
            None,
            "standalone",
            "independent",
            "provisional",
            "excluded_or_pending",
        ):
            with self.assertRaisesRegex(ValueError, "uncommitted production"):
                report._tables(
                    None,
                    [{"eligible": True, "publication": state}],
                    SimpleNamespace(namespace="production"),
                )

    def test_generated_disposition(self):
        target = os.getenv("AAI_RECOVERY_REVIEW")
        with nullcontext(target) if target else TemporaryDirectory() as path:
            folder = Path(path).resolve()
            self.assertFalse(any(folder.iterdir()))
            affinity = os.sched_getaffinity(0)
            try:
                self._exercise(folder)
            finally:
                os.sched_setaffinity(0, affinity)

    def _exercise(self, folder):
        root = folder / "primary"
        lane = folder / "lane"
        root.mkdir(mode=0o700)
        lane.mkdir(mode=0o700)
        store = Store(root, DEV, create=True)
        inputs.prepare(store, "M1")
        runtime = digest(inputs.projection(store, "M1").decision["runtime"])
        config = root / "fleet/lanes.json"
        atomic(config, encode(rehearsal_slots([lane], runtime)))
        enroll(root, lane.name, True)
        q = gates.qualify(Store(lane, DEV), (min(os.sched_getaffinity(0)),), "M1")
        transport.qualification(root, lane, DEV, q)
        release = gates.release(store, "M1", stratum=q)
        atomic(config, encode(rehearsal_slots([lane], runtime, q, release)))
        c = controller.Controller(root, True, create=True)
        worker = Agent(lane, True)
        self.addCleanup(worker.lock.close)
        # This isolated development fixture exercises only the publication edge.
        with c.db:
            c.db.execute("update tasks set state='ready' where id=?", (KEY,))

        def dispatch(prior=None):
            task = c.graph[KEY] | {"prior": prior, "since": time_ns()}
            token = c.claim(lane.name, task, None)
            self.assertTrue(worker.once())
            job = lane / "jobs" / token
            receipt = transport.receive(job / "receipt", worker.secret)
            self.assertIsNone(receipt["error"])
            return job, receipt

        post = host.Reservation.post
        with patch.object(host.Reservation, "post", lambda self: post(self, 110)):
            dispatch()
        c.reconcile()
        self.assertEqual(
            c.db.execute("select status,reason from attempts").fetchone()[:1],
            ("disturbed",),
        )
        job, receipt = dispatch(release)
        c.db.close()
        token = job.name
        # Each copy starts at the same issued generation, before controller readback.
        log = {}

        def sample(path, case, eligible, pairs):
            rows = commands.verify(Store(path, DEV), KEY)
            public = list(report._project(rows))
            data = reduction.reduce_attempts(public)
            observed = sum(r["eligible"] for r in data["pairs"])
            log[case] = {
                "eligible": data["coverage"]["minimal"]["eligible"],
                "pairs": observed,
                "rows": [[r["slot"], r["publication"], r["reason"]] for r in rows],
            }
            self.assertEqual(
                (log[case]["eligible"], observed), (eligible, pairs), log[case]
            )
            return data, rows

        expires = transport.receive(lane / "grant", worker.secret)["stop"]
        for case in ("missing", "late"):
            path = shutil.copytree(root, folder / case)
            reader = controller.Controller(path, True)
            saved = job / "receipt"
            stamp = saved.stat()
            if case == "missing":
                saved.rename(job / "withheld")
            else:
                os.utime(saved, ns=(stamp.st_atime_ns, expires + 1))
            try:
                with patch.object(controller, "time_ns", return_value=expires + 2):
                    reader.reconcile()
            finally:
                if case == "missing":
                    (job / "withheld").rename(saved)
                else:
                    os.utime(saved, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
                (job / "fenced").rename(path / "fence")
            reader.reconcile()
            reader.db.close()
            _, rows = sample(path, case, 0, 0)
            self.assertTrue(
                all(r["audit"] and r["status"] == "complete" for r in rows[-4:])
            )

        # A failed policy cannot authorize a third block. Its valid siblings remain.
        path = shutil.copytree(root, folder / "intrinsic")
        copy = shutil.copytree(job, folder / "policy_failure")
        failed = Store(copy, DEV)
        prefix = f"attempts/{KEY}/1"

        def rewrite(key, value):
            (failed.base / key).rename(copy / (Path(key).name + ".original"))
            failed.put(key, value)

        end = failed.get(prefix + "/end")
        outer = failed.get(prefix + "/3/receipt")
        self.assertTrue(failed.get(prefix + "/3/ticket")["slot"].endswith("/B"))
        outer["failure"] = "RuntimeError"
        rewrite(prefix + "/3/receipt", outer)
        end["receipts"][2] = digest(outer)
        end["intrinsic"] = True
        rewrite(prefix + "/end", end)
        from aai.recovery import acceptance

        result = receipt | {"closure": acceptance.closure(failed, KEY, 1)}
        reader = controller.Controller(path, True)
        transport.send(copy / "receipt", worker.secret, result)
        with patch.object(
            transport, "secure", side_effect=lambda p, base: copy if p == job else p
        ):
            reader.reconcile()
        reader.db.close()
        sample(path, "intrinsic", 3, 2)

        c = controller.Controller(root, True)

        class LostCommit(BaseException):
            pass

        with (
            patch.object(c, "finish", side_effect=LostCommit),
            patch.object(controller, "time_ns", return_value=expires + 2),
            self.assertRaises(LostCommit),
        ):
            c.reconcile()
        pending = c.db.execute(
            "select * from attempts where token=?", (token,)
        ).fetchone()
        self.assertEqual(pending["status"], "publishing")
        c.db.close()
        sample(root, "before_commit", 0, 0)
        c = controller.Controller(root, True)
        c.reconcile()
        c.publish(pending, job)
        self.assertEqual(
            c.db.execute("select count(*) from recovery_publications").fetchone()[0], 2
        )
        data, rows = sample(root, "lost_notice_restart_duplicate", 4, 3)
        self.assertEqual(
            [r["publication"] for r in rows], 4 * ["disturbed"] + 4 * ["accepted"]
        )
        self.assertEqual(data["coverage"]["minimal"]["disturbed_attempts"], 4)
        self.assertGreater(rows[-2]["checkpoint"]["retained"], 0)
        c.db.close()

        path = shutil.copytree(root, folder / "superseded")
        reader = controller.Controller(path, True)
        with reader.db:
            reader.db.execute(
                "update tasks set generation=generation+1 where id=?", (KEY,)
            )
        reader.db.close()
        sample(path, "superseded", 0, 0)
        path = shutil.copytree(root, folder / "interrupted")
        broken = Store(path, DEV)
        for key in (
            "end",
            "1/receipt",
            "2/receipt",
            "2/audit",
            "2/audit.groups",
            "3/receipt",
            "3/audit",
            "3/answers",
            "3/answers.groups",
        ):
            leaf = broken.base / prefix / key
            leaf.rename(leaf.with_name("lost-" + leaf.name))
        commands.reconcile(broken, KEY)
        incomplete, rows = sample(path, "interrupted", 0, 0)
        a, b, d, _ = rows[-4:]
        self.assertTrue(a["served"] == a["verified"] == a["offered"] > 0 and a["audit"])
        self.assertTrue(
            b["served"] == b["offered"] > 0
            and b["audit_attempted"]
            and b["verified"] is None
        )
        self.assertIsNone(d["served"])
        self.assertEqual(incomplete["coverage"]["audit"]["eligible"], 0)
        log["interrupted"]["progress"] = incomplete["coverage"]
        if os.getenv("AAI_RECOVERY_REVIEW"):
            (folder / "record.json").write_text(json.dumps(log, indent=2))
            (folder / "generated.json").write_text(json.dumps(data))
            for name in ("F23", "F24"):
                _, fig, _ = next(figures.panels(data | {"namespace": DEV}, name))
                fig.savefig(folder / (name + ".png"), dpi=115)
