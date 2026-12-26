"""One private block for crash consistency, fencing and receipt recovery."""

import errno
import json
import os
import shutil
import subprocess
import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
from unittest.mock import patch

from aai.fleet import controller, transport
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.rehearsal import rehearsal_slots
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery import commands, gates, host, inputs, reduction, report
from aai.recovery.store import Store

DEV = "development"
KEY = "R02/2"


def cut_install(store, key, item, linked):
    """Stop a disposable writer on the actual post-fsync or post-link boundary."""
    code = """
import json, os, sys
from pathlib import Path
from aai.recovery.store import Store
root, key, item, linked = json.load(sys.stdin)
original = os.link
def stop(source, dest):
    if linked:
        original(source, dest)
    os._exit(79)
os.link = stop
Store(Path(root),"development").put(key,item)
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        input=encode([str(store.root), key, item, linked]),
        check=False,
        timeout=10,
    )
    if result.returncode != 79:
        raise AssertionError("unexpected exit during installation")


def io_loss():
    return OSError(errno.EIO, "interrupted mount")


def summary(store):
    rows = commands.verify(store, KEY)
    stats = reduction.reduce_attempts(list(report._project(rows)))
    return {
        "eligible": [r["slot"].split("/")[-1] for r in rows if r["eligible"]],
        "pairs": sum(r["eligible"] for r in stats["pairs"]),
        "status": [r["reason"] for r in rows],
        "served": sum(r["served"] or 0 for r in rows),
    }


class Handoff(unittest.TestCase):
    def test_receipt_recovery(self):
        target = os.getenv("AAI_HANDOFF_REVIEW")
        affinity = os.sched_getaffinity(0)
        try:
            with nullcontext(target) if target else TemporaryDirectory() as path:
                folder = Path(path).resolve()
                self.assertFalse(any(folder.iterdir()))
                self.exercise(folder)
        finally:
            os.sched_setaffinity(0, affinity)

    def exercise(self, folder):
        root, lane = folder / "controller", folder / "lane"
        root.mkdir(mode=0o700)
        lane.mkdir(mode=0o700)
        (lane / "notice").mkdir(mode=0o700)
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
        with c.db:
            # Exercise only the developmental handoff, outside any assessment.
            c.db.execute("update tasks set state='ready' where id=?", (KEY,))
        original = host.Reservation.launch

        def crash(reservation, request):
            if not request["slot"].endswith("/B"):
                return original(reservation, request)
            source = Store(Path(request["root"]), DEV)
            key = request["path"]
            ticket = source.get(key + "/ticket")
            item = {"ticket": digest(ticket), "at": time_ns()}
            cut_install(source, key + "/started", item, True)
            cut_install(source, key + "/answers", item, False)
            raise host.LaunchError(
                "interrupted worker",
                {
                    "reservation": reservation.token,
                    "served": 0,
                    "sync_failure": False,
                    "timeout": False,
                    "cutoff_ns": host.cutoff(request),
                },
            )

        w = Agent(lane, True)
        t = c.graph[KEY] | {"prior": None, "since": time_ns()}
        token = c.claim(lane.name, t, None)
        job = lane / "jobs" / token
        with (
            patch.object(host.Reservation, "launch", crash),
            patch.object(w, "_notify", side_effect=InterruptedError),
            self.assertRaises(InterruptedError),
        ):
            w.once()
        w.lock.close()
        grant = transport.receive(lane / "grant", w.secret)
        self.assertFalse((lane / "notice" / token).exists())
        src = Store(job, DEV)
        prefix = f"attempts/{KEY}/0"
        self.assertTrue(src.has(prefix + "/end"))
        self.assertTrue(src.get(prefix + "/end")["intrinsic"])
        self.assertEqual((src.base / prefix / "3/started").stat().st_nlink, 2)
        self.assertFalse(src.has(prefix + "/3/answers"))
        before = (job / "receipt").stat()
        w = Agent(lane, True)
        with patch.object(w, "run", side_effect=AssertionError("duplicate execution")):
            self.assertFalse(w.once())
            w._notify(grant, job)
        w.lock.close()
        after = (job / "receipt").stat()
        self.assertEqual(
            (before.st_ino, before.st_ctime_ns, before.st_mtime_ns),
            (after.st_ino, after.st_ctime_ns, after.st_mtime_ns),
        )
        self.assertEqual(
            transport.receive(lane / "notice" / token, w.secret),
            transport.receive(job / "receipt", w.secret),
        )

        # Withhold the closure for interruption accounting in a separate reader.
        c.db.close()
        broken = shutil.copytree(root, folder / "unclosed")
        end = src.base / prefix / "end"
        end.rename(folder / "held")
        try:
            transport.retain_interruption(broken, job, grant, DEV)
        finally:
            (folder / "held").rename(end)
        data = {"broken": summary(Store(broken, DEV))}
        self.assertFalse(data["broken"]["eligible"])
        self.assertEqual((data["broken"]["pairs"], data["broken"]["served"]), (0, 30))
        c = controller.Controller(root, True)
        self.recover(c, job, grant, folder, data)

    def recover(self, c, job, grant, folder, data):
        old = c.db.execute("select * from attempts").fetchone()
        put = transport.put

        def cut(path, payload, **opts):
            put(path, payload, **opts)
            raise io_loss()

        with (
            patch.object(controller, "time_ns", return_value=grant["stop"] + 1),
            patch.object(transport, "put", cut),
        ):
            c.reconcile()
        pending = c.db.execute("select * from attempts").fetchone()
        self.assertEqual(pending["status"], "publishing")
        self.assertIsNone(pending["ended"])
        self.assertEqual(
            c.db.execute("select count(*) from recovery_publications").fetchone()[0], 0
        )
        data["first_collection"] = pending["status"]
        c.db.close()
        c = controller.Controller(c.root, True)
        with patch.object(controller, "time_ns", return_value=grant["stop"] + 2):
            c.reconcile()
        c.publish(pending, job)
        c._unavailable(old, io_loss())
        self.assertFalse(c.finish(old, "failed", detail="stale row"))
        final = c.db.execute("select * from attempts").fetchone()
        data["final"] = final["status"]
        self.assertEqual(final["status"], "accepted", final["reason"])
        self.assertEqual(
            c.db.execute("select count(*) from recovery_publications").fetchone()[0], 1
        )
        self.assertEqual(c.db.execute("select failures from handoff").fetchone()[0], 1)
        data["closed"] = summary(Store(c.root, DEV))
        self.assertEqual(set(data["closed"]["eligible"]), {"A", "C", "D"})
        self.assertEqual(data["closed"]["pairs"], 2)
        data["events"] = [
            dict(r) for r in c.db.execute("select event,detail from events")
        ]
        (folder / "outcome.json").write_text(json.dumps(data, indent=2))
        c.db.close()

    def test_partial_diagnostic_copies(self):
        from aai import admission
        from aai.design import read_design
        from aai.fleet import capsule
        from aai.journal import Journal
        from aai.worker import Worker

        member = "collegemsg/M1/27611"
        parent = member + ":controls:tie_only:7611:-"
        child = member + ":isolated:tie_only:7611:-"
        groups = [13, 14, 15]
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            root, lane, generated = [
                directory / n for n in ("root", "lane", "generated")
            ]
            for p in (root, lane, generated):
                p.mkdir(mode=0o700)
            target = Journal(root, DEV, True)
            fixture = os.getenv("AAI_GENERATED_INPUT")
            if fixture:
                speed = Path(fixture).resolve()
                metadata = json.loads((speed / "inputs.json").read_text())
                source = Journal(speed / "shared", DEV)
                case = capsule.install(source, metadata["case"], member)
            else:
                source = Journal(generated, DEV, True)
                case = admission.generated("M1", "collegemsg")
                producer = Worker(read_design(), case, source)
                producer.execute(producer.units[parent])
                producer.execute(producer.units[child], groups)
            capsule.seal(root, case)
            config = root / "fleet/lanes.json"
            atomic(
                config,
                encode(rehearsal_slots([lane], digest(case.decision["runtime"]))),
            )
            enroll(root, lane.name, True)
            c = controller.Controller(root, True, create=True)
            self.addCleanup(c.db.close)
            reader = Worker(read_design(), case, target)
            if fixture:
                self.assertEqual(reader.version, metadata["version"])
            c.reader = member, reader
            example = next(t for t in c.graph.values() if t["family"] == "isolated")
            c.graph = c.graph | {
                child: example
                | {"key": child, "unit": child, "groups": groups, "parents": [parent]}
            }
            with c.db:
                c.db.execute(
                    "insert into tasks values(?,?,?,?,?,null)",
                    (child, "waiting", 0, time_ns(), encode(groups)),
                )
            secret = c.link(lane.name)
            put = transport.put

            def unavailable(path, data, **kw):
                installed = put(path, data, **kw)
                if installed and path.suffix == ".group":
                    raise io_loss()
                return installed

            def before_issue(path, data, **kw):
                installed = put(path, data, **kw)
                if path.name == "state":
                    raise io_loss()
                return installed

            for key in (parent, child):
                t = c.graph[key] | {"prior": None, "since": time_ns()}
                if key == parent:
                    with (
                        patch.object(transport, "put", before_issue),
                        self.assertRaises(OSError),
                    ):
                        c.claim(lane.name, t, None)
                    c.reconcile()
                else:
                    c.advance()
                    c.claim(lane.name, t, None)
                g = transport.receive(lane / "grant", secret)
                token = g["token"]
                job = lane / "jobs" / token
                outgoing = Journal(job, DEV)
                unit = reader.units[key]
                ids = t["groups"]
                transport.relay(source, outgoing, "immutable/" + case.key)
                transport.ledger(
                    source, outgoing, unit, ids if key == child else [None]
                )
                for i in ids:
                    transport.relay(
                        source, outgoing, source.path(unit, i).relative_to(source.base)
                    )
                transport.send(
                    job / "receipt",
                    secret,
                    {
                        "grant": digest(g),
                        "token": token,
                        "generation": g["generation"],
                        "at": time_ns(),
                        "error": None,
                        "interruption": False,
                    },
                    new=True,
                )

                def current(tok=token):
                    return c.db.execute(
                        "select * from attempts where token=?", (tok,)
                    ).fetchone()

                with patch.object(transport, "put", unavailable):
                    c.reconcile()
                pending = current()
                self.assertEqual(pending["status"], "publishing", pending["reason"])
                path = target.path(unit, ids[0])
                first = path.stat().st_ino
                self.assertFalse(target.path(unit, ids[1]).exists())
                c.reconcile()
                c.publish(pending, job)
                final = current()
                self.assertEqual(final["status"], "accepted", final["reason"])
                self.assertEqual(final["generation"], 1)
                self.assertEqual(path.stat().st_ino, first)
                self.assertEqual(set(map(int, json.loads(final["output"]))), set(ids))
                rows = target.attempts(unit)
                self.assertEqual(
                    len(rows), len({(r["attempt"], r["stage"]) for r in rows})
                )
                print(
                    t["family"],
                    "first durable object preserved, accepted",
                    ids,
                    "generation",
                    final["generation"],
                    "attempt lines",
                    len(rows),
                )
            for row in c.db.execute(
                "select event,detail from events where event in ('readback','transfer_interrupted','incomplete_io')"
            ):
                print(row["event"], row["detail"])

    def test_alias_and_mount(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            src, dst = directory / "initial", directory / "target"
            src.mkdir(mode=0o700)
            dst.mkdir(mode=0o700)
            with self.assertRaises(OSError), transport.mounted(src, "production"):
                self.fail("unmounted fallback")
            # Exercise Linux descriptor pinning without mounting a filesystem.
            with (
                patch.object(transport, "_mount_id", side_effect=[2, 1]),
                transport.mounted(src, "production") as base,
            ):
                pinned = Store(base, DEV, create=True)
                pinned.put("attempts/key/original", {"committed": True})
                src.rename(directory / "detached")
                src.mkdir(mode=0o700)
                atomic(base / "after", b"pin")
            self.assertFalse(any(src.iterdir()))
            self.assertEqual((directory / "detached/after").read_bytes(), b"pin")
            source = Store(directory / "detached", DEV)
            target = Store(dst, DEV, create=True)
            key = "attempts/key/install"
            cut_install(source, key, {"committed": False}, False)
            self.assertFalse(source.has(key))
            cut_install(source, key, {"committed": True}, True)
            path = source.base / key
            self.assertEqual(path.stat().st_nlink, 2)
            transport.tree(source, target, "attempts/key")
            self.assertEqual(target.get(key), {"committed": True})
            aliases = list(source.staging(key).parent.iterdir())
            alias = next(p for p in aliases if p.samefile(path))
            alias.rename(alias.with_name(alias.name + "a"))
            with self.assertRaisesRegex(ValueError, "alias"):
                transport.tree(source, target, key)
            atomic(source.base / "attempts/key/unknown", b"bad")
            with self.assertRaisesRegex(ValueError, "authentication"):
                transport.tree(source, target, "attempts/key/unknown")
            with self.assertRaisesRegex(ValueError, "conflicting durable"):
                transport.put(target.base / key, b"wrong")

    def test_renewal_cut_and_fence(self):
        import sqlite3

        from aai.journal import Journal

        with TemporaryDirectory() as tmp:
            root, lane = (Path(tmp) / p for p in ("root", "lane"))
            for d in (root, lane):
                d.mkdir(mode=0o700)
            Journal(root, DEV, True)
            atomic(root / "fleet/lanes.json", encode(rehearsal_slots([lane], "0" * 64)))
            enroll(root, lane.name, True)
            c = controller.Controller(root, True, create=True)
            self.addCleanup(c.db.close)
            t = next(t for t in c.graph.values() if t["family"] == "controls")
            lease = 1_000_000_000
            start = time_ns()
            grant = {
                "namespace": DEV,
                "task": t,
                "lease_ns": lease,
                "stop": start + 10 * lease,
                "generation": 1,
                "token": "one",
                "collect_until": start + 12 * lease,
            }

            def issue(g):
                with c.db:
                    c.db.execute(
                        "update tasks set state='active',generation=? where id=?",
                        (g["generation"], t["key"]),
                    )
                    c.db.execute(
                        "insert into attempts(token,id,generation,lane,grant,started,expires,status) values(?,?,?,?,?,?,?,?)",
                        (
                            g["token"],
                            t["key"],
                            g["generation"],
                            lane.name,
                            encode(g),
                            start,
                            start + lease,
                            "issued",
                        ),
                    )

            def active():
                return c.db.execute(
                    "select * from attempts where ended is null"
                ).fetchone()

            issue(grant)
            old = active()
            job = lane / "jobs" / grant["token"]
            secret = c.link(lane.name)
            checkpoint = None
            for i in range(5):
                checkpoint = transport.pulse(
                    job, secret, grant, start + i * 300_000_000, checkpoint
                )

            def interrupted(*args, update=c._change, **kw):
                update(*args, **kw)
                raise io_loss()

            with (
                patch.object(controller, "time_ns", return_value=start + 1_400_000_000),
                patch.object(c, "_change", interrupted),
            ):
                c.reconcile()
            current = active()
            self.assertEqual(current["expires"], start + 2_200_000_000)
            self.assertEqual(json.loads(current["beat"])["index"], 4)
            self.assertFalse(c.finish(old, "expired"))
            self.assertEqual(active()["token"], "one")
            # A late pulse with the correct predecessor cannot erase a gap.
            transport.pulse(job, secret, grant, start + 2_300_000_000, checkpoint)
            with patch.object(
                controller, "time_ns", return_value=start + 2_500_000_000
            ):
                c.reconcile()
            self.assertTrue((job / "fenced").exists())
            self.assertIsNone(active())
            issue(grant | {"generation": 2, "token": "two"})
            self.assertIsNone(c._change(old, status="publishing"))
            with self.assertRaises(sqlite3.IntegrityError):
                issue(grant | {"generation": 3, "token": "three"})
            self.assertEqual(active()["generation"], 2)
            with (
                patch.object(transport, "mounted", side_effect=io_loss()),
                patch.object(controller, "time_ns", return_value=start + 11 * lease),
            ):
                c.reconcile()
                self.assertEqual(active()["status"], "issued")
            with patch.object(
                controller, "time_ns", return_value=grant["collect_until"]
            ):
                c.reconcile()
            self.assertIsNone(active())
            verdict = [
                tuple(r)
                for r in c.db.execute(
                    "select generation,status from attempts order by generation"
                )
            ]
            self.assertEqual(verdict, [(1, "expired"), (2, "unresolved")])
            print(
                "five linked renewals, 1.0 -> 2.2 s verified expiry, 2.3 s beat rejected;",
                verdict,
            )

    def test_return_timeout_and_cache_identity(self):
        import signal

        with TemporaryDirectory() as tmp:
            src = Path(tmp) / "original"
            link = Path(tmp) / "link"
            src.write_bytes(b"first")
            transport._link(src, link)
            transport._link(src, link)
            conflict = Path(tmp) / "other"
            conflict.write_bytes(b"first")
            with self.assertRaisesRegex(ValueError, "conflicting cached object"):
                transport._link(conflict, link)
            cmd = """
from time import time_ns, sleep
from aai.fleet.agent import Agent
instance=Agent.__new__(Agent)
instance._notify=lambda *args: sleep(10)
instance._deliver({"namespace":"development","stop":time_ns(),"collect_until":time_ns()+100_000_000},None)
"""
            result = subprocess.run([sys.executable, "-c", cmd], timeout=3, check=False)
            self.assertEqual(result.returncode, -signal.SIGALRM)
