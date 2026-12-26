"""Disposable, small generated integration. No production root or credentials."""

import json
import os
import signal
import subprocess
import sys
import time
from hashlib import sha256
from pathlib import Path

from .. import admission
from ..design import require
from ..journal import atomic, encode
from ..lineage import digest
from ..recovery import commands, gates, host, inputs, report
from ..recovery.store import Store
from . import budget, capsule, graph, material, transport
from .controller import Controller, control, status


def rehearsal_slots(paths, runtime, stratum=None, release=None):
    cpus = sorted(os.sched_getaffinity(0))
    tasks = graph.compile_plan(True)
    sizes = {"memory": 2**31, "scratch": 2**30, "bandwidth": 2**26}
    trial = {k: 2 * v for k, v in sizes.items()}
    member = next(iter(tasks.values()))["member"]
    slots = {}
    for i, path in enumerate(paths):
        slots[path.name] = dict(
            root=str(path),
            runtime=runtime,
            members={member: runtime},
            releases={member: release},
            stratum=stratum if i == 0 else None,
            cpu=cpus[i],
            core=i,
            threads=1,
            provider="development",
            protected=True,
            paid=False,
            boot=host._boot(),
            role="cpu",
            lease_ns=120 * 10**9,
            until_ns=time.time_ns() + 600 * 10**9,
            profiles={t["profile"]: sizes for t in tasks.values()},
            trial=dict(**trial, limits=trial, width=2),
            **sizes,
        )
    return {"code": budget.code(), "namespace": "development", "slots": slots}


def tiny_import(folder):
    raw = b"generated, completed, immutable"
    pin = sha256(raw).hexdigest()
    source = folder / "fixture"
    path = source / pin[:2] / pin
    row = {"key": pin, "bytes": len(raw)}
    atomic(path, b"x" * len(raw))

    def get():
        return material.recover(source, folder / "cache", row, lambda: None)

    try:
        get()
    except ValueError as exc:
        require("authentication" in str(exc), "unexpected failure")
    else:
        raise AssertionError("corrupt source")
    atomic(path, raw)
    require((get(), get()) == (len(raw), 0), "duplicate retrieval")
    return len(raw)


def rehearse(folder):
    from .__main__ import enroll

    require(not any(folder.iterdir()), "empty private development directory")
    root = folder / "controller"
    lanes = [folder / "first", folder / "second"]
    for directory in (root, *lanes):
        directory.mkdir(mode=0o700)
    demo = tiny_import(folder)
    store = Store(root, "development", create=True)
    case = admission.generated("M1", "collegemsg")
    capsule.seal(root, case)
    runtime = digest(case.decision["runtime"])
    configs = root / "fleet/lanes.json"
    initial = rehearsal_slots(lanes, runtime)
    atomic(configs, encode(initial))
    for lane in lanes:
        enroll(root, lane.name, True)
    c = Controller(root, True, create=True)
    procs = []

    def launch(lane):
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "aai.fleet",
                "worker",
                "--private",
                str(lane),
                "--development",
            ],
            start_new_session=True,
            stdout=subprocess.DEVNULL,
        )
        procs.append(proc)

    def wait(fn):
        until = time.monotonic() + 180
        while not fn():
            require(
                time.monotonic() < until
                and not any(p.poll() not in (0, None) for p in procs),
                "worker exit or timeout",
            )
            time.sleep(0.1)

    def accepted():
        result = status(root)
        require(not result["withheld"], str(result["withheld"]))
        return result["tasks"].get("accepted", 0)

    try:
        for lane in lanes:
            launch(lane)
        wait(lambda: all(c.present(p.name, time.time_ns()) for p in lanes))
        # Expire the original claim before sending it. The independent
        # control is dispatched through the ordinary scheduler in the same cut.
        dispatch = c.dispatch
        lost = []

        def intercept(g):
            if lost:
                dispatch(g)
                return
            lost.append(g)
            with c.db:
                c.db.execute(
                    "update attempts set status='issued',expires=? where token=?",
                    (time.time_ns(), g["token"]),
                )

        c.dispatch = intercept
        require(len(c.schedule()) == 2, "two parallel grants")
        c.dispatch = dispatch
        c.reconcile()
        require(status(root)["attempts"].get("expired") == 1, "expiry fence")
        c.schedule()
        g = lost[0]
        old = Path(c.slots[g["lane"]]["root"]) / "jobs" / g["token"]
        transport.send(
            old / "receipt",
            c.link(g["lane"]),
            {
                "token": g["token"],
                "generation": g["generation"],
                "grant": digest(g),
                "at": time.time_ns(),
            },
        )

        # Drop the acknowledgment after controller-side publication and
        # validation, before committing the final database transition.
        class LostAcknowledgment(BaseException):
            pass

        def disconnect(row, state, **kwargs):
            require(state == "accepted" and kwargs["output"], "no durable result")
            with c.db:
                c.log(
                    "lost acknowledgment", token=row["token"], output=kwargs["output"]
                )
            raise LostAcknowledgment

        c.finish = disconnect
        try:
            wait(lambda: c.reconcile())
        except LostAcknowledgment:
            pass
        require(
            c.db.execute(
                "select count(*) from attempts where status='publishing'"
            ).fetchone()[0]
            == 1,
            "missing publication marker",
        )
        c.db.close()
        c = Controller(root, True)

        c.reconcile()
        require(accepted() >= 1, "publication was not reconciled")
        require(
            c.db.execute(
                "select status,output from attempts where token=?", (g["token"],)
            ).fetchone()[:]
            == ("expired", encode(None)),
            "late generation superseded its fence",
        )
        with c.db:
            c.log("late receipt ignored", token=g["token"])

        def advance():
            c.step()
            return accepted() == 4

        wait(advance)
        control(root, "pause")
        c.step()
        require(status(root)["mode"] == "paused", "did not drain")
        c.assess()
        atomic(lanes[1] / "stop", b"")
        procs[1].wait(timeout=10)
        inputs.prepare(store, "M1")
        q = gates.qualify(
            Store(lanes[0], "development"), (initial["slots"]["first"]["cpu"],), "M1"
        )
        transport.qualification(root, lanes[0], "development", q)
        seal = gates.release(store, "M1", stratum=q)
        atomic(configs, encode(rehearsal_slots(lanes, runtime, q, seal)))
        control(root, "resume")
        require(len(c.step()) == 1, "missing matched block")
        control(root, "pause")
        drained = status(root)
        require(
            drained["mode"] == "drain" and len(drained["live"]) == 1,
            "owner lost during pause",
        )

        def complete():
            c.reconcile()
            return accepted() == 5

        wait(complete)
        rows = commands.verify(store, "R02/2")
        require(
            len(rows) == 4 and all(r["eligible"] and r["audit"] for r in rows),
            "private audits",
        )
        require(status(root)["mode"] == "paused", "active block did not drain")
        report.issue(store, root / "tables/n04")
        attempts = [
            dict(r)
            for r in c.db.execute(
                "select id,generation,lane,status,started,ended,receipt from attempts"
            )
        ]
        for r in attempts:
            if r["receipt"]:
                r["receipt"] = json.loads(r["receipt"])
        require(
            len(attempts) == 6
            and sum(r["status"] == "accepted" for r in attempts) == 5
            and any((r["receipt"] or {}).get("reused") for r in attempts),
            "generation or residency",
        )
        result = {
            "development": True,
            "import_bytes": demo,
            "status": status(root),
            "attempts": attempts,
            "audits": len(rows),
            "verified": sum(r["verified"] for r in rows),
            "events": [list(r) for r in c.db.execute("select * from events")],
        }
        atomic(folder / "observations.json", encode(result))
        return result["status"]
    finally:
        for lane in lanes:
            atomic(lane / "stop", b"")
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
