"""An isolated, generated reviewer and two successive diagnostic decisions."""

import json
import os
import resource
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns

from .. import admission
from ..design import require
from ..evidence import read
from ..journal import Journal, atomic, encode, private_dir
from ..lineage import digest
from . import budget, capsule, review, storage
from .agent import Agent
from .controller import Controller
from .rehearsal import rehearsal_slots

SECOND = 10**9


def _sign(directory, doc, private):
    """The ephemeral test key signs only this fixture's development statements."""
    require(doc["namespace"] == "development", "development reviewer only")
    statement = directory / (str(doc["sequence"]) + ".json")
    atomic(statement, encode(doc), new=True)
    signature = statement.with_suffix(".sig")
    subprocess.run(
        [
            "openssl",
            "pkeyutl",
            "-sign",
            "-rawin",
            "-inkey",
            private,
            "-in",
            statement,
            "-out",
            signature,
        ],
        check=True,
        timeout=10,
    )
    return review.deliver(directory.parent / "controller/fleet", statement, signature)


def _terms(row, issued, boot):
    lane, key = next(iter(row["proposed"].items()))
    end = issued + 90 * SECOND
    work = {
        "key": key,
        "work_ns": 60 * SECOND,
        "stop": issued + 60 * SECOND,
        "collection_ns": 10 * SECOND,
    }
    close = {
        "phase": "close",
        "pending": 1,
        "namespace": "development",
        "observed_ns": SECOND,
        "start_ns": issued - 2 * SECOND,
        "end_ns": issued - SECOND,
        "slower_ppm": 1200000,
    }
    return {
        "purpose": "wave",
        "approved": True,
        "units": "ns",
        "issued_ns": issued,
        "expires_ns": end,
        "reserve_ns": SECOND,
        "overheads": {"close": close},
        "storage": {
            h: {"initial": 2**24, "protected": 2**24, "limit": 2**32}
            for h in (boot, "controller")
        },
        "bounded": {"keys": [key], "stop_ns": work["stop"]},
        "wave": {lane: work},
    }


def simulate(directory):
    from .__main__ import enroll

    directory = private_dir(directory)
    require(not any(directory.iterdir()), "empty private simulation root")
    root, lane, reviewer = [directory / k for k in ("controller", "cpu", "external")]
    for p in (root, lane, reviewer):
        p.mkdir(mode=0o700)
    folder = root / "fleet"
    folder.mkdir(mode=0o700)
    Journal(root, "development", True)
    case = admission.generated("M1", "collegemsg")
    capsule.seal(root, case)
    config = rehearsal_slots([lane], digest(case.decision["runtime"]))
    s = config["slots"]["cpu"]
    stamp = time_ns()
    s["trial"].update(
        start_ns=stamp - 4 * SECOND,
        end_ns=stamp - 3 * SECOND,
        namespace="development",
        boot=s["boot"],
        combined_peak_bytes=2**30,
    )
    s["envelopes"] = {
        k: v
        | {
            "trial": digest(s["trial"]),
            **{
                h: {"retained": 2**26, "temporary": 2**25}
                for h in ("controller", "worker")
            },
        }
        for k, v in s["profiles"].items()
    }
    s["profiles"] = {}
    atomic(folder / "lanes.json", encode(config))
    start = stamp - 6 * SECOND
    clock = {"start_ns": start, "deadline_ns": start + 120 * 3600 * SECOND}
    atomic(
        folder / "development-review.json",
        encode({"namespace": "development", "clock": clock}),
    )
    enroll(root, "cpu", True)
    agent = Agent(lane, True)
    affinity = os.sched_getaffinity(0)
    steps = []

    def record(label):
        state = c.cut()
        steps.append(
            {
                "event": label,
                "at": time_ns(),
                "cut": digest(state),
                "done": len(state["done"]),
                "active": len(state["running"]),
                "storage": storage.inventory({"controller": root, "worker": lane}),
            }
        )

    try:
        with TemporaryDirectory(dir=reviewer) as tmp:
            private = Path(tmp) / "ephemeral"
            subprocess.run(
                ["openssl", "genpkey", "-algorithm", "ED25519", "-out", private],
                check=True,
                timeout=10,
            )
            subprocess.run(
                [
                    "openssl",
                    "pkey",
                    "-in",
                    private,
                    "-pubout",
                    "-out",
                    folder / "reviewer.pem",
                ],
                check=True,
                timeout=10,
            )
            c = Controller(root, True, create=True)
            record("start")
            first = None
            for i in range(2):
                require(not c.step(), "unexpected self-approval")
                record("waiting")
                tip = read(folder / "pending.json")
                req = read(folder / "requests" / (tip["request"] + ".json"))
                require(
                    tip["sequence"] == i + 1 and not req["cut"]["running"],
                    "coalescing failed",
                )
                if i == 0:
                    first = tip
                    # Simulate the missing pointer after the durable request commit.
                    (folder / "pending.json").unlink()
                    c.db.close()
                    c = Controller(root, True)
                    require(
                        not c.step() and read(folder / "pending.json") == tip,
                        "restart pointer",
                    )
                else:
                    # An earlier signed answer remains present. Only its request can use it.
                    require(first != tip and not c.step(), "reused response")
                    c.db.close()
                    c = Controller(root, True)
                terms = _terms(req, time_ns(), s["boot"])
                doc = review.prepare(req, terms)
                pin = _sign(reviewer, doc, private)
                if i == 0:
                    try:
                        budget.verify(root, doc["scope"], pin, time_ns(), live=True)
                    except ValueError as exc:
                        require("namespace" in str(exc), "wrong reason")
                        record("production reader rejected test authority")
                    else:
                        raise AssertionError("development authority leak")
                require(len(c.step()) == 1, "signed response was not issued")
                record("issued")
                require(agent.once(), "development execution")
                c.reconcile()
                record("accepted")
                require(len(c.cut()["done"]) == i + 1, "missing output")
            require(
                c.db.execute("select count(*) from approvals").fetchone()[0] == 2,
                "lost decision history",
            )
            result = {
                "timeline": steps,
                "events": [
                    [r["event"], json.loads(r["detail"])]
                    for r in c.db.execute("select * from events")
                ],
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "generated": True,
                "production_fit": None,
            }
            c.db.close()
            atomic(directory / "timeline.json", encode(result), new=True)
            return result
    finally:
        os.sched_setaffinity(0, affinity)
        agent.lock.close()
