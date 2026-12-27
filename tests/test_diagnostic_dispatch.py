"""Small counterexamples for standing dispatch, capacity refresh, and physical roles."""

import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from test_successor import BOOTS, END, FIRST, PREP, WORKER, N, T, machines

from aai.fleet import controller, graph, policy, standing, storage
from aai.journal import encode
from aai.lineage import digest


class DiagnosticDispatch(unittest.TestCase):
    def setUp(self):
        self.permit, self.proof, self.cap, self.resources = machines(
            digest("runtime"), digest("member"), {}
        )

    def test_equal_service_concurrent_returns_and_local_failure(self):
        at = T + 30 * N
        jobs = {k: FIRST | {"key": k} for k in ("scarce", "other", "blocked")}
        jobs["blocked"]["parents"] = ["failed"]
        jobs["child"] = FIRST | {"key": "child", "parents": ["scarce", "other"]}
        base = self.cap["slots"]["legacy"]
        slots = {
            "z": base | {"allowed": list(jobs)},
            "a": base | {"allowed": ["other"]},
        }
        cap = self.cap
        cap.update(
            windows=self.resources["windows"],
            slots=slots,
            pricing="diagnosis",
            standing={"capture": {"depth": 2, "memory": 8192, "bytes": 8192}},
        )
        with (
            TemporaryDirectory() as tmp,
            patch.object(standing, "time_ns", return_value=at),
            patch.object(controller, "time_ns", return_value=at),
        ):
            root = Path(tmp)
            admission = standing.member_path(root, FIRST["member"])
            admission.parent.mkdir(parents=True)
            admission.touch()
            db = sqlite3.connect(":memory:")
            db.row_factory = sqlite3.Row
            self.addCleanup(db.close)
            db.executescript(controller.SCHEMA)
            db.execute("create table captures(token primary key,size)")
            db.executemany(
                "insert into tasks values(?,?,0,?,'[]',null)",
                [(k, "waiting" if k == "child" else "ready", T) for k in jobs]
                + [("failed", "failed", T)],
            )
            previous = {
                "stop": at + 10 * N,
                "collect_until": at + 13 * N,
                "boot": "prior",
                "task": FIRST,
            }
            db.execute(
                """insert into attempts(token,id,generation,lane,grant,status)
                   values ('prior','prior',1,'x',?,'issued')""",
                (encode(previous),),
            )
            c = SimpleNamespace(
                folder=root,
                root=root,
                db=db,
                graph=jobs,
                slots=slots,
                reviewed=True,
                present=lambda *_: True,
                row=lambda: {"mode": "running", "assessment": None},
                supervise_until=END,
                log=lambda *args, **kwargs: None,
                standing=cap["standing"]
                | {
                    "renewed_until": END,
                    "permit": self.permit,
                    "capacity": cap,
                    "identity": digest(cap),
                },
            )
            c.advance = lambda: controller.Controller.advance(c)
            grants, doc = controller.Controller._proposal(c)
            self.assertEqual(grants, {"z": "scarce", "a": "other"})
            self.assertEqual(set(c.ready), {"scarce", "other"})
            self.assertEqual(standing.cut(c)["failed"], ["failed"])
            self.assertEqual(
                {v["stop"] for v in doc["wave"].values()}, {previous["stop"]}
            )
            with self.assertRaises(ValueError):
                standing.dependencies(c, jobs["blocked"])
            with self.assertRaises(ValueError):
                policy.choose(
                    grants, slots, standing.cut(c), cap, self.permit, jobs, at, END
                )
            with self.assertRaises(policy.Replan):
                policy.transfer_cutoff(
                    doc,
                    "a",
                    {
                        "reservations": {
                            "soon": {"stop": at + 1, "collect_until": at + 2 * N}
                        }
                    },
                    at,
                )
            self.assertEqual(
                policy.transfer_cutoff(doc, "a", standing.cut(c), at), at + N
            )
            db.execute("update attempts set status='captured'")
            db.execute("insert into captures values('prior',8192)")
            self.assertEqual(standing.plan(c, at, slots), [])
            db.execute("update attempts set ended=?,status='accepted'", (at,))
            self.assertEqual(standing.plan(c, at, slots)[0], grants)
            for parent, expected in (("other", "waiting"), ("scarce", "ready")):
                c.to_advance.add(parent)
                db.execute("update tasks set state='accepted' where id=?", (parent,))
                standing.advance(c)
                self.assertEqual(
                    db.execute("select state from tasks where id='child'").fetchone()[
                        0
                    ],
                    expected,
                )
            admission.unlink()
            self.assertEqual(standing.plan(c, at, slots), [])
            (root / "revoked").touch()
            with self.assertRaises(ValueError):
                standing.plan(c, at, slots)

    def test_parent_priority_and_age(self):
        jobs = {k: FIRST | {"key": k} for k in ("p", "later", "earlier", "child")}
        jobs["child"]["parents"] = ["p"]
        slot = {"allowed": list(jobs)}
        cap = {"slots": {"one": slot}, "windows": self.resources["windows"]}
        index = graph.DiagnosticIndex(jobs, cap)
        ready = {"p": T + 10 * N, "later": T + 1, "earlier": T}

        def choose():
            return index.match(jobs, ready, cap["slots"], lambda *_: None)

        self.assertEqual(choose(), {"one": "p"})
        del ready["p"]
        self.assertEqual(choose(), {"one": "earlier"})

    def test_preserve_original_grant_across_placement_change(self):
        lane = self.cap["slots"]["legacy"]
        lane["allowed"] = [FIRST["key"]]
        pin = digest("prior")
        grant = {
            "task": FIRST,
            "standing": pin,
            "lane": "legacy",
            "placement": controller._placement(lane),
            "admission": self.cap["admissions"][FIRST["member"]],
            "charge": storage.charge(lane, FIRST),
            "issued_ns": T + 3 * N,
            "collect_until": T + 20 * N,
        }
        config = {"slots": self.cap["slots"]}
        original = {"slots": self.cap["slots"]}, {"expires_ns": T + 25 * N}
        auth = {
            "capacity": self.cap,
            "identity": digest("next"),
            "archive": {pin: original},
        }
        with self.assertRaises(ValueError):
            standing.retain(None, config, auth, grant)
        auth["retain"] = [pin]
        self.assertIs(standing.retain(None, config, auth, grant)[1], original[1])
        lane["cpu"] += 1
        with self.assertRaises(ValueError):
            standing.retain(None, config, auth, grant)

    def test_scoped_physical_roles(self):
        slots = self.resources["slots"]
        h = self.permit["hosts"][PREP]
        with self.assertRaises(ValueError):
            policy.check_slots(self.permit, self.proof, slots)
        h.update(
            worker_until_ns=END,
            worker_cpus=[0],
            preparer_cpus=[2],
            sizing=False,
            cpu_cores={"0": "0/0", "2": "0/0"},
        )
        with self.assertRaises(ValueError):
            policy.check_slots(self.permit, self.proof, slots)
        h["cpu_cores"]["2"] = "0/1"
        policy.check_slots(self.permit, self.proof, slots)
        h["sizing"] = True
        with self.assertRaises(ValueError):
            policy.check_slots(self.permit, self.proof, slots)
        worker = self.permit["hosts"][WORKER]
        worker.update(reader_cpus=[1], cpu_cores={"0": "0/0", "1": "0/1"})
        reader = {
            "name": "reader",
            "command": ["/bin/reader"],
            "boot": BOOTS[WORKER],
            "host_id": WORKER,
            "cpu": 1,
            "until_ns": END,
            "profiles": [FIRST["profile"]],
            "memory": 2**29,
        }
        self.cap["standing"] = {"capture": {"readers": [reader]}}
        standing.readers(self.cap, self.permit, self.proof)
        worker["cpu_cores"]["1"] = "0/0"
        with self.assertRaises(ValueError):
            standing.readers(self.cap, self.permit, self.proof)
