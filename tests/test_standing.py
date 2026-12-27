"""Exercise prospective continuation, including a real two-key grant at the milestone."""

import json
import sqlite3
import subprocess
import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from test_successor import FIRST, N, machines

from aai import campaign
from aai.fleet import (
    agent,
    authority,
    budget,
    controller,
    deadline,
    elapsed,
    graph,
    policy,
    standing,
)
from aai.journal import Journal, encode
from aai.lineage import digest
from aai.recovery import commands


class Standing(unittest.TestCase):
    def test_expiry_restart_and_independent_completion(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            f = root / "fleet"
            f.mkdir(mode=0o700)
            public = {}
            for who in ("operator", "policy"):
                key = root / who
                subprocess.run(
                    ["openssl", "genpkey", "-algorithm", "ED25519", "-out", key],
                    check=True,
                )
                raw = subprocess.check_output(
                    ["openssl", "pkey", "-pubout", "-in", key]
                )
                (f / (who + ".pem")).write_bytes(raw)
                public[who + "_sha256"] = sha256(raw).hexdigest()

            def sign(name, doc, who="operator"):
                p = f / (name + ".json")
                p.write_bytes(encode(doc))
                p.with_suffix(".sig").write_bytes(
                    subprocess.check_output(
                        [
                            "openssl",
                            "pkeyutl",
                            "-sign",
                            "-inkey",
                            root / who,
                            "-rawin",
                            "-in",
                            p,
                        ]
                    )
                )
                return budget.approved(f, name)

            old, proof, cap, _ = machines(digest("cpu"), digest("accepted"), public)
            prior = proof["clock"]
            target = prior["deadline_ns"]
            issued = prior["hard_ns"] - 50 * N
            end = target + 300 * N
            jobs = graph.compile_plan()
            task = jobs[FIRST["key"]]
            self.assertFalse(task["parents"])
            amendment = {
                "previous_clock": prior,
                "issued_ns": issued,
                "milestone_ns": target,
                "evidence": digest("protection"),
                "funding_until_ns": end,
                "protection_until_ns": end,
                "predecessor_code": old["code"],
            }
            permit = old | {
                "namespace": "production",
                "plan": digest(jobs),
                "code": digest("next"),
                "continuation": amendment,
                "from_ns": issued,
                "until_ns": issued + N,
                "hard_ns": end,
                "prepare_until_ns": end,
            }
            permit["hosts"] = {
                h: v | {"until_ns": end} for h, v in old["hosts"].items()
            }
            permit = sign("activation", permit)
            clock = authority.amended_clock(permit)
            self.assertEqual(clock["start_ns"], prior["start_ns"])
            journal = Journal(root, "production", True)
            data = encode(clock)
            (journal.base / "clock").write_bytes(journal.sign(data) + data)
            proof = sign(
                "binding", proof | authority.binding(permit) | {"clock": clock}
            )
            slot = cap["slots"]["legacy"]
            slot.update(allowed=[task["key"]], provider="google", until_ns=end)
            slot["trial"]["namespace"] = "production"
            slot["envelopes"][task["profile"]]["trial"] = digest(slot["trial"])
            cap["overheads"]["close"]["namespace"] = "production"
            cap.update(authority.binding(permit))
            cap.update(
                clock=clock,
                binding=digest(proof),
                issued_ns=issued + N,
                expires_ns=end - N,
                pricing="diagnosis",
                windows={
                    task["profile"]: {
                        "work_ns": 10 * N,
                        "collection_ns": 5 * N,
                        "transfer_ns": 3 * N,
                    }
                },
                standing={
                    "renew_ns": 10 * N,
                    "revocation": "policy-and-local",
                    "outside": dict.fromkeys(cap["storage"], 0),
                    "capture": {
                        "bytes": 100000,
                        "memory": 100000,
                        "reserve": 5000,
                        "depth": 1,
                    },
                },
            )
            sign("capacity", cap)
            lanes = sign("lanes", policy._lanes(permit, proof, cap), "policy")
            db = sqlite3.connect(":memory:")
            self.addCleanup(db.close)
            db.row_factory = sqlite3.Row
            db.executescript(controller.SCHEMA)
            db.execute(
                "insert into tasks values(?,?,?,?,?,null)",
                (task["key"], "ready", 0, issued, encode(task["groups"])),
            )
            c = SimpleNamespace(
                config=lanes,
                folder=f,
                slots=lanes["slots"],
                db=db,
                graph=jobs,
                row=lambda: {"assessment": None, "mode": "running"},
                clock=lambda: campaign.require_clock(root),
                present=lambda *_: True,
                supervise_until=end - 2 * N,
            )
            before = target - 6 * N

            def peer(permit, frame):
                return standing.renewal(f, permit, frame, standing.time_ns())

            boot = proof["boots"][authority.role(permit, "controller")]
            with (
                patch("aai.recovery.host._boot", return_value=boot),
                patch.object(policy, "_call", peer),
                patch("time.time_ns", return_value=before) as wall,
                patch.object(standing, "time_ns", side_effect=lambda: wall()),
                patch.object(deadline, "time_ns", side_effect=lambda: wall()),
            ):
                self.assertLess(campaign.limit(prior), before)
                self.assertEqual(campaign.require_clock(root), clock)
                c.standing = standing.load(f, lanes)
                doc = standing.proposal(c, {"legacy": task["key"]}, before)
                g = {
                    "task": task,
                    "lane": "legacy",
                    "namespace": "production",
                    "code": permit["code"],
                    "cpu": slot["cpu"],
                    "boot": slot["boot"],
                    "runtime": slot["runtime"],
                    "admission": cap["admissions"][task["member"]],
                    "lease_ns": slot["lease_ns"],
                    "placement": controller._placement(slot),
                    "chunk": None,
                    "token": "token",
                    "transfer_until": before + 3 * N,
                }
                standing.bind(c, g, doc)
                db.execute(
                    "insert into tasks values('unrelated','accepted',1,?,'[]',null)",
                    (before,),
                )
                db.execute(
                    """insert into attempts(token,id,generation,lane,grant,started,expires,status,ended)
                             values('other','unrelated',1,'other','{}',?,?,'accepted',?)""",
                    (issued, before, before),
                )
                standing.check(c, g, before)
                db.execute(
                    "update tasks set state='active',generation=1 where id=?",
                    (task["key"],),
                )
                g["generation"] = 1
                from aai.fleet import physical

                c.journal = journal
                db.execute(
                    "create table allocation(id text primary key, body blob, mac blob)"
                )
                decision = {"token": g["token"], "generation": 1}
                physical._write(c, "issue/token", decision)
                g["physical"] = digest(decision)
                db.execute(
                    """insert into attempts(token,id,generation,lane,grant,started,expires,status)
                    values(?,?,1,'legacy',?,?,?,'issued')""",
                    ("token", task["key"], encode(g), before, g["stop"]),
                )
                agent._approval(root, g, clock)
                with self.assertRaises(ValueError):
                    standing.check(c, g | {"generation": 2}, before)
                with self.assertRaises(ValueError):
                    standing.check(
                        c, {k: v for k, v in g.items() if k != "generation"}, before
                    )
                wall.return_value = target + N
                c.standing = standing.load(f, lanes)
                agent._approval(root, g, c.clock())
                self.assertEqual(
                    deadline.preparation_window(clock, permit, staging=False)[1], end
                )
                w = SimpleNamespace(
                    case=SimpleNamespace(
                        namespace="production", decision={"clock": clock}
                    )
                )
                commands._check_time(w, wall())
                wall.return_value = g["stop"] + N
                standing.check(c, g, wall(), collecting=True)
                with self.assertRaises(ValueError):
                    agent._approval(root, g, clock)
                elapsed.observe(db, clock, wall())
                elapsed.observe(db, clock, wall() + N)
                self.assertEqual(
                    db.execute("select count(*) from events").fetchone()[0], 1
                )
                self.assertEqual(
                    json.loads(db.execute("select detail from events").fetchone()[0])[
                        "unfinished"
                    ],
                    [task["key"]],
                )
                with self.assertRaises(ValueError):
                    standing.check(c, g, g["collect_until"], collecting=True)
                (f / "revoked").touch()
                with self.assertRaises(ValueError):
                    standing.check(c, g, wall(), collecting=True)
                wall.return_value = end
                with self.assertRaises(ValueError):
                    c.clock()
                with self.assertRaises(ValueError):
                    commands._check_time(w, end)
            with self.assertRaises(ValueError):
                authority.check_clock(clock | {"start_ns": issued}, permit)
            with self.assertRaises(ValueError):
                authority.check_clock(prior | {"continuation": digest(amendment)}, old)
