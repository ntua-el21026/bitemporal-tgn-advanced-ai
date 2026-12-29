"""Small model-free tests for prospective diagnostic enrollment."""

import json
import sqlite3
import unittest
from contextlib import closing
from copy import deepcopy

import test_operating

from aai.fleet import expansion, extension, graph, standing
from aai.journal import encode
from aai.lineage import digest


class ExpansionTest(unittest.TestCase):
    def test_release_ordinal_survives_later_addition_and_rotation(self):
        fixture = test_operating.OperatingTest("test_commit_and_three_generations")
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        db = fixture.db
        db.execute("update tasks set state='ready' where id='closed-1'")
        p = {
            "predecessor": "v2",
            "code": "v3",
            "prior": digest("initial"),
            "issued_ns": 30,
            "epoch": extension.boundary(db, fixture.keys, "v2", phase="ax"),
        }

        def commit(doc):
            with db:
                extension._commit(db, doc)
                db.execute("update operating set published=1")
            extension.check_epoch(db, doc)

        commit(p)
        fixture.append("c", 3, "v3", 31, "continued")
        db.execute("insert into allocation values('c','{}','mac')")
        db.commit()

        def advance(old, phase, code, at):
            e = extension.boundary(
                db, fixture.keys, old["code"], phase=phase, parent=old
            )
            return old | {
                "epoch": e,
                "code": code,
                "issued_ns": at,
                "prior": digest(old),
            }

        q = advance(p, "expand", "v4", 40)
        commit(q)
        fixture.append("d", 4, "v4", 41, "accepted")
        db.execute("insert into allocation values('d','{}','mac')")
        db.execute("update tasks set state='accepted' where id='closed-1'")
        db.commit()
        other = advance(q, "expand", "v4", 50)
        commit(other)
        final = advance(other, "au", "v4", 60)
        commit(final)
        self.assertEqual(
            [extension.attempt_code(final, i, "v2") for i in [2, 3, 4, 5]],
            ["v2", "v3", "v4", "v4"],
        )
        with self.assertRaises(ValueError):
            commit(advance(final, "expand", "v5", 70))
        with self.assertRaises(ValueError):
            extension.check_epoch(db, q)
        db.execute("update operating set code='v4' where id=1")
        with self.assertRaises(ValueError):
            extension.check_epoch(db, final)

    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.db.execute("""create table attempts(token,generation,status,grant,output,
                                ended,receipt,reason,id,lane,started,expires)""")
        self.db.execute("create table allocation(id,body)")
        task = next(t for t in graph.compile_plan().values() if t["family"] == "dense")
        r = digest("cpu")
        self.hid = digest(["oracle", digest("instance")])
        self.permit = {
            "hosts": {},
            "hard_ns": 500,
            "continuation": {"protection_until_ns": 525},
        }
        self.proof = {"enrollment": digest("base"), "boots": {}}
        source = {
            "boot": digest("producer"),
            "core": "0/0",
            "host_id": digest("other"),
            "memory": 64,
            "envelopes": {task["profile"]: {}},
            "allowed": [task["key"]],
            "runtime": r,
        }
        self.old = {
            "slots": {"source": source},
            "standing": {"capture": {"readers": []}},
            "admissions": {task["member"]: digest("admitted")},
        }
        self.candidate = deepcopy(self.old)
        self.spec = {
            "boot": digest("new"),
            "cpu": 2,
            "host_id": self.hid,
            "name": "remote",
            "memory": 64,
            "profiles": [task["profile"]],
            "members": [task["member"]],
            "command": ["/bin/reader"],
            "until_ns": 450,
        }
        self.candidate["standing"]["capture"]["readers"].append(self.spec)
        self.candidate["issued_ns"] = 200
        self.host = {
            "provider": "oracle",
            "role": "reader",
            "held": False,
            "protected": True,
            "funding": digest("credit"),
            "paid": False,
            "protection": digest("stop"),
            "runtimes": [r],
            "memory": 64,
            "width": 1,
            "scratch": 20,
            "storage": 30,
            "bandwidth": 1,
            "until_ns": 500,
            "cpu_cores": {"2": "0/1"},
            "reader_cpus": [2],
            "worker_cpus": [],
        }
        self.samples = []
        for i in [1, 2]:
            issue = {"token": str(i), "generation": i}
            self.db.execute(
                "insert into allocation values(?,?)", ("issue/" + str(i), encode(issue))
            )
            grant = {
                "code": digest("producer code"),
                "standing": digest("standing"),
                "physical": digest(issue),
                "decision_until": 9,
                "issued_ns": 1,
                "stop": 10,
                "collect_until": 14,
                "lane": "source",
                "token": str(i),
                "generation": i,
                "boot": source["boot"],
                "runtime": r,
                "namespace": "production",
                "accepted_prefix": i - 1,
                "task": task | {"since": 1, "prior": None},
                "admission": digest("admitted"),
            }
            output = {str(k): digest(k) for k in task["groups"][:i]}
            receipt = {
                "grant": digest(grant),
                "generation": i,
                "token": str(i),
                "error": None,
                "at": 7 + i,
                "written_ns": 7 + i,
            }
            self.db.execute(
                "insert into attempts values(?,?,?,?,?,?,?,NULL,?,?,2,10)",
                (
                    str(i),
                    i,
                    "continued",
                    encode(grant),
                    encode(output),
                    10 + i,
                    encode(receipt),
                    task["key"],
                    "source",
                ),
            )
            self.samples.append(
                receipt
                | {
                    "binding": digest(["input", i]),
                    "output": digest(output),
                    "failed": {},
                    "start_ns": 15 + i,
                    "end_ns": 16 + i,
                    "warm": i > 1,
                    "process": digest("process"),
                }
            )
        self.record = {
            "endpoint": digest(self.spec),
            "boot": self.spec["boot"],
            "complete": True,
            "transport": digest("transport"),
            "isolation": digest("isolation"),
            "samples": {r: self.samples},
            "peak_bytes": 30,
            "address_peak_bytes": 51,
            "transfer_ns": 1,
            "reader_ns": 2,
        }
        self.entry = {
            "host": self.host,
            "boot": self.spec["boot"],
            "instance": digest("instance"),
            "eligibility": digest("eligible"),
            "code": digest("build"),
            "qualification": digest("measured"),
            "observed_ns": 100,
            "credit_until_ns": 600,
            "stop_ns": 510,
            "scope": "model-free-readback",
            "data_permission": digest("scope"),
            "physical_cores": 1,
            "templates": {},
            "readers": {"remote": self.record},
            "combined_peak_bytes": 50,
        }
        self.proposal = {
            "issued_ns": 200,
            "clock": {"start_ns": 1},
            "epoch": {"phase": "expand"},
            "code": digest("build"),
            "enrollment": self.proof["enrollment"],
            "expansion": {self.hid: self.entry},
        }

    def check(self):
        hosts, boots = expansion.enroll(self.permit, self.proof, self.proposal)
        standing.readers(self.candidate, hosts, boots)
        expansion.reconcile(
            self.db, self.old, self.candidate, self.proof, self.proposal
        )

    def test_independent_continuation_and_runtime(self):
        self.check()
        self.assertEqual(self.permit["hosts"], {})
        self.assertEqual(self.proof["boots"], {})
        for field in ("output", "grant", "process"):
            previous = self.samples[-1][field]
            self.samples[-1][field] = digest("other")
            with self.assertRaises(ValueError):
                self.check()
            self.samples[-1][field] = previous
        self.db.execute("update attempts set status='issued' where generation=1")
        with self.assertRaises(ValueError):
            self.check()

    def test_grant_scheduling_fields_are_bound(self):
        raw, proof = self.db.execute(
            "select grant,receipt from attempts where generation=2"
        ).fetchone()
        grant, receipt = json.loads(raw), json.loads(proof)
        for changes in [
            {"since": -1},
            {"since": 3},
            {"since": True},
            {"prior": digest("recovery")},
            {"groups": grant["task"]["groups"][:2]},
            {"unexpected": True},
        ]:
            with self.subTest(changes=changes):
                adjusted = grant | {"task": grant["task"] | changes}
                pin = digest(adjusted)
                self.db.execute(
                    "update attempts set grant=?,receipt=? where generation=2",
                    (encode(adjusted), encode(receipt | {"grant": pin})),
                )
                self.samples[-1]["grant"] = pin
                with self.assertRaises(ValueError):
                    self.check()

    def test_closed_but_ineligible_source(self):
        for command in [
            "update attempts set expires=3",
            "update attempts set receipt=json_set(cast(receipt as text),'$.error','interrupted')",
            "update allocation set body='{}'",
            "delete from allocation",
        ]:
            with self.subTest(command=command):
                self.db.execute("savepoint source")
                self.db.execute(command)
                with self.assertRaises(ValueError):
                    self.check()
                self.db.execute("rollback to source")
                self.db.execute("release source")

    def test_capacity_isolation_and_provider(self):
        for obj, key, value in [
            (self.entry, "code", digest("old")),
            (self.host, "worker_cpus", [0]),
            (self.host, "memory", 63),
            (self.entry, "stop_ns", 530),
            (self.entry, "credit_until_ns", 450),
            (self.record, "address_peak_bytes", 65),
            (self.host, "provider", "google"),
            (self.entry, "data_permission", ""),
            (self.host, "runtimes", [digest("other")]),
            (self.record, "samples", {}),
            (self.spec, "command", ["/bin/other"]),
        ]:
            with self.subTest(key=key):
                previous = obj[key]
                obj[key] = value
                with self.assertRaises(ValueError):
                    self.check()
                obj[key] = previous

    def test_worker_trial_is_physical_and_preserves_the_numerical_contract(self):
        old = deepcopy(self.old)
        parent = {"enrollment": self.proof["enrollment"]}
        old.update(
            allocation=digest(parent), measurements=digest("original"), storage={}
        )
        old["standing"]["outside"] = {"controller": 3}
        slot = old["slots"]["source"]
        slot.update(
            provider="google",
            members={self.spec["members"][0]: slot["runtime"]},
            root="/lanes/source",
            profiles={},
            cpu=0,
            trial={},
            bandwidth=8,
            until_ns=410,
        )
        for envelope in slot["envelopes"].values():
            envelope.update(trial=digest({}), bandwidth=8)
        entry = deepcopy(self.entry)
        entry.update(
            trial=digest("credit"),
            allocated_vcpus=4,
            other_vcpus=4,
            readers={},
            templates={"second": "source"},
            allocated=1,
            free=27,
            outside=2,
        )
        entry["host"].update(
            role="worker", provider="google", worker_cpus=[2], reader_cpus=[]
        )
        host = digest(["google", entry["instance"]])
        trial = {
            "boot": entry["boot"],
            "qualification": entry["qualification"],
            "bandwidth": 7,
        }
        packet = {
            "trial": trial,
            "evidence": entry,
            "storage": {"initial": 1, "limit": 28, "protected": 3},
            "endpoints": [],
            "processors": {"second": 2},
        }
        cap, addition = expansion.nominate(old, parent, {host: packet}, 5)
        p = self.proposal | {"expansion": addition["expansion"]}
        expansion.enroll(self.permit, self.proof, p)
        expansion.reconcile(self.db, old, cap, parent, p)
        self.assertNotIn("second", old["slots"])
        self.assertEqual(cap["slots"]["second"]["bandwidth"], 7)
        entry["other_vcpus"] = 5
        with self.assertRaises(ValueError):
            expansion.enroll(self.permit, self.proof, p)
        entry["other_vcpus"] = 4
        cap["slots"]["second"]["allowed"] = []
        with self.assertRaises(ValueError):
            expansion.reconcile(self.db, old, cap, parent, p)

    def test_no_changed_or_duplicate_host_on_next_addition(self):
        with self.assertRaises(ValueError):
            expansion.check_parent(self.proposal, self.proposal)
        parent = deepcopy(self.proposal)
        parent["expansion"][self.hid]["physical_cores"] = 4
        with self.assertRaises(ValueError):
            expansion.check_parent(parent, self.proposal)
        self.proposal["epoch"]["phase"] = "au"
        self.assertEqual(expansion.check_parent(self.proposal, self.proposal), set())
