"""Small placement, collection, and recovery accounting counterexamples."""

import json
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import capture, controller, graph, requalification, standing, storage
from aai.lineage import digest


class ConcurrentReturns(unittest.TestCase):
    def test_deadlines_and_reassignment(self):
        pool = SimpleNamespace(
            active={},
            idle={},
            service={},
            failures={},
            blocked=set(),
            available=lambda _, g: g["readers"],
        )
        a = {
            "namespace": "production",
            "admission": "x",
            "stop": 10,
            "collect_until": 110,
            "readers": ["r1", "r2"],
        }
        b = a | {"collect_until": 115, "readers": ["r1"]}
        grants = {"a": a, "b": b}
        self.assertEqual(capture._matching(pool, None, grants), {"a": "r2", "b": "r1"})
        pool.blocked.add(("a", "r2"))
        self.assertEqual(capture._matching(pool, None, grants), {"a": "r1"})
        pool.active["live"] = SimpleNamespace(spec={"name": "r1"})
        pool.blocked.clear()
        self.assertEqual(capture._matching(pool, None, grants), {"a": "r2"})
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""create table attempts(token,status,grant,ended);
        create table tasks(id,state);""")
        db.executemany(
            "insert into attempts values(?,?,?,null)",
            [
                ("a", "captured", json.dumps(a)),
                ("b", "issued", json.dumps(b | {"stop": 55})),
            ],
        )
        c = SimpleNamespace(db=db, row=lambda: {"assessment": None, "mode": "running"})
        self.assertEqual(controller.Controller._next_collection(c), 55)
        self.assertEqual(standing.cut(c)["reservations"]["a"]["stop"], 110)
        db.execute("update attempts set ended=90 where token='b'")
        self.assertEqual(controller.Controller._next_collection(c), 110)

    def test_drain_reassigns_failed_edge(self):
        grants = {
            k: {
                "namespace": "production",
                "stop": 10,
                "collect_until": 40,
                "admission": k,
                "readers": names,
            }
            for k, names in [("a", ["r1", "r2"]), ("b", ["r1", "r3"])]
        }
        pool = SimpleNamespace(
            active={},
            idle={},
            blocked=set(),
            failures={},
            service={},
            available=lambda _, g: g["readers"],
        )
        calls = []

        def attempt(row, limit):
            t = row["token"]
            n = pool.assignment[t]
            calls.append((t, n))
            if len(calls) == 1:
                pool.blocked.add((t, n))
            else:
                pool.active[t] = SimpleNamespace(spec={"name": n})

        c = SimpleNamespace(
            _pending=lambda: [
                {"token": k, "status": "captured", "grant": json.dumps(v), "next_ns": 0}
                for k, v in grants.items()
            ],
            _handoff=attempt,
        )
        with (
            patch.object(capture, "time_ns", return_value=11),
            patch.object(capture, "_pool", return_value=pool),
        ):
            capture.drain(c)
        self.assertEqual(len(set(calls)), 3)
        self.assertEqual(set(pool.active), set(grants))
        self.assertIsNone(pool.assignment)

    def test_measured_service_is_separate_from_limits(self):
        jobs = {
            k: {
                "exclusive": False,
                "parents": [],
                "member": k,
                "profile": k,
                "unit": k,
                "critical": 1,
            }
            for k in ("a", "b")
        }
        cap = {
            "slots": {"w": {"allowed": list(jobs)}},
            "windows": {"a": {"work_ns": 900}, "b": {"work_ns": 100}},
            "standing": {
                "service_ns": {
                    "order": digest(sorted(jobs)),
                    "rows": [[5, 3], [30, 12]],
                }
            },
        }
        self.assertEqual(
            graph.DiagnosticIndex(jobs, cap).match(
                jobs, {"a": 1, "b": 1}, {"w": {}}, lambda *_: None
            ),
            {"w": "b"},
        )
        self.assertEqual(cap["windows"]["a"]["work_ns"], 900)

    def test_drained_storage_has_no_transferable_credit(self):
        v = {"allocated": 12, "free": 100}
        limits = {
            k: {"initial": 12, "limit": 105, "protected": 5}
            for k in ("controller", "new")
        }
        nominal = {"controller": 400, "retired": 150}
        report = {
            "assessment": "b" * 64,
            "inventory": "c" * 64,
            "nominal": nominal,
            "at": 1,
            "volumes": dict.fromkeys(["controller", "new", "retired"], v),
        }
        limits["controller"]["settlement"] = report
        cut = {
            "retained": nominal | {"controller": 416, "new": 8},
            "diagnostic_nominal": nominal,
            "settlement": digest(report),
            "assessment": report["assessment"],
        }
        doc = {
            "cut": cut,
            "storage": limits,
            "bounded": {},
            "slots": {"slot": {"boot": "new"}},
            "issued_ns": 2,
            "scope": {"stage": "recovery"},
        }
        self.assertEqual(storage.recovery_balance(doc), {"controller": 16, "new": 8})
        cut["retained"]["retired"] += 1
        with self.assertRaisesRegex(ValueError, "unsettled write"):
            storage.recovery_balance(doc)
        report["volumes"].pop("new")
        with self.assertRaises(ValueError):
            storage.recovery_balance(doc)

    def test_probe_boot_cannot_impersonate_worker(self):
        pin = "d" * 64
        probe = {
            "boot": "1" * 64,
            "identity": pin,
            "role": "probe",
            "provider": "google",
            "protected": True,
            "paid": False,
            "held": False,
            "until_ns": 3,
            "unstarted_members": ["m"],
            "runtimes": ["a" * 64],
            "funding": pin,
            "protection": pin,
            "scanner": pin,
            "unstarted": pin,
        }
        check = {
            "probe_only": probe,
            "host": pin,
            "root": "/proof",
            "until_ns": 3,
            "members": {"m": {"decision": pin, "runtime": "a" * 64}},
        }
        permit = {
            "platform_check": check,
            "hosts": {},
            "hard_ns": 5,
            "prepare_until_ns": 4,
            "from_ns": 1,
            "continuation": {},
            "numerical_launch": {"scanner": pin},
            "carry_from": {"verified_runtimes": {}, "members": {}},
        }
        self.assertEqual(
            requalification.supplemental(permit, {"boots": {}})["platform_check"][
                "boot"
            ],
            probe["boot"],
        )
        with self.assertRaises(ValueError):
            requalification.supplemental(permit, {"boots": {"w": probe["boot"]}})
