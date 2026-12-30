"""One physical writer, unchanged worker charges, and restart-safe publication."""

import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import numerics, physical, storage, transport
from aai.journal import Journal, encode


class SerialWriter(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        db = self.enterContext(closing(sqlite3.connect(":memory:")))
        db.executescript(
            """
            create table allocation(id text primary key, body blob, mac blob);
            create table attempts (grant blob, status text, ended integer);
            begin immediate;
            """
        )
        self.limits = {
            k: {"initial": 10, "protected": 10, "limit": 200}
            for k in ("controller", "boot")
        }
        self.slot = {
            "boot": "boot",
            "envelopes": {
                "p": {
                    "worker": {"retained": 32, "temporary": 10},
                    "controller": {"retained": 16, "temporary": 8},
                    "scratch": 42,
                }
            },
        }
        self.terms = {
            "capture": {"reserve": 2, "serial_writer": "n03-v1"},
            "identity": "placement",
            "capacity": {"pricing": "diagnosis", "storage": self.limits},
            "outside": {"controller": 1, "boot": 0},
        }
        self.c = SimpleNamespace(
            db=db,
            root=root,
            journal=Journal(root, "development", create=True),
            standing=self.terms,
            slots={"a": self.slot, "b": self.slot},
            version="v",
            ns="production",
            reviewed=True,
            dev=False,
        )
        task = {"exclusive": False, "member": "ordinary", "profile": "p"}
        self.grant = {
            "task": task,
            "token": "new",
            "generation": 1,
            "standing": "placement",
            "namespace": "production",
            "code": "v",
            "lane": "a",
            "charge": storage.charge(self.slot, task),
        }
        prior = encode(self.grant | {"lane": "b", "token": "prior"})
        db.executemany(
            "insert into attempts values(?,?,?)",
            [(prior, "captured", None), (prior, "issued", None), (prior, "issued", 1)],
        )
        self.volumes = {
            h: {"allocated": 10, "free": 200, "ambiguous": 0} for h in self.limits
        }
        self.enterContext(patch.object(physical, "_initialize"))
        self.enterContext(
            patch.object(physical, "_measure", return_value=(self.volumes, {}))
        )
        self.free = self.enterContext(
            patch.object(storage, "available", return_value=200)
        )

    def issue(self):
        physical.reserve(self.c, self.grant, ({}, {}))
        return physical._read(self.c, "issue/new")

    def test_exact_writer_boundary_and_unmodified_overlap(self):
        self.limits["controller"]["limit"] = 62
        self.free.return_value = 52
        p = self.issue()
        self.assertEqual(p["serial_writer"], "n03-v1")
        self.assertEqual(p["overlap"], [self.grant["charge"]])
        self.assertEqual(p["peak"]["controller"]["outstanding"], 40)
        self.assertEqual(p["peak"]["boot"]["outstanding"], 84)

    def test_old_policy_and_worker_siblings_remain_additive(self):
        del self.terms["capture"]["serial_writer"]
        self.limits["controller"]["limit"] = 69
        with self.assertRaises(physical.CapacityHeld):
            self.issue()
        self.limits["controller"]["limit"] = 70
        p = self.issue()
        self.assertNotIn("serial_writer", p)
        self.assertEqual(p["peak"]["controller"]["outstanding"], 48)
        self.assertEqual(p["peak"]["boot"]["outstanding"], 84)

    def test_protection_and_no_discount_on_worker_or_free_space(self):
        self.free.return_value = 51
        with self.assertRaisesRegex(physical.CapacityHeld, "free blocks"):
            self.issue()
        self.free.return_value = 52
        self.limits["controller"]["limit"] = 61
        with self.assertRaisesRegex(physical.CapacityHeld, "physical reserve"):
            self.issue()
        self.limits["controller"]["limit"] = 62
        self.volumes["boot"]["ambiguous"] = 5
        self.limits["boot"]["limit"] = 110
        with self.assertRaisesRegex(physical.CapacityHeld, "physical reserve"):
            self.issue()

    def test_maximum_is_independent_of_order(self):
        a = {"controller": {"retained": 300, "temporary": 1}}
        b = {"controller": {"retained": 30, "temporary": 15}}
        for claims in ([a, b], [b, a]):
            self.assertEqual(
                physical._serial_charges(claims)[-1],
                {"controller": {"retained": 330, "temporary": 15}},
            )

    def test_no_mixed_or_exclusive_scope(self):
        for bad in (
            {"standing": "old"},
            {"code": "other"},
            {"charge": {}},
            {"task": self.grant["task"] | {"exclusive": True}},
            {"task": self.grant["task"] | {"member": numerics.COMPATIBLE}},
        ):
            with self.assertRaisesRegex(ValueError, "serial writer scope"):
                physical._serial(self.c, self.grant | bad)
        self.terms["capture"]["serial_writer"] = True
        with self.assertRaisesRegex(ValueError, "serial writer scope"):
            self.issue()

    def test_retries_charge_existing_blocks_once_and_keep_reserves(self):
        self.issue()
        here = self.c.journal.base
        self.limits["controller"]["limit"] = 58
        with patch.object(physical, "_report") as report:
            report.return_value = {"allocated": 30}
            with physical.publication(self.c, self.grant):
                transport.put(here / "first", b"1234567")
                with self.assertRaisesRegex(OSError, "backpressure"):
                    transport.put(here / "second", b"1")
            self.assertFalse((here / "second").exists())
            # A restart must count an orphan or a partial previous install.
            report.return_value = {"allocated": 37}
            with physical.publication(self.c, self.grant):
                self.assertEqual(transport.put(here / "first", b"1234567"), 0)
                with self.assertRaisesRegex(OSError, "backpressure"):
                    transport.put(here / "second", b"1")
            self.limits["controller"]["limit"] += 1
            with physical.publication(self.c, self.grant):
                transport.put(here / "second", b"1")
            self.assertEqual(report.call_count, 3)

    def test_partial_and_interrupted_copies_never_exceed_envelope(self):
        here = self.c.journal.base
        bound = {"retained": 10, "temporary": 6}
        with transport.primary_writer(here, bound, 100):
            with (
                self.assertRaisesRegex(ValueError, "overlapping"),
                transport.primary_writer(here, bound, 100),
            ):
                self.fail()
            with self.assertRaisesRegex(RuntimeError, "signed storage"):
                transport.put(here / "oversize", b"x" * 7)
            transport.put(here / "first", b"x" * 6)
            with self.assertRaisesRegex(RuntimeError, "signed storage"):
                transport.put(here / "next", b"x" * 5)
            transport.put(here / "last", b"x" * 4)
        self.assertFalse((here / "oversize").exists())
        self.assertFalse((here / "next").exists())
        # The scoped budget never leaks to later remote transfers.
        transport.put(here / "outside", b"x" * 11)

    def test_interrupted_return_charges_the_full_rewrite_before_replacing(self):
        target = self.c.journal
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        source = Journal(folder, "development", create=True)
        unit = SimpleNamespace(key="diagnostic")
        with target.writer(unit):
            pass
        with source.writer(unit):
            pass
        before = (target.folder(unit) / "attempts.jsonl").read_bytes()
        new = (source.folder(unit) / "attempts.jsonl").read_bytes()
        total = len(before) + len(new)
        small = {"retained": total, "temporary": total - 1}
        bound = {"retained": total, "temporary": total}
        with (
            self.assertRaisesRegex(RuntimeError, "signed storage"),
            transport.primary_writer(target.base, small, total),
        ):
            transport.ledger(source, target, unit)
        self.assertEqual((target.folder(unit) / "attempts.jsonl").read_bytes(), before)
        with transport.primary_writer(target.base, bound, total):
            self.assertEqual(transport.ledger(source, target, unit), len(new))
        with transport.primary_writer(target.base, bound, 0):
            self.assertEqual(transport.ledger(source, target, unit), 0)
        self.assertEqual(len(target.attempts(unit)), 4)

    def test_only_the_post_rotation_executable_can_enable_serial_staging(self):
        from aai.fleet import extension

        old = {"code": "old", "slots": {}}
        candidate = {
            "code": "new",
            "pricing": "diagnosis",
            "standing": self.terms,
            "slots": {"new": {"members": ["ordinary"]}},
        }
        epoch = {
            "phase": "expand",
            "completed": 22,
            "generation": 7,
            "upgrade": {"generation": 7, "earlier": {}},
        }
        proposal = {"epoch": epoch, "code": "new"}
        expected = {"reserve": 2}
        extension._writer_profile(old, candidate, proposal, expected)
        self.assertEqual(expected, self.terms["capture"])
        for bad in (
            {"phase": "growth"},
            {"completed": 21},
            {"generation": 8},
            {"upgrade": {"generation": 7}},
        ):
            with self.assertRaisesRegex(ValueError, "unapproved writer"):
                extension._writer_profile(
                    old, candidate, proposal | {"epoch": epoch | bad}, {}
                )
        for bad in (
            {"pricing": "recovery"},
            {"slots": {"old": {"members": [numerics.COMPATIBLE]}}},
            {"standing": self.terms | {"retain": ["old"]}},
        ):
            with self.assertRaisesRegex(ValueError, "unapproved writer"):
                extension._writer_profile(old, candidate | bad, proposal, {})
        with self.assertRaisesRegex(ValueError, "unapproved writer"):
            extension._writer_profile(old | {"code": "new"}, candidate, proposal, {})
