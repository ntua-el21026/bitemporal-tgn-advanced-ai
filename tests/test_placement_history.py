"""Authenticated standing grants remain recoverable after a preparer role change."""

import os
import shutil
import sqlite3
import subprocess
import unittest
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from test_successor import BOOTS, CONTROL, END, FIRST, PREP, N, T, machines

from aai import sealed
from aai.design import read_design
from aai.fleet import (
    authority,
    continuation,
    controller,
    policy,
    preparation,
    transport,
)
from aai.journal import Journal, encode
from aai.lineage import digest
from aai.recovery import detached, host, workload


class PlacementHistory(unittest.TestCase):
    def test_inventory(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            journal = Journal(root, "development", True)
            old_folder = journal.base / "predecessor"
            folder = root / "fleet"
            public = {}
            for role in ("operator", "policy"):
                key = root / role
                subprocess.run(
                    ["openssl", "genpkey", "-algorithm", "ED25519", "-out", key],
                    check=True,
                )
                pem = subprocess.check_output(
                    ["openssl", "pkey", "-pubout", "-in", key]
                )
                public[role + "_sha256"] = sha256(pem).hexdigest()
                for path in (old_folder, folder):
                    path.mkdir(mode=0o700, exist_ok=True)
                    (path / (role + ".pem")).write_bytes(pem)

            def sign(path, doc, role="operator"):
                raw = path.with_suffix(".json")
                raw.write_bytes(encode(doc))
                path.with_suffix(".sig").write_bytes(
                    subprocess.check_output(
                        [
                            "openssl",
                            "pkeyutl",
                            "-sign",
                            "-inkey",
                            root / role,
                            "-rawin",
                            "-in",
                            raw,
                        ]
                    )
                )

            history = {}

            def issue(path, permit, proof, cap):
                lanes = policy._lanes(permit, proof, cap, folder=path)
                pin = digest(lanes)
                for name, title, doc, key in (
                    ("measurements", "capacity", cap, "operator"),
                    ("placements", "lanes", lanes, "policy"),
                ):
                    sign(path / title, doc, key)
                    archive = path / name / digest(doc)
                    archive.parent.mkdir(exist_ok=True)
                    for suffix in (".json", ".sig"):
                        shutil.copyfile(
                            path / (title + suffix), archive.with_suffix(suffix)
                        )
                if "standing" in lanes:
                    trust = path / "placements" / (pin + ".trust")
                    trust.mkdir()
                    for name in authority.chain(path):
                        shutil.copyfile(path / name, trust / name)
                sample = {
                    "phase": "approval",
                    "evidence": digest(cap),
                    "placement": pin,
                }
                transport.send(
                    journal.base / "approval" / digest(cap), journal.secret, sample
                )
                history[digest(cap)] = digest(sample)
                return lanes

            old, proof, cap, resources = machines(
                digest("cpu"), digest("accepted"), public
            )
            sign(old_folder / "activation", old)
            sign(old_folder / "binding", proof)
            issue(old_folder, old, proof, cap)
            prior = {
                "clock": proof["clock"],
                "code": old["code"],
                "activation": digest(old),
                "proof": digest(proof),
                "versions": [digest(cap)],
                "placements": history.copy(),
            }
            permit = old | {
                "code": digest("successor"),
                "continuation": {
                    "previous_clock": proof["clock"],
                    "milestone_ns": proof["clock"]["deadline_ns"],
                    "issued_ns": T,
                    "funding_until_ns": END,
                    "protection_until_ns": END,
                    "evidence": digest("renewed"),
                    "predecessor_code": old["code"],
                },
            }
            clock = authority.amended_clock(permit)
            binding = authority.binding(permit)
            new = proof | binding | {"clock": clock}
            sign(folder / "activation", permit)
            sign(folder / "binding", new)
            sign(folder / "preparer", policy.preparer(permit, new), "policy")

            cohort = {}
            for member in read_design().roster("diagnosis"):
                decision = digest(member)
                cohort["/".join(map(str, member))] = decision
                transport.send(
                    sealed._name(journal, member),
                    journal.secret,
                    {"schema": "n03-signed-admission-v1", "decision": decision},
                )
            fence = preparation._admission_fence(journal)
            self.assertEqual(fence, digest(cohort))
            slot = resources["slots"]["side"] | {
                "until_ns": END - 5 * N,
                "allowed": [FIRST["key"]],
            }
            standing = {
                "outside": dict.fromkeys(resources["storage"], 0),
                "revocation": "policy-and-local",
                "renew_ns": N,
                "capture": {"bytes": 1024, "depth": 1, "memory": 1024, "reserve": 1},
            }
            current = (
                cap
                | binding
                | {
                    "clock": clock,
                    "binding": digest(new),
                    "pricing": "diagnosis",
                    "admissions": cohort,
                    "storage": resources["storage"],
                    "slots": {"side": slot},
                    "windows": resources["windows"],
                    "standing": standing,
                }
            )
            split = {
                "worker_cpus": [0],
                "preparer_cpus": [1],
                "cpu_cores": {"0": "0/0", "1": "0/1"},
                "sizing": False,
                "worker_until_ns": END - 3 * N,
            }
            suspended = split | {
                "preparer_phase": "inactive",
                "worker_cpus": [0, 1],
                "preparer_cpus": [],
                "admission_fence": fence,
                "sizing_resume_ns": END - N,
            }

            def enroll(partition, i):
                document = binding | {
                    "purpose": "n03-enrollment",
                    "prior": digest(new),
                    "clock": clock,
                    "approved": True,
                    "paid": False,
                    "issued_ns": T + i * N,
                    "workers": {},
                    "boots": {},
                    "partitions": {PREP: partition},
                }
                sign(folder / "enrollment", document)
                return digest(document)

            grants = []
            for i, partition in enumerate((split, suspended), 1):
                pin = enroll(partition, i)
                placement = current | {"enrollment": pin}
                lanes = issue(folder, permit, new, placement)
                self.assertEqual(
                    preparation.worker_phase(permit, lanes, {"lane": "side"}), pin
                )
                grants.append(digest(lanes))
            with self.assertRaises(ValueError):
                policy._lanes(
                    permit,
                    new,
                    placement | {"admissions": cap["admissions"]},
                    folder=folder,
                )

            with closing(sqlite3.connect(folder / "control.sqlite")) as db, db:
                db.execute("create table attempts(grant)")
                db.executemany(
                    "insert into attempts values(?)",
                    [(encode({"standing": k}),) for k in grants],
                )
            report = {
                "clock": clock,
                "status": {"admitted": 50, "verified": 1342, "withheld": 0},
            }
            trace, *arms = workload.exercise()
            cut = {
                "running": {},
                "reservations": {},
                "assessment": digest(report),
                "done": {trace: 1, "R08/1": 1},
                "eligible_minimal": {"R08/1": arms},
            }

            def inventory(path, target):
                primary = SimpleNamespace(
                    root=path,
                    journal=Journal(path, "development"),
                    clock=lambda: clock,
                    get=lambda _: report,
                )
                return detached.inventory(primary, digest("publication"), target)

            replica = root / "replica"
            replica.mkdir(mode=0o700)
            for name in ("fleet", "n03"):
                shutil.copytree(root / name, replica / name)
            target = SimpleNamespace(get=lambda _: {"primary_boot": BOOTS[CONTROL]})
            with (
                patch.object(
                    controller,
                    "snapshot",
                    return_value=(cut, {digest(cap), digest(placement)}),
                ),
                patch.object(
                    continuation, "load", return_value={"prior": prior, "clock": clock}
                ),
                patch.object(host, "_boot", return_value=BOOTS[CONTROL]),
            ):
                source = inventory(root, None)
                self.assertEqual(source["placement_history"], history)
                self.assertEqual(inventory(replica, target), source)
                trust = replica / "fleet/placements" / (grants[0] + ".trust")
                for name in ("enrollment.json", "enrollment.sig"):
                    shutil.copyfile(folder / name, trust / name)
                with self.assertRaises(ValueError):
                    inventory(replica, target)
                (trust / "operator.pem").write_bytes(b"other")
                with self.assertRaisesRegex(ValueError, "original placement trust"):
                    inventory(replica, target)
                trust.rename(replica / "lost")
                with self.assertRaisesRegex(ValueError, "original placement trust"):
                    inventory(replica, target)

            sizing = {
                "worker_cpus": [],
                "preparer_cpus": [0, 1],
                "cpu_cores": split["cpu_cores"],
                "preparer_phase": "sizing",
                "sizing": True,
                "worker_fence": digest(report),
            }
            restored = enroll(sizing, 3)
            phase, generation = preparation._phase(root)
            self.assertEqual(generation, restored)
            preparation._check_sizing(report, phase, clock)
            with self.assertRaises(ValueError):
                preparation._check_sizing(
                    report | {"status": report["status"] | {"verified": 1341}},
                    phase,
                    clock,
                )
            with self.assertRaises(ValueError):
                policy._lanes(
                    permit, new, placement | {"enrollment": restored}, folder=folder
                )
            with self.assertRaises(ValueError):
                authority._preparer_partition(
                    permit,
                    permit["hosts"][PREP],
                    suspended | {"sizing_resume_ns": END - 3 * N},
                    T + N,
                )

    def test_preparer_fence(self):
        fstat = os.fstat

        def root_owned(fd):
            node = list(fstat(fd))
            node[4] = 0
            return os.stat_result(node)

        with (
            TemporaryDirectory() as tmp,
            patch.object(host, "_lock_path", return_value=Path(tmp) / "boot.lock"),
            patch.object(os, "fstat", side_effect=root_owned),
        ):
            marker = host._lock_path().with_suffix(".preparer")
            pin = digest("enrollment")
            marker.write_text(pin)
            marker.chmod(0o444)
            with (
                preparation.worker_guard(pin),
                self.assertRaises(BlockingIOError),
                preparation._phase_lock(pin, exclusive=True),
            ):
                self.fail("sizing overlapped a worker")
            with (
                preparation._phase_lock(pin, exclusive=True),
                self.assertRaises(BlockingIOError),
                preparation.worker_guard(pin),
            ):
                self.fail("worker overlapped sizing")
            with (
                self.assertRaisesRegex(ValueError, "stale"),
                preparation.worker_guard(digest("old")),
            ):
                self.fail("superseded enrollment")
