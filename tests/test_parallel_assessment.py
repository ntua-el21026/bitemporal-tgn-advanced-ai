"""Mixed native journals, partial work and adverse evidence under isolated readers."""

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from time import monotonic_ns, time_ns
from unittest.mock import patch

from test_v1_continuation import fixture

from aai import assessment, publication
from aai.admission import generated
from aai.design import read_design
from aai.fleet import bridge, budget
from aai.journal import Journal
from aai.lineage import digest
from aai.plan import plan
from aai.recovery import host
from aai.worker import Worker


def _pool():
    cpus = {assessment._core(cpu): cpu for cpu in sorted(os.sched_getaffinity(0))}
    readers = [
        {
            "name": f"reader-{cpu}",
            "boot": host._boot(),
            "cpu": cpu,
            "core": core,
            "memory": 4 << 30,
            "until_ns": time_ns() + 90 * 10**9,
        }
        for core, cpu in list(cpus.items())[:4]
    ]
    return {
        "code": budget.code(),
        "ledger": digest("cut"),
        "placement": digest("pool"),
        "readers": readers,
    }


class Assessment(unittest.TestCase):
    def test_member_closure(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        study = read_design()
        units = plan(study)
        root = base / "sample"
        _, old, doc = fixture(base)
        member = "collegemsg/M1/27611"
        records = {k: r for k, r in doc["units"].items() if r["member"] == member}
        skip = [digest(k) for k in doc["units"] if k not in records]
        shutil.copytree(old / "n03", root / "n03", ignore=shutil.ignore_patterns(*skip))
        store = Journal(root, "development")
        case = generated("M1", "collegemsg")
        version = Worker(study, case, store).version
        proofs = {
            k: digest(
                ["aai-verified-import-v2", digest(r), case.key, version, r["seal"]]
            )
            for k, r in records.items()
        }
        transition = {
            "namespace": "development",
            "prior": {"comparison": records},
            "bridge": {
                "records": proofs,
                "admissions": {member: case.key},
                "versions": {member: version},
            },
        }
        mixed = bridge.BridgeWorker(
            study, case, store, root, records, transition=transition
        )
        w = {member: mixed}
        child = next(
            u
            for u in units.values()
            if u.family == "isolated"
            and u.parents == (member + ":controls:tie_only:7611:-",)
        )
        store.seed(case, create=True)
        mixed.execute(child, [1])
        projections = {case.key: assessment.verification._physical_projection(mixed)}
        for seed in range(27612, 27615):
            u = units[f"collegemsg/M1/{seed}:controls:no_delay:-:-"]
            current = Worker(study, generated("M1", "collegemsg", seed), store)
            current.execute(u, limit=1 if seed == 27612 else 3)
            w[u.member] = current
            projections[current.case.key] = (
                assessment.verification._physical_projection(current)
            )
        store.path(u, 12).write_bytes(store.path(u, 0).read_bytes())
        serial = root / "serial"
        pool = root / "parallel"
        audit = {}
        with (
            patch.object(
                assessment, "_projection", side_effect=lambda s, r, j, u, t: w[u.member]
            ),
            patch.object(
                assessment.verification,
                "_physical_projection",
                side_effect=lambda r: projections[r.case.key],
            ),
        ):
            start = monotonic_ns()
            expected = publication.reduce_store(
                study, units, root, True, serial, observed_only=True
            )
            elapsed = monotonic_ns() - start
            errors = json.loads((store.base / "withheld.json").read_bytes())
            contract = _pool()
            actual = publication.reduce_store(
                study,
                units,
                root,
                True,
                pool,
                observed_only=True,
                assessment=audit,
                readers=contract,
            )
            self.assertEqual(expected, actual)
            self.assertEqual(
                errors, json.loads((store.base / "withheld.json").read_bytes())
            )
            self.assertEqual(set(errors), {u.key})
            self.assertEqual(actual["verified"], 4)
            self.assertEqual(actual["dispositions"]["partial"], 2)
            for path in serial.rglob("*"):
                if path.is_dir():
                    continue
                self.assertEqual(
                    path.read_bytes(),
                    (pool / path.relative_to(serial)).read_bytes(),
                    path.name,
                )
            print(json.dumps({"serial_ns": elapsed, "status": actual, **audit}))
            self.assertFalse(
                any("fallback" in r for r in audit["readback"]["members"].values())
            )
            roster = {member: [u for u in units.values() if u.member == member]}
            with patch.object(assessment, "_read_member", side_effect=EOFError):
                checked, activity = assessment.reduce_members(
                    study, root, roster, store, None, contract
                )
                self.assertTrue(activity["members"][member]["fallback"])
                self.assertEqual(checked.imports, proofs)
                self.assertIn(child.key, checked.fragments)
            snapshot = {store.path(u, 12): assessment._stamp(store.path(u, 12))}
            store.path(u, 12).touch()
            self.assertFalse(assessment._unchanged(snapshot))
