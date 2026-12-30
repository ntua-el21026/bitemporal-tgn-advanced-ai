"""Model-free coverage for university allocations under a co-signed roster."""

import unittest
from copy import deepcopy

import test_fleet_expansion

from aai.fleet import expansion, numerics
from aai.lineage import digest


class SlicesExpansionTest(unittest.TestCase):
    def setUp(self):
        # Reuse the closed generations and independent readback evidence.
        f = self.fixture = test_fleet_expansion.ExpansionTest()
        self.addCleanup(f.doCleanups)
        f.setUp()
        f.host["provider"] = "slices"
        f.hid = f.spec["host_id"] = digest(["slices", f.entry["instance"]])
        f.record["endpoint"] = digest(f.spec)
        f.proposal["expansion"] = {f.hid: f.entry}
        del f.entry["credit_until_ns"]
        grant = self.grant = {
            "purpose": "slices-n03",
            "project": digest("research project"),
            "authorization": digest("research approval"),
            "approved": True,
            "paid": False,
            "from_ns": 10,
            "until_ns": 800,
            "limits": {
                "instances": 3,
                "vcpus": 18,
                "memory_bytes": 320,
                "storage_bytes": 80,
            },
            "background": {
                "instances": 1,
                "vcpus": 2,
                "memory_bytes": 64,
                "storage_bytes": 20,
            },
        }
        f.entry.update(
            provider_until_ns=700,
            allocation=grant,
            eligibility=digest(grant),
            effective_millicpus=2000,
            resources={
                "instances": 1,
                "vcpus": 8,
                "memory_bytes": 128,
                "storage_bytes": 30,
            },
        )

    def enroll(self):
        f = self.fixture
        return expansion.enroll(f.permit, f.proof, f.proposal)

    def test_independent_readback_and_lifetime(self):
        f = self.fixture
        f.check()
        # A longer provider reservation never extends the operational STOP.
        for obj, key, value in [
            (f.entry, "stop_ns", 526),
            (f.entry, "stop_ns", 499),
            (f.entry, "provider_until_ns", 509),
            (self.grant, "until_ns", 509),
            (self.grant, "from_ns", 101),
            (self.grant, "approved", False),
            (self.grant, "paid", True),
            (f.entry, "scope", "n03-worker"),
            (f.entry, "effective_millicpus", 999),
            (f.entry, "effective_millicpus", 8001),
            (f.entry, "physical_cores", 9),
            (f.entry["resources"], "memory_bytes", 63),
            (f.entry["resources"], "storage_bytes", 29),
            (f.entry["resources"], "instances", 2),
            (f.entry, "allocation", None),
            (f.entry, "data_permission", "missing"),
        ]:
            with self.subTest(key=key, value=value):
                obj[key], previous = value, obj[key]
                f.entry["eligibility"] = digest(self.grant)
                with self.assertRaises(ValueError):
                    self.enroll()
                obj[key] = previous
        f.entry["eligibility"] = digest("unrelated grant")
        with self.assertRaises(ValueError):
            self.enroll()
        f.entry["eligibility"] = digest(self.grant)
        f.samples[-1]["output"] = digest("other readback")
        with self.assertRaises(ValueError):
            f.check()

    def test_cumulative_project_limits_across_sites(self):
        f = self.fixture
        second = deepcopy(f.entry)
        second.update(boot=digest("boot two"), instance=digest("site two"))
        identity = digest(["slices", second["instance"]])
        f.proposal["expansion"][identity] = second
        permit, _ = self.enroll()
        self.assertEqual(len(permit["hosts"]), 2)
        for k in self.grant["limits"]:
            with self.subTest(key=k):
                for entry in [f.entry, second]:
                    entry["allocation"]["background"][k] += 1
                    entry["eligibility"] = digest(entry["allocation"])
                with self.assertRaisesRegex(ValueError, "project capacity"):
                    self.enroll()
                for entry in [f.entry, second]:
                    entry["allocation"]["background"][k] -= 1
                    entry["eligibility"] = digest(entry["allocation"])
        second["allocation"]["limits"]["vcpus"] += 1
        second["eligibility"] = digest(second["allocation"])
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            self.enroll()
        # A site label cannot split a single authorization into two budgets.
        second["allocation"]["project"] = digest("another project")
        second["eligibility"] = digest(second["allocation"])
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            self.enroll()

    def worker(self, *, mixed=False):
        f = self.fixture
        parent = {"enrollment": f.proof["enrollment"]}
        old = deepcopy(f.old)
        old.update(allocation=digest(parent), measurements=digest("source"), storage={})
        old["standing"]["outside"] = {"controller": 3}
        source = old["slots"]["source"]
        source.update(
            provider="google",
            members={f.spec["members"][0]: source["runtime"]},
            root="/lanes/source",
            profiles={},
            cpu=0,
            trial={},
            bandwidth=8,
            until_ns=410,
        )
        for envelope in source["envelopes"].values():
            envelope.update(trial=digest({}), bandwidth=8)
        f.host.update(
            role="worker",
            worker_cpus=[1],
            reader_cpus=[2] if mixed else [],
            width=2 if mixed else 1,
            memory=128,
            bandwidth=8,
            cpu_cores={"1": "0/0", "2": "0/1"},
        )
        trial = {
            "boot": f.entry["boot"],
            "qualification": f.entry["qualification"],
            "bandwidth": 7,
            "start_ns": 11,
            "end_ns": 90,
        }
        sample = {
            "boot": trial["boot"],
            "runtime": source["runtime"],
            "trial": digest(trial),
            "complete": True,
            "actual": digest("result"),
            "expected": digest("result"),
        }
        f.record["overlap_ns"] = 1
        f.entry.update(
            scope="n03-worker-and-readback" if mixed else "n03-worker",
            readers={"remote": f.record} if mixed else {},
            templates={"ds1": "source"},
            worker_samples={"ds1": sample},
            allocated=1,
            free=27,
            outside=2,
            physical_cores=2,
        )
        packet = {
            "trial": trial,
            "evidence": f.entry,
            "storage": {"initial": 1, "limit": 28, "protected": 3},
            "endpoints": [f.spec] if mixed else [],
            "processors": {"ds1": 1},
        }
        cap, addition = expansion.nominate(old, parent, {f.hid: packet}, 5)
        self.assertEqual(addition["expansion"], f.proposal["expansion"])
        self.assertEqual(cap["slots"]["ds1"]["provider"], "slices")
        self.assertEqual(source["provider"], "google")

        def verify():
            self.enroll()
            expansion.reconcile(f.db, old, cap, parent, f.proposal)

        return verify, sample, cap["slots"]["ds1"], source

    def test_worker_must_reproduce_a_registered_class_on_this_boot(self):
        f = self.fixture
        verify, sample, slot, source = self.worker()
        verify()
        for obj, key, value in [
            (slot, "provider", "google"),
            (sample, "runtime", digest("alternate")),
            (sample, "boot", digest("not this boot")),
            (sample, "trial", digest("unrelated trial")),
            (sample, "complete", False),
            (sample, "actual", digest("different")),
            (f.entry, "worker_samples", {}),
            (f.host, "runtimes", f.host["runtimes"] + [digest("unused")]),
            (source, "members", {numerics.COMPATIBLE: source["runtime"]}),
        ]:
            with self.subTest(key=key):
                obj[key], previous = value, obj[key]
                with self.assertRaises(ValueError):
                    verify()
                obj[key] = previous

    def test_mixed_host_requires_independent_cores_and_concurrent_qualification(self):
        f = self.fixture
        verify, *_ = self.worker(mixed=True)
        verify()
        f.host["cpu_cores"]["2"] = "0/0"
        with self.assertRaisesRegex(ValueError, "physical partition"):
            verify()
        f.host["cpu_cores"]["2"] = "0/1"
        f.record["overlap_ns"] = 0
        with self.assertRaisesRegex(ValueError, "unqualified verifier"):
            verify()

    def test_release_change_requalifies_and_preserves_every_original_claim(self):
        f = self.fixture
        old = deepcopy(f.candidate)
        parent = deepcopy(f.proposal)
        code = digest("new executable")
        proposal = f.proposal | {
            "code": code,
            "issued_ns": 300,
            "epoch": {"phase": "au"},
        }
        with self.assertRaises(ValueError):
            expansion.check_parent(parent, proposal)
        with self.assertRaises(ValueError):
            expansion.requalify(parent, code, {})
        readback = deepcopy(f.record)
        samples = next(iter(readback["samples"].values()))
        for i, item in enumerate(samples):
            item.update(
                start_ns=230 + i,
                end_ns=231 + i,
                binding=digest(["new qualification", i]),
            )
        renewal = {
            "previous": digest(f.entry),
            "code": code,
            "boot": f.entry["boot"],
            "complete": True,
            "qualification": digest("new qualification"),
            "combined_peak_bytes": 60,
            "start_ns": 220,
            "observed_ns": 280,
            "workers": {},
            "readers": {"remote": readback},
        }
        records = {f.hid: renewal}
        proposal["expansion"] = expansion.requalify(parent, code, records)
        entry = proposal["expansion"][f.hid]

        def verify():
            expansion.enroll(f.permit, f.proof, proposal)
            expansion.reconcile(f.db, old, f.candidate, parent, proposal)

        verify()
        for obj, key, value in [
            (entry, "data_permission", digest("broader scope")),
            (entry, "stop_ns", 511),
            (entry, "code", parent["code"]),
            (renewal, "previous", digest("different parent")),
            (renewal, "qualification", f.entry["qualification"]),
            (renewal, "readers", {}),
            (renewal, "boot", digest("different boot")),
            (renewal, "start_ns", 199),
            (renewal, "observed_ns", 301),
            (samples[-1], "output", digest("incorrect output")),
            (samples[0], "start_ns", 219),
            (f.spec, "command", ["/other"]),
        ]:
            with self.subTest(key=key):
                obj[key], previous = value, obj[key]
                with self.assertRaises(ValueError):
                    verify()
                obj[key] = previous
        verify()
        self.assertEqual(parent, f.proposal)

    def test_worker_requalification_is_bound_to_the_identical_slot(self):
        f = self.fixture
        verify, _, slot, source = self.worker()
        verify()
        old = deepcopy(f.old)
        old["slots"] = {"source": source, "ds1": slot}
        candidate = deepcopy(old)
        parent = f.proposal
        code = digest("new executable")
        sample = {
            "slot": digest(slot),
            "runtime": slot["runtime"],
            "expected": digest("result"),
            "actual": digest("result"),
            "complete": True,
        }
        observations = {
            f.hid: {
                "previous": digest(f.entry),
                "code": code,
                "boot": f.entry["boot"],
                "complete": True,
                "qualification": digest("new qualification"),
                "combined_peak_bytes": 65,
                "start_ns": 220,
                "observed_ns": 280,
                "workers": {"ds1": sample},
                "readers": {},
            }
        }
        proposal = parent | {
            "code": code,
            "issued_ns": 300,
            "epoch": {"phase": "growth"},
            "expansion": expansion.requalify(parent, code, observations),
        }
        expansion.reconcile(f.db, old, candidate, parent, proposal)
        sample["actual"] = digest("incorrect result")
        with self.assertRaises(ValueError):
            expansion.reconcile(f.db, old, candidate, parent, proposal)
        sample["actual"] = sample["expected"]
        candidate["slots"]["ds1"]["cpu"] = 2
        sample["slot"] = digest(candidate["slots"]["ds1"])
        with self.assertRaises(ValueError):
            expansion.reconcile(f.db, old, candidate, parent, proposal)
