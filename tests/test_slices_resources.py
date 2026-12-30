"""Per-boot measured partition checks on registered diagnostic tasks."""

import unittest
from copy import deepcopy

import test_slices_expansion

from aai.fleet import expansion, graph, storage
from aai.lineage import digest


class SlicesResourceTest(unittest.TestCase):
    def setUp(self):
        fixture = test_slices_expansion.SlicesExpansionTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        _, sample, slot, source = fixture.worker()
        self.f = fixture.fixture
        old = self.old = deepcopy(self.f.old)
        self.parent = {"enrollment": self.f.proof["enrollment"]}
        old.update(
            allocation=digest(self.parent), measurements=digest("original"), storage={}
        )
        old["standing"]["outside"] = {"controller": 3}
        old["slots"]["source"] = source
        source["scratch"] = 12
        plan = graph.compile_plan()
        job = plan[source["allowed"][0]]
        other = next(
            j
            for j in plan.values()
            if j["member"] == job["member"] and j["profile"] != job["profile"]
        )
        source["allowed"].append(other["key"])
        env = source["envelopes"][job["profile"]]
        env.update(
            memory=64,
            scratch=12,
            controller={"retained": 4, "temporary": 4},
            worker={"retained": 3, "temporary": 2},
        )
        source["envelopes"][other["profile"]] = deepcopy(env)
        entry = self.f.entry
        self.f.host.update(worker_cpus=[1, 2], width=2, bandwidth=8)
        entry.update(
            available_bytes=103,
            templates={"ds1": "source", "ds2": "source"},
            worker_samples={"ds1": sample, "ds2": deepcopy(sample)},
        )
        self.evidence = entry["resource_profile"] = {
            "schema": "slices-resources-v1",
            "code": entry["code"],
            "boot": entry["boot"],
            "trace": digest("joint"),
            "complete": True,
            "combined_peak_bytes": 50,
            "swap_bytes": 0,
            "oom_events": 0,
            "start_ns": 11,
            "end_ns": 90,
            "available_bytes": 112,
            "reserve_bytes": 12,
            "min_available_bytes": 42,
            "lanes": {},
        }
        for i, name in enumerate(("ds1", "ds2"), 1):
            row = self.evidence["lanes"][name] = {
                "cpu": i,
                "runtime": source["runtime"],
                "memory": 40,
                "address_limit": 59,
                "scratch": 8,
                "swap_max": 0,
                "start_ns": 11 + i,
                "end_ns": 89,
                "complete": True,
                "rss_peak": 25,
                "charged_peak": 30,
                "address_peak": 48,
                "scratch_peak": 5,
                "memory_margin": 8,
                "address_margin": 4,
                "scratch_margin": 2,
                "workloads": {
                    job["profile"]: {
                        "task": job["key"],
                        "groups": len(job["groups"]),
                        "expected": digest(job["key"]),
                        "actual": digest(job["key"]),
                        "trace": digest(name),
                        "complete": True,
                    }
                },
            }
            row["service"] = expansion.service_profile(name, row)
        self.packet = {
            "trial": slot["trial"]
            | {
                "memory": 80,
                "scratch": 16,
                "combined_peak_bytes": 50,
                "width": 2,
                "limits": {"memory": 100, "scratch": 20, "bandwidth": 8},
            },
            "evidence": entry,
            "storage": {"initial": 1, "limit": 28, "protected": 3},
            "endpoints": [],
            "processors": {"ds1": 1, "ds2": 2},
        }

    def build(self):
        trial = self.packet["trial"]
        self.f.host["resource_profile"] = trial["resource_profile"] = digest(
            self.evidence
        )
        for k, r in self.evidence["lanes"].items():
            self.f.entry["worker_samples"][k].update(
                trial=digest(trial), resources=digest(r)
            )
        cap, _ = expansion.nominate(self.old, self.parent, {self.f.hid: self.packet}, 5)
        self.verify(cap)
        return cap

    def verify(self, cap):
        f = self.f
        expansion.enroll(f.permit, f.proof, f.proposal)
        expansion.reconcile(f.db, self.old, cap, self.parent, f.proposal)

    def test_only_covered_workloads_and_original_disk_guarantees(self):
        prior = deepcopy(self.old)
        cap = self.build()
        self.assertEqual(self.old, prior)
        source = self.old["slots"]["source"]
        slot = cap["slots"]["ds1"]
        self.assertEqual(slot["allowed"], source["allowed"][:1])
        self.assertEqual((slot["memory"], slot["scratch"]), (40, 8))
        task, other = (graph.compile_plan()[k] for k in source["allowed"])
        env = slot["envelopes"][task["profile"]]
        self.assertEqual(env["memory"], 40)
        self.assertEqual(env["scratch"], 8)
        self.assertEqual(
            storage.charge(slot, task)["controller"],
            storage.charge(source, task)["controller"],
        )
        self.assertEqual(
            storage.charge(slot, task)[slot["boot"]],
            storage.charge(source, task)[source["boot"]],
        )
        for obj, key, value in [
            (slot, "allowed", source["allowed"]),
            (slot, "memory", 33),
            (env, "scratch", 1),
            (slot["trial"], "resource_profile", digest("other")),
            (self.f.entry["worker_samples"]["ds1"], "resources", digest("other")),
            (self.f.host, "resource_profile", digest("other")),
            (slot, "runtime", digest("other")),
        ]:
            with self.subTest(key=key):
                prior = obj[key]
                obj[key] = value
                with self.assertRaises(ValueError):
                    self.verify(cap)
                obj[key] = prior
        self.verify(cap)
        self.assertNotIn(other["key"], slot["allowed"])

    def test_unsafe_trials_even_with_recomputed_hashes(self):
        e = self.evidence
        row = e["lanes"]["ds1"]
        case = next(iter(row["workloads"].values()))
        for obj, key, value in [
            (self.f.entry, "available_bytes", 89),
            (self.f.entry, "free", 18),
            (self.packet["storage"], "limit", 20),
            (e, "reserve_bytes", 34),
            (e, "min_available_bytes", 9),
            (e, "oom_events", 1),
            (e, "swap_bytes", 1),
            (e, "complete", False),
            (e, "boot", digest("other boot")),
            (e, "code", digest("other code")),
            (e, "combined_peak_bytes", 9),
            (row, "end_ns", 13),
            (row, "start_ns", 10),
            (row, "swap_max", 1),
            (row, "memory_margin", 0),
            (row, "address_peak", 56),
            (row, "charged_peak", 33),
            (row, "rss_peak", 33),
            (row, "scratch_peak", 7),
            (row, "memory", True),
            (row, "service", digest("other unit")),
            (row, "scratch", 4),
            (row, "workloads", {}),
            (case, "complete", False),
            (case, "actual", digest("diverged")),
            (case, "task", "unregistered"),
            (case, "groups", 1),
            (case, "trace", digest("ds2")),
        ]:
            with self.subTest(key=key):
                previous = obj[key]
                obj[key] = value
                with self.assertRaises(ValueError):
                    self.build()
                obj[key] = previous
        self.build()

    def test_reduced_template_cannot_escape_qualification(self):
        cap = self.build()
        with self.assertRaisesRegex(ValueError, "inherit"):
            expansion._partition(
                cap["slots"]["ds1"], "third", {"host": {"provider": "slices"}}
            )
        entry = self.f.entry
        del entry["resource_profile"]
        with self.assertRaisesRegex(ValueError, "missing resource profile"):
            self.verify(cap)

    def test_changed_release_requires_fresh_coincident_evidence(self):
        cap = self.build()
        lanes = {n: cap["slots"][n] for n in self.evidence["lanes"]}
        code = digest("next release")
        proof = deepcopy(self.evidence)
        proof.update(
            start_ns=211, end_ns=290, code=code, trace=digest("next measurement")
        )
        workers = {}
        for name, row in proof["lanes"].items():
            row.update(start_ns=row["start_ns"] + 200, end_ns=row["end_ns"] + 200)
            case = next(iter(row["workloads"].values()))
            case["trace"] = digest([code, name])
            workers[name] = {"resources": digest(row)}
        entry = self.f.entry | {"code": code}
        record = {
            "resource_profile": proof,
            "workers": workers,
            "combined_peak_bytes": 50,
            "available_bytes": 100,
            "start_ns": 210,
            "observed_ns": 295,
        }
        expansion._resources(entry, lanes, record)
        for obj, key, value in [
            (record, "start_ns", 212),
            (record, "available_bytes", 85),
            (proof, "trace", self.evidence["trace"]),
            (case, "trace", digest(name)),
            (case, "groups", 1),
        ]:
            with self.subTest(key=key):
                previous = obj[key]
                obj[key] = value
                workers[name]["resources"] = digest(row)
                with self.assertRaises(ValueError):
                    expansion._resources(entry, lanes, record)
                obj[key] = previous
