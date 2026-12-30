"""Bounded offline counterexamples for the grant and planning boundaries."""

import json
import os
import signal
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.fleet import budget, deadline, graph, storage
from aai.journal import atomic

SECOND = 10**9


def evidence(name, result):
    if path := os.getenv("AAI_DECISION_REVIEW"):
        with (Path(path) / (name + ".json")).open("x") as f:
            json.dump(result, f, indent=2)


def simulated(jobs):
    limit = {"memory": 1000, "scratch": 1000, "bandwidth": 1000}
    trial = {k: 2 * v for k, v in limit.items()}
    slots = {}
    for i, boot in enumerate(["first", "first", "second"]):
        slot = dict(
            **limit,
            trial=dict(**trial, limits=trial, width=2),
            boot=boot,
            role="cpu",
            cpu=i,
            core=i,
            threads=1,
            until_ns=10**16,
            provider="development",
            protected=True,
            paid=False,
            runtime="compatible",
            stratum="test",
            members={},
            releases={},
            envelopes={},
            profiles={},
        )
        for t in jobs.values():
            slot["members"][t["member"]] = "compatible"
            slot["releases"][t["member"]] = "seal"
            slot["envelopes"][t["profile"]] = {
                "memory": 80,
                "scratch": 90,
                "bandwidth": 50,
            }

            def observation(piece, t=t, i=i):
                ns = dict.fromkeys(budget.PHASES, 10 + i)
                ns["live"] += len(piece) * 100
                return {
                    "ns": ns,
                    "groups": len(piece),
                    "elapsed_ns": sum(ns.values()),
                    "bytes": 24,
                    "peak_bytes": 80,
                    "slower_ppm": 1500000,
                    "positions": piece,
                    "audits": len(t.get("audits", [])),
                    "a_applications": t.get("minimum_a"),
                }

            slot["profiles"][t["profile"]] = observation(t["groups"])
            if t["family"] == "isolated":
                slot["profiles"][t["profile"]] = {"segments": {}}
        for t in jobs.values():
            if t["family"] == "isolated":
                from aai.lineage import digest

                groups = t["groups"]
                sample = observation(groups, t=t)
                slot["profiles"][t["profile"]]["segments"][digest(groups)] = sample
        slots[str(i)] = slot
    overheads = {
        k: {"observed_ns": 10, "slower_ppm": 1200000, "pending": 1}
        for k in (*budget.OVERHEAD, "approval")
    }
    return slots, overheads


def cut():
    return {
        "done": {},
        "running": {},
        "reservations": {},
        "partial": {},
        "strata": {},
        "replacements": {},
        "failed": [],
    }


class Decisions(unittest.TestCase):
    def test_graph(self):
        plan = graph.compile_plan()
        result = graph.structural()
        self.assertEqual(
            (
                result["n03_assignments"],
                result["n04_assignments"],
                result["physical_assignments"],
            ),
            (5522, 88, 5610),
        )
        slots, overheads = simulated(plan)
        t = time.perf_counter_ns()
        scenarios = budget.forecast(plan, cut(), slots, overheads, 1)
        evidence(
            "scenarios",
            {
                "structure": result,
                "source": "synthetic arithmetic, no production ETA",
                "scenarios": scenarios,
                "elapsed_ns": time.perf_counter_ns() - t,
            },
        )
        for row in scenarios.values():
            self.assertEqual(row["grants"], 5610, row["unplaced"])
            self.assertGreater(row["ns"], row["controller_busy_ns"])
        self.assertEqual(scenarios["lost_worker"]["lost"], "first")
        self.assertGreater(scenarios["slower_host"]["ns"], scenarios["expected"]["ns"])
        self.assertEqual(scenarios["expected"]["demand_ns"]["approval"], 56100)

    def test_routing(self):
        from aai.lineage import digest

        jobs = graph.compile_plan(True)
        a, b, _, child, block = jobs.values()
        slots, overheads = simulated(jobs)

        def price(jobs, progress):
            return budget.forecast(jobs, progress, slots, overheads, 1)

        k = block["key"]
        progress = cut() | {
            "assessment": "generated",
            "running": {k: "0"},
            "reservations": {
                k: {
                    "stop": 400,
                    "collect_until": 450,
                    "boot": "first",
                    "count": 4,
                    "started": 0,
                    "stratum": "test",
                }
            },
        }
        active = price({k: block}, progress)
        self.assertEqual(active["lost_worker"]["state"], "pending disposition")
        self.assertIsNone(active["lost_worker"]["ns"])
        self.assertEqual(active["lost_worker"]["wait_ns"], 449)
        replacement = cut() | {
            "assessment": "generated",
            "replacements": {k: "seal"},
            "disturbances": {k: 1},
        }
        retry = price({k: block}, replacement)
        self.assertEqual(retry["expected"]["grants"], 1)
        for s in slots.values():
            s["releases"][block["member"]] = "wrong"
        forbidden = price({k: block}, replacement)
        self.assertIsNone(forbidden["expected"]["ns"])
        failure = price(
            {k: block},
            cut() | {"assessment": "generated", "done": {k: 1}, "intrinsic": [k]},
        )
        self.assertEqual(failure["expected"]["state"], "coverage impossible")
        for s in slots.values():
            s["chunk"] = 1
            base = s["profiles"][a["profile"]]
            s["profiles"][a["profile"]] = {
                "segments": {
                    digest([i]): base | {"groups": 1, "positions": [i]}
                    for i in a["groups"]
                }
            }
            del s["profiles"][b["profile"]]
        chunks = price({a["key"]: a}, cut() | {"partial": {a["key"]: a["groups"][1:]}})
        self.assertEqual(chunks["expected"]["grants"], 2)
        self.assertGreaterEqual(chunks["expected"]["controller_busy_ns"], 60)
        gap = price({b["key"]: b}, cut())
        self.assertEqual(gap["expected"]["state"], "unmeasured")
        self.assertIsNone(
            price(
                {child["key"]: child | {"parents": []}},
                cut() | {"partial": {child["key"]: [2]}},
            )["expected"]["ns"]
        )
        evidence(
            "limits",
            {
                "active": active,
                "replacement": retry,
                "wrong_release": forbidden,
                "intrinsic": failure,
                "chunks": chunks,
                "gap": gap,
            },
        )

    def test_deadline_and_storage(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            local = root / "controller"
            worker = root / "lane"
            for p in (local, worker):
                p.mkdir()
            roots = {"controller": local, "lane": worker}
            initial = storage.inventory(roots)
            atomic(local / "operand", b"x" * 8192)
            os.link(local / "operand", local / "alias")
            atomic(worker / "copy", (local / "operand").read_bytes())
            retained = storage.inventory(roots)
            atomic(worker / "partial", b"y" * 8192)
            peak = storage.inventory(roots)
            self.assertEqual(retained["aliases"], 1)
            self.assertGreater(peak["allocated"], retained["allocated"])
            with self.assertRaisesRegex(ValueError, "transient"):
                storage.check(
                    {"controller": {"initial": 8, "protected": 1, "limit": 24}},
                    {},
                    [{"controller": {"retained": 6, "temporary": 2}}] * 2,
                )

            def blocked():
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                if os.fork() == 0:
                    time.sleep(0.65)
                    (worker / "late").write_bytes(b"unexpected")
                    os._exit(0)
                atomic(worker / "started", b"partial")
                time.sleep(10)

            start = time.time_ns()
            with self.assertRaises(TimeoutError):
                deadline.guarded(blocked, start + SECOND // 5, start + SECOND // 2)
            elapsed = time.time_ns() - start
            self.assertTrue((worker / "started").is_file())
            with self.assertRaises(TimeoutError), deadline.writes_before(start):
                atomic(worker / "after", b"x")
            time.sleep(0.68)
            self.assertFalse((worker / "late").exists() or (worker / "after").exists())
            evidence(
                "bytes",
                {
                    "initial": initial,
                    "retained": retained,
                    "peak": peak,
                    "guard_ns": elapsed,
                    "partial": True,
                    "late": False,
                    "sent_bytes": 8192,
                },
            )

    def test_exact_wave_and_late_issue(self):
        import sqlite3
        from types import SimpleNamespace

        from aai.fleet import review
        from aai.fleet.controller import SCHEMA
        from aai.lineage import digest

        at = 10 * SECOND
        a, b, *_ = graph.compile_plan(True).values()
        jobs = {a["key"]: a, b["key"]: b}
        slots, overheads = simulated(jobs)
        for s in slots.values():
            trial = s["trial"]
            trial.update(
                namespace="development",
                boot=s["boot"],
                combined_peak_bytes=60,
                start_ns=1,
                end_ns=100,
            )
            s["lease_ns"] = SECOND
            for profile, r in s["profiles"].items():
                r.update(
                    profile=profile,
                    boot=s["boot"],
                    namespace="development",
                    trial=digest(trial),
                    runtime=s["runtime"],
                    start_ns=1,
                    end_ns=1 + r["elapsed_ns"],
                )
                s["envelopes"][profile].update(
                    trial=digest(trial),
                    worker={"retained": 5, "temporary": 10},
                    controller={"retained": 5, "temporary": 10},
                )
        for name, r in overheads.items():
            r.update(namespace="development", phase=name, start_ns=100, end_ns=110)
        stage = {
            "clock": {"start_ns": 0, "deadline_ns": 120 * 3600 * SECOND},
            "namespace": "development",
            "version": "fixture",
            "stage": "diagnosis",
        }
        original = cut() | {
            "assessment": None,
            "capacity": digest(
                {"slots": slots, "code": "fixture", "namespace": "development"}
            ),
            "intrinsic": [],
            "references": [],
            "attempt_costs": "first",
            "observations": 0,
            "retained": {},
            "io_failures": [],
        }
        wave = {
            "0": {
                "key": a["key"],
                "work_ns": 1800,
                "stop": at + 1800,
                "collection_ns": 100,
            },
            "2": {
                "key": b["key"],
                "work_ns": 2400,
                "stop": at + 2400,
                "collection_ns": 110,
            },
        }
        doc = {
            "namespace": "development",
            "code": "fixture",
            "scope": stage,
            "plan": digest(jobs),
            "cut": original,
            "cut_id": digest(original),
            "slots": slots,
            "issued_ns": at,
            "expires_ns": at + 3000,
            "reserve_ns": 10,
            "approved": True,
            "units": "ns",
            "horizon": "diagnosis",
            "wave": wave,
            "overheads": overheads,
            "purpose": "wave",
            "storage": {
                h: {"initial": 10, "protected": 5, "limit": 60}
                for h in ("controller", "first", "second")
            },
        }
        estimate = budget.assessment(doc, jobs)
        doc["remaining_ns"] = estimate["remaining_ns"]
        budget.validate(doc, jobs, "development")
        self.assertGreaterEqual(estimate["remaining_ns"]["expected"], 2510)
        pin = digest(doc)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.executescript(SCHEMA)
        db.execute("insert into approvals values(1,?,?)", (pin, json.dumps(doc)))
        db.execute("insert into requests values(1,0,1,'',0,'approved')")
        c = SimpleNamespace(
            db=db,
            row=lambda: {"mode": "running"},
            slots=slots,
            graph=jobs,
            cut=lambda: original,
        )
        grant = {
            "sequence": 1,
            "lane": "0",
            "task": a,
            "decision": pin,
            "stop": wave["0"]["stop"],
            "cut_id": doc["cut_id"],
        }
        review.valid_issue(c, grant, at + 1)
        with self.assertRaisesRegex(ValueError, "insufficient service"):
            review.valid_issue(c, grant, at + 1700)
        c.cut = lambda: original | {"io_failures": [["other", 1, 100]]}
        with self.assertRaisesRegex(ValueError, "transfer costs"):
            review.valid_issue(c, grant, at + 2)
        with self.assertRaisesRegex(ValueError, "stale progress"):
            budget.fresh(doc, at + 3000, doc["cut_id"])
        bad = {"2": wave["2"] | {"stop": at + 1850, "work_ns": 1850}}
        self.assertIsNone(
            budget.assessment(doc | {"wave": wave | bad}, jobs)["remaining_ns"][
                "expected"
            ]
        )
        evidence(
            "wave",
            {
                "estimate": estimate,
                "late_issue_rejected": True,
                "overlap_rejected": True,
                "foreign_cost_rejected": True,
            },
        )

    def test_policy_specific_profile(self):
        jobs = graph.compile_plan()
        minimal = jobs["R02/2"]
        keys = [minimal["key"], "R02/profile/A", "R02/profile/B"]
        subset = {k: jobs[k] for k in keys}
        slots, overheads = simulated(subset)
        state = cut() | {
            "assessment": "generated",
            "done": {"R02/2": "committed"},
            "strata": {"R02/2": "test"},
            "eligible_minimal": {
                "R02/2": [p for p in minimal["groups"] if not p.endswith("/B")]
            },
        }
        result = budget.forecast(subset, state, slots, overheads, 1)
        self.assertEqual(result["expected"]["grants"], 1)
        self.assertEqual(result["expected"]["unplaced"], {jobs[keys[-1]]["profile"]: 1})
        evidence("profiles", result)

    def test_idle_cut_and_delivery(self):
        """Read a stationary cut without granting authority, then invalidate it on I/O."""
        import subprocess

        from aai.fleet import review, simulation
        from aai.fleet.controller import Controller
        from aai.fleet.rehearsal import rehearsal_slots
        from aai.journal import Journal, encode
        from aai.lineage import digest
        from aai.retrieval import _refresh_members

        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            root = directory / "controller"
            folder = root / "fleet"
            signer = directory / "external"
            for p in (root, folder, signer, root / "evidence"):
                p.mkdir(mode=0o700)
            Journal(root, "development", True)
            config = rehearsal_slots([directory / "cpu"], "development")
            slot = config["slots"]["cpu"]
            now = time.time_ns()
            slot["trial"].update(
                start_ns=now - 4 * SECOND,
                end_ns=now - 3 * SECOND,
                namespace="development",
                boot=slot["boot"],
                combined_peak_bytes=1024,
            )
            slot.update(envelopes={}, profiles={})
            atomic(folder / "lanes.json", encode(config))
            c = Controller(root, True, create=True)
            self.addCleanup(c.db.close)
            clock = {
                "start_ns": now - 5 * SECOND,
                "deadline_ns": now - 5 * SECOND + 120 * 3600 * SECOND,
            }
            k = next(iter(c.graph))
            row = review.request(c, {"cpu": k}, clock, now)
            terms = simulation._terms(row, now, slot["boot"])
            doc = review.prepare(row, terms)
            with self.assertRaisesRegex(ValueError, "ineligible assignment"):
                budget.validate(doc, c.graph, c.ns)
            quiet = {key: v for key, v in doc.items() if key not in ("bounded", "wave")}
            for phase in ("approval", "preparation", "qualification"):
                quiet["overheads"][phase] = terms["overheads"]["close"] | {
                    "phase": phase
                }
            quiet["horizon"] = "diagnosis"
            preview = budget.validate(quiet, c.graph, c.ns, planning=True)
            self.assertIsNone(preview["remaining_ns"]["expected"])
            with self.assertRaisesRegex(ValueError, "empty wave"):
                budget.validate(quiet, c.graph, c.ns)
            old = c.cut()
            with c.db:
                c.log("transfer_interrupted", token="generated", elapsed_ns=21)
            self.assertNotEqual(c.cut(), old)
            self.assertEqual(c.cut()["io_failures"], [["generated", 1, 21]])

            # A damaged signature must not consume the response address.
            key = signer / "ephemeral"
            subprocess.run(
                ["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True
            )
            subprocess.run(
                [
                    "openssl",
                    "pkey",
                    "-in",
                    key,
                    "-pubout",
                    "-out",
                    folder / "reviewer.pem",
                ],
                check=True,
            )
            atomic(signer / "response", encode(doc))
            atomic(signer / "bad", b"bad")
            with self.assertRaisesRegex(ValueError, "invalid authorization signature"):
                review.deliver(folder, signer / "response", signer / "bad")
            self.assertFalse((folder / "decisions").exists())
            pin = simulation._sign(signer, doc, key)
            self.assertEqual(budget.approved(folder, "decisions/" + pin), doc)
            self.assertEqual(pin, digest(doc))
            with self.assertRaisesRegex(ValueError, "ineligible assignment"):
                budget._recompute(pin, budget.encode_json(doc), c.ns)
            # Even a direct member refresh must stop before opening sources.
            atomic(root / "evidence/pending-import.json", b"unfinished")
            with self.assertRaisesRegex(ValueError, "finish selective import"):
                _refresh_members(root, [], [])
            evidence(
                "idle",
                {
                    "missing_resource_forecast": preview["remaining_ns"],
                    "invalid_signature_installed": False,
                    "signed_ineligible_rejected": True,
                    "cost_epoch_invalidated": True,
                    "overlapping_refresh_prevented": True,
                },
            )

    def test_stranded_copy(self):
        import sqlite3

        from aai.fleet.controller import SCHEMA, Controller

        child = next(
            t for t in graph.compile_plan(True).values() if t["family"] == "isolated"
        )
        k = child["key"]
        c = Controller.__new__(Controller)
        c.db = sqlite3.connect(":memory:")
        self.addCleanup(c.db.close)
        c.db.row_factory = sqlite3.Row
        c.db.executescript(SCHEMA)
        c.graph = {k: child | {"parents": []}}
        slots, overheads = simulated(c.graph)
        c.config = {"slots": slots, "namespace": "development", "code": "v"}
        charge = {
            "controller": {"retained": 80, "temporary": 20},
            "first": {"retained": 10, "temporary": 50},
        }
        c.db.execute("insert into control values('running','development','v',null,1)")
        c.db.execute(
            "insert into tasks values(?,'unresolved',1,1,?,null)",
            (k, json.dumps(child["groups"])),
        )
        c.db.execute(
            """insert into attempts(token,id,generation,lane,grant,started,expires,status,ended)
            values('x',?,1,'0',?,1,2,'unresolved',3)""",
            (k, json.dumps({"charge": charge})),
        )
        progress = c.cut()
        self.assertEqual(progress["retained"], {"controller": 100, "first": 60})
        result = budget.forecast(c.graph, progress, slots, overheads, 4)
        self.assertEqual(result["expected"]["state"], "pending disposition")
        self.assertIsNone(result["expected"]["ns"])
        sample = budget.route(child, slots["0"], child["groups"])
        self.assertEqual(budget.duration(child, sample, False), sample["elapsed_ns"])
        with self.assertRaisesRegex(ValueError, "geometry"):
            budget.duration(child, sample | {"groups": 1 + len(child["groups"])}, False)
        evidence(
            "stranded",
            {
                "retained_bounds": progress["retained"],
                "scenarios": result,
                "proration_refused": True,
            },
        )
