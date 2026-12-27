"""Exercise resident siblings and independent intervals on a generated point stream."""

import json
import os
import shutil
import tempfile
import time
import unittest
from dataclasses import replace
from functools import partial
from pathlib import Path
from unittest.mock import patch

from aai.admission import generated
from aai.design import read_design
from aai.fleet import graph, packages, storage, successor, transport
from aai.journal import Journal
from aai.lineage import digest
from aai.progress import attempts, claims
from aai.worker import Worker

KEY = "collegemsg/M1/27611:isolated:independent/lower:7615:-"


def _resident(root, lane):
    return Worker(
        read_design(), generated("M1", "collegemsg"), Journal(root, "development")
    )


def _run(worker, package, limits, binding):
    t = time.time_ns()
    report = packages.execute(worker, package, limits, binding)
    return dict(report, started=t, ended=time.time_ns(), pid=os.getpid())


def _cores():
    choices = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        root = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        core = tuple((root / k).read_text() for k in ("physical_package_id", "core_id"))
        choices.setdefault(core, cpu)
    return list(choices.values())


def _limits():
    end = time.time_ns() + 300 * 10**9
    return packages.Limits(
        lease_ns=end,
        stop_ns=end,
        collect_ns=end + 10**10,
        reserve_ns=10**10,
        child_ns=10**9,
        memory=8 << 30,
        child_memory=64 << 20,
        retained=32 << 20,
        packet=1 << 20,
        temporary=2 << 20,
        queries=32,
    )


def _read(worker, groups):
    u = worker.units[KEY]
    parent = worker.read(worker.units[u.parents[0]])
    child = worker.isolated_reader(u, [parent])
    history = attempts(worker.journal, u)
    result = {}
    for g in groups:
        series = child(g)
        row, _, pin = worker.journal.load(u, g)
        claims(history[g], {g})(g, row["attempt"])
        assert pin == series.pins[g]
        # Include every state, word, layout, mask, tie, access, rank, cursor,
        # continuation and denominator. Drop only attempt-specific fields.
        result[g] = digest(
            {k: v for k, v in row.items() if k not in ("attempt", "work_ns")}
        )
    return result


class ResidentIntervals(unittest.TestCase):
    def test_registered_map(self):
        plan = graph.compile_plan()
        study = read_design()
        generations = {k: 1 for k, t in plan.items() if t["family"] == "isolated"}
        queries = {r["group_index"]: r["queries"] for r in study.extension}
        expected = [(k, g) for k in generations for g in plan[k]["groups"]]
        for width, n in [(1, 4290), (2, 2310), (4, 1210)]:
            packs = list(packages.partition(plan, generations, queries, width=width))
            self.assertEqual(len(packs), n)
            self.assertEqual(
                [(b.key, g) for p in packs for b in p.pieces() for g, _ in b.positions],
                expected,
            )
        self.assertEqual(len(expected), 31680)
        self.assertEqual(sum(queries[g] for k, g in expected), 45980)
        self.assertEqual(sum(1 for p in packs for b in p.pieces()), 16060)

        package = next(p for p in packs if len(p.batches) == 4)
        prices = {
            "worker": {"retained": 12 << 20, "temporary": 2 << 20},
            "controller": {"retained": 5 << 20, "temporary": 3 << 20},
            "scratch": 15 << 20,
        }
        limits = _limits()
        slot = {
            "boot": "host",
            "members": {package.member: "cpu"},
            "runtime": "cpu",
            "held": False,
            "until_ns": limits.collect_ns,
            "memory": limits.memory,
            "scratch": 56 << 20,
            "envelopes": {plan[b.key]["profile"]: prices for b in package.batches},
        }
        reserve = partial(packages.reservation, package, plan, slot, limits, queries)
        charges = reserve()
        self.assertEqual(charges["host"]["retained"], 48 << 20)
        self.assertEqual(charges["controller"]["temporary"], 12 << 20)
        self.assertGreater(len(list(package.pieces())), 4)
        slot["scratch"] -= 1
        with self.assertRaisesRegex(ValueError, "storage"):
            reserve()
        b = package.batches[0]
        tail = tuple(g for g, _ in b.positions[1:])
        (suffix,) = packages.partition(
            plan, {b.key: 2}, queries, remaining={b.key: tail}
        )
        self.assertEqual(suffix.batches, (packages.Batch(b.key, 2, b.positions[1:]),))
        with self.assertRaises(ValueError):
            list(
                packages.partition(
                    plan, {b.key: 2}, queries, remaining={b.key: tail * 2}
                )
            )

    def test_execution(self):
        study = read_design()
        case = generated("M1", "collegemsg")
        initial = case.op.identity()
        with tempfile.TemporaryDirectory() as td:
            fixture = Path(td) / "fixture"
            fixture.mkdir(mode=0o700)
            source = Worker(study, case, Journal(fixture, "development", True))
            u = source.units[KEY]
            parent = source.units[u.parents[0]]
            for key in parent.parents:
                source.execute(source.units[key])
            source.execute(parent)
            binding = packages.Binding(
                source.version, case.key, source.read(parent).seal
            )
            execute = partial(packages.execute, binding=binding)
            frame = source.frame(u)

            def batch(first, *ids, generation=1):
                return packages.Batch(
                    KEY + "#" + str(first),
                    generation,
                    tuple((g, len(frame.groups[g])) for g in ids),
                )

            def resident(name):
                path = shutil.copytree(fixture, Path(td) / name)
                return Worker(study, case, Journal(path, "development"))

            def run(owner, pack, grouped):
                start = time.monotonic_ns()
                if grouped:
                    limits = _limits()
                    reply = execute(owner, pack, limits)
                    self.assertIsNone(reply["reason"])
                else:
                    for part in pack.batches:
                        owner.execute(u, tuple(g for g, n in part.positions))
                duration = time.monotonic_ns() - start
                started = time.monotonic_ns()
                if grouped:
                    pins, missing, errors = packages.verify(
                        owner, pack, limits, binding
                    )
                    self.assertFalse(missing or errors)
                    self.assertEqual(
                        pins, {tuple(row[:3]): row[-1] for row in reply["committed"]}
                    )
                else:
                    for part in pack.batches:
                        ids = [g for g, _ in part.positions]
                        _, pins, errors = transport.verify_diagnostic(
                            owner, {"unit": KEY, "groups": ids}, {}
                        )
                        self.assertFalse(errors)
                        self.assertEqual(list(pins), ids)
                read_ns = time.monotonic_ns() - started
                size = storage.inventory({"results": owner.journal.folder(u)})
                return {
                    "elapsed_ns": duration,
                    "read_ns": read_ns,
                    "allocated": size["allocated"],
                    "restore_count": len(owner.depths),
                    "metrics": dict(owner.metrics),
                }

            # Positions 4 and 9 contain ties. Position 9 belongs to a distinct
            # original batch but has the same physical predecessor and successor.
            p = packages.Package(
                u.member, KEY, parent.key, 0, 12, (batch(1, 4, 5), batch(9, 9, 10))
            )
            old, new = resident("single"), resident("resident")
            before, after = run(old, p, False), run(new, p, True)
            self.assertEqual((before["restore_count"], after["restore_count"]), (2, 1))
            self.assertEqual(_read(old, [4, 5, 9, 10]), _read(new, [4, 5, 9, 10]))
            self.assertEqual(case.op.identity(), initial)
            self.assertEqual(len(new.journal.attempts(u)), 8)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                execute(new, p, _limits())
            self.assertEqual(len(new.journal.attempts(u)), 8)
            for attr, value, reason in [
                ("retained", 1, "storage"),
                ("memory", 1, "memory"),
                ("child_ns", 400 * 10**9, "deadline"),
            ]:
                report = execute(new, p, replace(_limits(), **{attr: value}))
                self.assertEqual((report["committed"], report["reason"]), ([], reason))

            mid = replace(
                p, predecessor=12, successor=20, batches=(batch(13, 13, 14, 15, 16),)
            )
            end = replace(
                p, predecessor=20, successor=None, batches=(batch(21, 21, 22),)
            )
            resumed = resident("partial")
            limits = replace(_limits(), queries=1)
            with self.assertRaisesRegex(ValueError, "changed parent"):
                packages.execute(resumed, end, limits, replace(binding, parent="stale"))
            report = execute(resumed, end, limits)
            pins, missing, errors = packages.verify(resumed, end, limits, binding)
            self.assertEqual(
                (len(pins), missing, errors), (1, [(KEY + "#21", 1, 22)], {})
            )
            self.assertEqual(report["reason"], "requests")
            self.assertEqual(report["queries"], 1)
            part = replace(end, batches=(batch(21, 22, generation=2),))
            self.assertEqual(execute(resumed, part, _limits())["queries"], 2)
            pins, missing, errors = packages.verify(resumed, end, limits, binding)
            self.assertEqual(len(pins), 1)
            self.assertFalse(missing)
            self.assertIn("foreign package", errors[KEY + "#21", 1, 22])
            records = resumed.journal.attempts(u)
            self.assertEqual([r["scope"]["generation"] for r in records], [1, 1, 2, 2])
            self.assertEqual(len(_read(resumed, [21, 22])), 2)
            broken, neighbor = mid.split()
            with (
                patch.object(
                    resumed, "_child", side_effect=ValueError("child failure")
                ),
                self.assertRaisesRegex(ValueError, "child failure"),
            ):
                execute(resumed, broken, _limits())
            with self.assertRaisesRegex(ValueError, "unresolved attempt"):
                execute(
                    resumed,
                    replace(mid, batches=(batch(13, 13, generation=2),)),
                    _limits(),
                )
            execute(resumed, neighbor, _limits())
            self.assertEqual(len(_read(resumed, [15, 16])), 2)
            self.assertFalse(resumed.journal.path(u, 13).exists())
            print(json.dumps({"reference": before, "resident": after}), flush=True)

            cores = _cores()
            if len(cores) < 2:
                self.skipTest("two distinct physical cores required")
            shared = resident("parallel")
            root = shared.journal.base.parents[1]
            limits = _limits()
            layout = successor.development(
                {"a": cores[0], "b": cores[1]},
                memory_bytes=limits.memory,
                scratch_bytes=128 << 20,
                until_ns=limits.stop_ns,
            )
            t = time.time_ns()
            with successor.engines(
                layout, ("a", "b"), partial(_resident, root), _run
            ) as submit:
                x = submit(
                    {"a": (broken, limits, binding), "b": (neighbor, limits, binding)}
                )
                y = submit({"a": (end, limits, binding), "b": (p, limits, binding)})
            for wave in (x, y):
                self.assertLess(
                    max(v["started"] for v in wave.values()),
                    min(v["ended"] for v in wave.values()),
                )
                self.assertNotEqual(wave["a"]["pid"], wave["b"]["pid"])
            self.assertEqual(
                [v["pid"] for v in sorted(x.values(), key=lambda r: r["pid"])],
                sorted(v["pid"] for v in y.values()),
            )
            self.assertEqual(
                _read(shared, [15, 16, 21, 22]), _read(resumed, [15, 16, 21, 22])
            )
            self.assertEqual(_read(shared, [4, 5, 9, 10]), _read(old, [4, 5, 9, 10]))
            self.assertEqual(len(_read(shared, [13, 14])), 2)
            print(
                json.dumps(
                    {
                        "elapsed_with_startup_ns": time.time_ns() - t,
                        "peak_kib": max(
                            v["peak_kib"] for w in (x, y) for v in w.values()
                        ),
                        "child_count": sum(
                            len(v["committed"]) for w in (x, y) for v in w.values()
                        ),
                        "parallel_ns": [
                            max(v["ended"] for v in w.values())
                            - min(v["started"] for v in w.values())
                            for w in (x, y)
                        ],
                    }
                ),
                flush=True,
            )
