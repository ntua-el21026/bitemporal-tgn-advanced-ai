"""Small CPU comparisons with a direct service and independent incidence scans."""

import os
import resource
import unittest
from collections import Counter
from contextlib import ExitStack, nullcontext
from dataclasses import replace
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch

import torch

from aai import operators
from aai.admission import generated
from aai.design import require
from aai.journal import atomic, encode, private_dir
from aai.lineage import digest
from aai.operators import Frozen, access, live
from aai.recovery import service
from aai.recovery.policies import effective, prefix
from aai.recovery.workload import build


def _save(name, data):
    if path := os.environ.get("AAI_WORK_REVIEW"):
        folder = private_dir(Path(path))
        atomic(folder / (name + ".json"), encode(data), new=True)


def _direct_rows(score):
    # Reproduce the original three checks inside the single-owner service
    # bracket. The cold reconstruction supplies the separate scoring oracle.
    def rows(owner, queries):
        pin = owner.identity()
        result = score(owner, queries)
        require(pin == owner.identity() == owner.identity(), "direct service")
        return result

    return rows


def _direct_ledger(owner, w, positions):
    ids = list(owner.events)[len(w.case.op.events) :]
    require(
        digest([effective(owner.events[i]) for i in ids])
        == prefix(w.events, positions),
        "direct suffix",
    )


def measure(w, role):
    counts, elapsed = Counter(), Counter()
    direct = role == "direct"

    def timed(name, fn):
        def measured(*args, **kwargs):
            counts[name] += 1
            if name == "history":
                counts["warm_entries"] += len(w.case.op.events)
                counts["all_entries"] += len(args[0].events)
            t = perf_counter_ns()
            try:
                return fn(*args, **kwargs)
            finally:
                elapsed[name] += perf_counter_ns() - t

        return measured

    model = w.case.model
    kind, check = live._ROUTES[model]
    capture = {}
    with ExitStack() as stack:
        if direct:
            stack.enter_context(
                patch.object(live, "session", lambda *a, **k: nullcontext())
            )
            stack.enter_context(
                patch.object(service, "_score_rows", _direct_rows(service._score_rows))
            )
            stack.enter_context(patch.object(service, "_ledger", _direct_ledger))
        route = timed("loader" if model == "M1" else "role_banks", check)
        stack.enter_context(patch.dict(live._ROUTES, {model: (kind, route)}))
        original = live.witness
        for module in (operators, live):
            stack.enter_context(
                patch.object(module, "witness", timed("witness", original))
            )
        stack.enter_context(
            patch.object(live, "_live_history", timed("history", live._live_history))
        )
        for method in ("step", "score", "fork"):
            stack.enter_context(
                patch.object(Frozen, method, timed(method, getattr(Frozen, method)))
            )
        start = perf_counter_ns()
        if role == "cold":
            result = service.reference(w)
        else:
            result = service.run(
                w,
                "A",
                0,
                audit=role == "audit",
                started=lambda: capture.update(start=perf_counter_ns()),
                finished=lambda: capture.update(stop=perf_counter_ns()),
            )
        total = perf_counter_ns() - start
    return result, {
        "elapsed_ns": total,
        "service_ns": capture["stop"] - capture["start"] if capture else None,
        "inclusive_ns": elapsed,
        "calls": counts,
        "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "output_bytes": len(encode(result)),
        "result": digest(result),
        "network_bytes": 0,
        "retained_on_disk": 0,
    }


class Work(unittest.TestCase):
    def compare(self, model, dataset, schedule):
        case = generated(model, dataset, role="recovery")
        w = build(case, schedule)
        results = {}
        evidence = {
            "groups": len(w.groups),
            "queries": sum(len(g.queries) for g in w.groups),
        }
        for role in ("direct", "measured", "cold", "audit"):
            results[role], evidence[role] = measure(w, role)
        self.assertEqual(digest(results["direct"]), digest(results["measured"]))
        service.verify(
            w, "A", 0, results["measured"], results["audit"], results["cold"]
        )
        direct, measured = (evidence[k]["calls"] for k in ("direct", "measured"))
        self.assertEqual(direct["witness"] - measured["witness"], 3 * len(w.groups))
        self.assertEqual(direct["step"], measured["step"])
        _save(model, evidence)
        child = case.op.fork()
        with live.session(child.op, None, warm=True, fork=True, recovery=True):
            initial = child.identity()
            key = next(iter(child.events))
            old = child.events[key]
            child.events._by_id[key] = replace(old, available=old.available + 1)
            self.assertNotEqual(initial, child.identity())
            child.events._by_id[key] = old
            with torch.random.fork_rng(devices=[]):
                torch.rand(1)
                with self.assertRaisesRegex(ValueError, "random"):
                    child.identity()
            self.assertEqual(initial, child.identity())
            if model == "M1":
                loader = child.op.loader.e_id
                slot = loader[old.src, 0].item()
                loader[old.src, 0] = -1
                with self.assertRaisesRegex(ValueError, "active neighbor"):
                    child.identity()
                loader[old.src, 0] = slot
                child.op.memory.msg_s_store[old.src][3].add_(1)
                with self.assertRaisesRegex(ValueError, "pending role"):
                    child.identity()

    def test_graph(self):
        self.compare("M1", "collegemsg", "R02")

    def test_role_banks(self):
        self.compare("M2", "mooc", "R06")

    def test_incidence(self):
        data = {}
        for model in ("M1", "M2", "M3", "M4", "M5"):
            bipartite = model == "M2"
            items = tuple(range(4, 8) if bipartite else range(8))
            owner = operators.generated(
                model, "mooc" if bipartite else "collegemsg", 27611, 8, items
            )
            rows = {}
            feature = (0.0,) * owner.op.width
            for i, (src, dst) in enumerate(
                ((1, 5), (2, 5), (1, 4) if bipartite else (5, 5)), 1
            ):
                owner.step(operators.Event(i, src, dst, i, i, feature))
            event = operators.Event(4, 3 if bipartite else 5, 5, 4, 4, feature)
            before = owner.identity()

            def standalone(self, owners):
                self.identity()
                return access.components(self.op, owners)

            for name in ("direct", "fused"):
                op = owner.fork()
                comparison = (
                    patch.object(Frozen, "_traced_components", standalone)
                    if name == "direct"
                    else nullcontext()
                )
                with comparison:
                    start = perf_counter_ns()
                    words = op.step(event, trace=True)
                    duration = perf_counter_ns() - start
                rows[name] = {
                    "elapsed_ns": duration,
                    "trace": digest(words),
                    "live": op.identity(),
                    "output_bytes": len(encode(words)),
                    "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    "network_bytes": 0,
                    "retained_on_disk": 0,
                }
            self.assertEqual(owner.identity(), before)
            for key in ("trace", "live"):
                self.assertEqual(rows["direct"][key], rows["fused"][key])
            if not bipartite:
                self.assertEqual(words["after"]["5"]["incidence"], [1, 2, 3, 3, 4, 4])
            data[model] = rows
        _save("incidence", data)
