"""Reconstruction commitments are scoped inputs to a new independent read."""

import json
import os
import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aai import admission
from aai.design import read_design
from aai.fleet import graph, verification
from aai.fleet.readback_cache import Replay, _identity
from aai.journal import Journal, encode
from aai.lineage import digest
from aai.recovery.host import _ENV
from aai.worker import Worker


class Reconstruction(unittest.TestCase):
    def test_scoped_ancestor_and_bounded_index(self):
        meta = {
            "task": {"unit": "x"},
            "standing": "s",
            "namespace": "development",
            "admission": "a",
            "version": "v",
            "projection": "p",
            "parent_scope": "g",
            "parents": {"y": "left"},
            "original": {"y": "old"},
            "records": {"y": "legacy"},
            "files": {"immutable/a": "seed", "other/0.group": "parent"},
            "histories": {"continuation": "bridge", "y": "history"},
        }
        pin = _identity("release", meta)
        self.assertNotEqual(pin, _identity("next", meta))
        for field in ("version", "projection", "parent_scope", "admission", "standing"):
            self.assertNotEqual(pin, _identity("release", meta | {field: "different"}))
        for field in ("parents", "original", "records", "files", "histories"):
            for key in meta[field]:
                changed = meta | {field: meta[field] | {key: "different"}}
                self.assertNotEqual(pin, _identity("release", changed))
        replay = Replay("release", 2**20)
        for i in range(129):
            replay._put(i, pin, payload=i)
        self.assertLessEqual(replay.retained, replay.limit)
        self.assertIsNone(replay._take(0, pin))
        self.assertIsNone(replay._take(128, "different"))
        large = Replay("release", 8 << 30)
        for i in range(257):
            large._put(i, pin, payload=i)
        self.assertEqual(len(large.index), 256)
        self.assertIsNone(large._take(0, pin))
        self.assertEqual(large._take(1, pin)["payload"], 1)
        key = next(iter(replay.index))
        replay.index[key] += b" "
        with self.assertRaisesRegex(ValueError, "corrupt readback"):
            replay._take(key, pin)

    def test_independent_restart_and_mutation(self):
        self.enterContext(patch.dict(os.environ, _ENV))
        root = Path(self.enterContext(TemporaryDirectory()))
        j = Journal(root, "development", create=True)
        worker = Worker(read_design(), admission.generated("M1", "collegemsg"), j)
        task = next(
            t for t in graph.compile_plan(True).values() if t["family"] == "controls"
        )
        unit = worker.units[task["unit"]]
        c = SimpleNamespace(journal=j, units=worker.units)
        blocks = {}

        def add(data):
            pin = sha256(data).hexdigest()
            blocks[pin] = data
            return pin

        def snapshot(generation, previous=None):
            meta = {
                "task": task,
                "generation": generation,
                "standing": digest("placement"),
                "prior": previous,
                "scope": digest(generation),
                "token": str(generation),
                "accepted_prefix": generation - 1,
                "parent_scope": digest([]),
                "version": worker.version,
                "admission": worker.case.key,
                "namespace": j.namespace,
                "projection": add(verification._physical_projection(worker)),
                "original": {},
                "records": {},
                "parents": {},
                "rejected": {},
            }
            stamps, history = verification._dependencies(c, meta)
            files = verification._copy(c, stamps)
            meta["files"] = {k: add(v) for k, v in files.items()}
            meta["histories"] = {k: add(v) for k, v in history.items()}
            return meta

        replay = Replay("release", 2**26)
        worker.execute(unit, limit=1)
        first = snapshot(1)
        replay.verify(first, blocks)
        committed = replay.index.copy()
        worker.execute(unit, limit=2)
        second = snapshot(2, "1")
        result, failed, metrics = replay.verify(second, blocks)
        self.assertEqual(metrics["prefix_groups"], 1)
        self.assertFalse(failed)
        cold = Replay("release", 2**26)
        self.assertEqual(cold.verify(second, blocks)[:2], (result, failed))

        # A gap, stale grant or changed historical operand loses the shortcut.
        history = json.loads(blocks[second["histories"][unit.key]])
        history[0]["time_ns"] += 1
        for changes in (
            {"prior": None},
            {"generation": 3},
            {"histories": {unit.key: add(encode(history))}},
        ):
            replay.index = committed.copy()
            output, failed, metrics = replay.verify(second | changes, blocks)
            self.assertEqual(metrics["prefix_groups"], 0)
            self.assertEqual(output, result)
            self.assertFalse(failed)

        # The changed wire object has a valid content address. Neither a changed
        # prefix nor a changed suffix may inherit acceptance from the first read.
        paths = [f"{digest(unit.key)}/{g}.group" for g in task["groups"][:2]]
        for source, target in (paths, paths[::-1]):
            replay.index = committed.copy()
            files = second["files"]
            changed = second | {"files": files | {target: files[source]}}
            with self.assertRaises(ValueError):
                replay.verify(changed, blocks)
            self.assertFalse(replay.index)
