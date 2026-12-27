"""A restored primary history and the actual summed package reservation."""

import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.fleet import capacity_v2, graph, history, packages


class Decisions(unittest.TestCase):
    def test_restore(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "decision.sqlite"
            with closing(sqlite3.connect(path)) as db:
                db.executescript(history.SCHEMA)
                log = history.Decisions(db, b"example", "trial")
                records = [
                    (str(i), b"rejected\x00" + bytes([i]) + b"\xff" * 300)
                    for i in range(10)
                ]
                with db:
                    db.execute("begin immediate")
                    pins = [log.append(*item) for item in records]
                head = log.head()
                db.execute("begin immediate")
                log.append("new", b"uncommitted")
                db.rollback()
                self.assertEqual(log.read("5", pins[5]), records[5][1])
                with closing(sqlite3.connect(Path(tmp) / "independent.sqlite")) as copy:
                    db.backup(copy)
                db.execute("delete from history where height=3")
                with self.assertRaises(ValueError):
                    list(log.restore(head))
                with self.assertRaises(ValueError):
                    log.read("5", pins[5])
            child = """
import sys,sqlite3
from aai.fleet.history import Decisions
db=sqlite3.connect(sys.argv[1]+'?mode=ro',uri=True)
for label,raw in Decisions(db,b'example','trial').restore((10,bytes.fromhex(sys.argv[2]))):
    sys.stdout.buffer.write(label.encode()+raw)
"""
            recovered = subprocess.check_output(
                [
                    sys.executable,
                    "-B",
                    "-c",
                    child,
                    (Path(tmp) / "independent.sqlite").as_uri(),
                    head[1].hex(),
                ],
                env=os.environ,
            )
            self.assertEqual(recovered, b"".join(k.encode() + v for k, v in records))

    def test_joint_capacity(self):
        tasks = graph.compile_plan()
        t = next(t for t in tasks.values() if t["family"] == "isolated")
        queries = dict.fromkeys(t["groups"], 1)
        (package,) = packages.partition(tasks, {t["key"]: 1}, queries)
        left, right, *_ = package.split()
        unit = 1 << 16
        limits = packages.Limits(30, 40, 50, 5, 1, 100, 10, unit, 4096, unit, 10)
        value = {"retained": unit, "temporary": unit}
        volume = {"controller": value}
        slot = {
            "boot": "worker",
            "members": {t["member"]: "build"},
            "runtime": "build",
            "held": False,
            "until_ns": 60,
            "memory": 100,
            "scratch": unit * 2,
            "envelopes": {
                t["profile"]: {
                    "worker": value,
                    "controller": value,
                    "scratch": unit * 2,
                }
            },
        }
        layout = {
            "slots": {"a": slot, "b": slot},
            "verification": {"retained_bytes": unit, "temporary_bytes": unit},
            "until_ns": 60,
        }
        # Controller = baseline + protected + old + live + closure + reader + two grants.
        bound = {"initial": unit, "protected": unit, "limit": 13 * unit}
        caps = {"worker": bound.copy(), "controller": bound}

        def reserve(other):
            return capacity_v2.peak(
                layout,
                {"a": (left, limits), "b": (other, limits)},
                caps,
                {"controller": unit},
                [volume],
                [volume],
                queries,
                tasks=tasks,
            )

        self.assertEqual(reserve(right)["controller"]["peak"], 13 * unit)
        with self.assertRaisesRegex(ValueError, "overlapping"):
            reserve(left)
        from dataclasses import replace

        with self.assertRaisesRegex(ValueError, "packet bounds"):
            capacity_v2.peak(
                layout,
                {"a": (left, replace(limits, packet=unit))},
                caps,
                {},
                [],
                [],
                queries,
                tasks=tasks,
            )
        bound["limit"] -= 1
        with self.assertRaisesRegex(ValueError, "peak"):
            reserve(right)
