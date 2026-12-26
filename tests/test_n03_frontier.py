"""One real generated CPU trajectory tests resumption and sibling failure isolation."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from aai.admission import generated
from aai.design import read_design
from aai.journal import Journal
from aai.publication import frontier
from aai.worker import Worker


class Frontier(unittest.TestCase):
    def test_interruption_acknowledgment_and_children(self):
        study = read_design()
        with TemporaryDirectory() as work:
            j = Journal(Path(work), "development", True)
            w = Worker(study, generated("M1", "collegemsg"), j)
            u = w.units["collegemsg/M1/27611:controls:tie_only:7611:-"]
            child = next(
                x
                for x in w.units.values()
                if x.family == "isolated" and x.parents == (u.key,)
            )
            calendar = w.frame(u).positions

            def scan():
                return frontier(w, [child.key], batch=3)

            save = j.save

            def stop(*args, **kwargs):
                save(*args, **kwargs)
                raise KeyboardInterrupt

            with (
                patch.object(j, "save", side_effect=stop),
                self.assertRaises(KeyboardInterrupt),
            ):
                w.execute(u)
            prefix = scan()
            self.assertEqual(prefix["status"][u.key]["disposition"], "partial")
            self.assertEqual(
                [(r["key"], r["groups"]) for r in prefix["ready"]],
                [(u.key, list(calendar[1:]))],
            )
            first = j.path(u, calendar[0]).read_bytes()
            self.assertEqual(w.execute(u), len(calendar))
            # Model a process lost immediately after the final durable group.
            path = j.folder(u) / "attempts.jsonl"
            lines = path.read_bytes().splitlines(keepends=True)
            path.write_bytes(b"".join(lines[:-1]))
            unlocked = scan()
            self.assertEqual(j.path(u, calendar[0]).read_bytes(), first)
            self.assertEqual(unlocked["status"][u.key]["verified"], len(calendar))
            self.assertEqual({r["key"] for r in unlocked["ready"]}, {child.key})
            a, b, c = unlocked["ready"][0]["groups"]
            w.execute(child, [a, b])
            j.path(child, a).write_bytes(j.path(child, b).read_bytes())
            with self.assertRaises(RuntimeError), j.writer(child, c):
                raise RuntimeError("intrinsic failure")
            result = scan()
            self.assertEqual(len(result["withheld"]), 2)
            self.assertEqual(result["status"][child.key]["verified"], 1)
            available = {i for row in result["ready"] for i in row["groups"]}
            self.assertEqual(available, set(w.frame(child).positions) - {a, b, c})
            with self.assertRaisesRegex(ValueError, "failed attempt"):
                w.execute(child, [c])
            j.path(u, calendar[1]).write_bytes(first)
            damaged = scan()
            self.assertIn(u.key, damaged["withheld"])
            self.assertFalse(damaged["ready"])
