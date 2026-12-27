"""One generated return and a single authenticated native reader."""

import os
import socket
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aai.design import read_design
from aai.fleet import graph, transport
from aai.fleet.verification import Readback, _core
from aai.journal import Journal
from aai.recovery.host import _ENV


class RestrictedReadback(unittest.TestCase):
    def test_isolated_native(self):
        affinity = os.sched_getaffinity(0)
        cpus = list({_core(cpu): cpu for cpu in sorted(affinity)}.values())
        if len(cpus) < 2:
            self.skipTest("requires two physical cores")
        self.addCleanup(os.sched_setaffinity, 0, affinity)
        os.sched_setaffinity(0, {cpus[0]})
        self.enterContext(patch.dict(os.environ, _ENV))
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        j = Journal(root, "development", True)
        from hashlib import sha256
        from types import SimpleNamespace

        from aai.plan import plan

        task = next(
            t
            for t in graph.compile_plan(True).values()
            if t["family"] == "controls" and not t["parents"]
        )
        units = plan(read_design())
        unit = units[task["unit"]]
        group = task["groups"][0]
        (j.base / "immutable").mkdir()
        with j.writer(unit) as token:
            raw = token.encode()
            j.path(unit, group).write_bytes(j.sign(raw) + raw)
            j.active[token].append(group)

        def read(unit, cache, partial):
            raw = j.path(unit, group).read_bytes()
            self.assertEqual(raw[:32], j.sign(raw[32:]))
            return SimpleNamespace(
                pins={group: sha256(raw[32:]).hexdigest()},
                attempts={group: raw[32:].decode()},
            )

        reader = SimpleNamespace(units=units, read=read, journal=j)
        now = time.time_ns()
        g = {
            "namespace": "development",
            "token": "generated",
            "task": task,
            "stop": now + 10**10,
            "collect_until": now + 2 * 10**10,
        }
        wall = transport.verify_diagnostic
        _, expected, errors = wall(reader, task, {}, expected={})
        self.assertTrue(expected)
        self.assertFalse(errors)
        path = root / "writer"
        path.write_text("protected")
        with path.open() as fd:

            def restricted(*args, **kwargs):
                self.assertEqual(os.sched_getaffinity(0), {cpus[1]})
                with self.assertRaises(PermissionError):
                    socket.socket()
                with self.assertRaises(PermissionError):
                    path.read_bytes()
                with self.assertRaises(PermissionError):
                    (j.base / "immutable" / "unsanctioned").write_bytes(b"denied")
                with self.assertRaises(OSError):
                    os.read(fd.fileno(), 1)
                return wall(*args, **kwargs)

            with patch.object(transport, "verify_diagnostic", restricted):
                proc = Readback.start(cpus[1], 8 << 30, g, "pinned", reader, {}, {})
            if len(os.listdir("/proc/self/task")) > 1:
                self.assertIsNone(proc)
                self.skipTest("native thread pool is already active")
            self.assertIsNotNone(proc)
            self.addCleanup(proc.close)
            while (reply := proc.poll()) is None:
                time.sleep(0.01)
            self.assertEqual(reply, (expected, {}), proc.status)
            self.assertIsNone(
                Readback.start(cpus[0], 8 << 30, g, "pinned", reader, {}, {})
            )
            self.assertIsNone(Readback.start(cpus[1], 1, g, "pinned", reader, {}, {}))
            self.assertFalse((j.base / "immutable" / "unsanctioned").exists())
            with patch.object(
                transport, "verify_diagnostic", side_effect=RuntimeError("worker died")
            ):
                lost = Readback.start(cpus[1], 8 << 30, g, "pinned", reader, {}, {})
            self.addCleanup(lost.close)
            while (reply := lost.poll()) is None:
                time.sleep(0.01)
            self.assertIs(reply, False)
            self.assertEqual(os.waitstatus_to_exitcode(lost.status), 70)
            expired = Readback.start(cpus[1], 8 << 30, g, "pinned", reader, {}, {})
            self.addCleanup(expired.close)
            expired.until = time.time_ns()
            self.assertIs(expired.poll(), False)
            self.assertEqual(expired.fd, -1)
            print("Isolated readback matched", len(expected), "group on CPU", cpus[1])
