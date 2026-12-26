"""Small development-only probes for ownership, requalification, and cutoff."""

import os
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from aai.fleet import transport
from aai.lineage import digest
from aai.recovery import commands, gates, host
from aai.recovery.store import Store


class Guards(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.other = self.root / "other"
        self.other.mkdir(mode=0o700)

    def test_cross_root_and_health(self):
        cpu = min(os.sched_getaffinity(0))
        owner = Store(self.root, "development", create=True)
        other = Store(self.other, "development", create=True)
        key = gates.qualify(owner, (cpu,), "M1")
        q = gates.qualification(owner, "M1", key)
        with (
            host.shared(self.other),
            self.assertRaises(BlockingIOError),
            host.reserve(self.root, q),
        ):
            self.fail("reserved while transfer was active")
        with host.reserve(self.root, q) as block:
            with self.assertRaises(BlockingIOError), host.shared(self.other):
                self.fail("independent root entered reservation")
            run = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-c",
                    (
                        "from aai.recovery.host import shared\nfrom pathlib import Path\n"
                        "import sys\ntry:\n with shared(Path(sys.argv[1])): sys.exit(1)\n"
                        "except BlockingIOError: sys.exit(0)"
                    ),
                    str(self.other),
                ],
                timeout=4,
                check=False,
            )
            self.assertEqual(run.returncode, 0)
            idle = block.preflight()
            self.assertEqual(
                idle["health"], host.idle_health(q, idle["before"], idle["after"])
            )
            before, after = block.pre(), block.post()
            self.assertIn("foreign_ticks", after["observed"])
            self.assertTrue(block.check(before, after)["valid"])
            competing = block.check(
                before | {"outside_us": 50}, after | {"outside_us": 51}
            )
            self.assertFalse(competing["valid"])
            self.assertIn("transient_cpu", competing["reasons"])

        second = gates.qualify(owner, (cpu,), "M1")
        self.assertNotEqual(second, key)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            gates.qualification(owner, "M1", None)
        case = SimpleNamespace(
            model="M1", key="dev", decision={"runtime": {"dev": True}}
        )
        manifest = {"clock": None}
        seals = []
        for stratum in (key, second):
            row = gates.qualification(owner, "M1", stratum)
            role = "qualifications/" + stratum
            transport.tree(owner, other, role)
            rebound = gates.qualification(other, "M1", stratum)
            self.assertNotEqual(row["signature"], rebound["signature"])
            self.assertEqual(gates._identity(row), gates._identity(rebound))
            scope = {
                "model": case.model,
                "case": case.key,
                "preparation": digest(manifest),
                "version": owner.version,
                "branch": owner.branch,
                "namespace": "development",
                "clock": None,
                "host": row["context"]["boot"],
                "qualification": gates._identity(row),
                "runtime": digest(case.decision["runtime"]),
                "stratum": stratum,
                "assessment": None,
            }
            record = {"scope": scope, "at": time.time_ns(), "decision": None}
            seal = digest(record)
            owner.put("releases/" + seal, record)
            transport.tree(owner, other, "releases/" + seal)
            seals.append((seal, stratum))
        for seal, stratum in seals:
            checked, old = gates.check(other, case, manifest, release=seal)
            self.assertEqual((checked["stratum"], old), (stratum, seal))

    def test_unclosed_retained_without_resume(self):
        store = Store(self.root, "development", create=True)
        key = "R08/1"
        path = f"attempts/{key}/0"
        begin = {"order": [s.key for s in commands.batches()[key]]}
        store.put(path + "/begin", begin)
        store.put(path + "/1/ticket", {"slot": begin["order"][0]})
        note = commands.reconcile(store, key)
        self.assertFalse(note["eligible"])
        self.assertEqual(note["retained"][0][:2], [1, "ticket"])
        self.assertEqual(commands.reconcile(store, key), note)
        self.assertFalse(
            commands._run(
                store, key, commands.batches()[key], (None, 1, None, None), None
            )
        )
        self.assertFalse(store.has(path + "/end"))
        self.assertEqual(commands._locations(store, key), [path])

    def test_watchdog_stops_session(self):
        script = (
            "import subprocess,sys,time\n"
            "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(8)'])\n"
            "print(p.pid,flush=True)\n"
            "time.sleep(8)"
        )
        start = time.time_ns()
        cutoff = host.cutoff(
            {
                "namespace": "development",
                "deadline_ns": start + 2_000_000_000,
                "reserve_ns": 1_500_000_000,
            }
        )
        with subprocess.Popen(
            [sys.executable, "-B", "-c", script],
            start_new_session=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as process:
            out, err, expired = host._wait(process, b"", cutoff)
            self.assertTrue(expired)
            self.assertLess(process.returncode, 0)
            self.assertEqual(err, b"")
            self.assertLess(time.time_ns() - start, 2_000_000_000)
            child = Path("/proc") / str(int(out)) / "stat"
            try:
                self.assertEqual(child.read_text().rsplit(")", 1)[1].split()[0], "Z")
            except (FileNotFoundError, ProcessLookupError):
                pass
