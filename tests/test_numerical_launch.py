"""A matched build does not make two numerical launch profiles interchangeable."""

import os
import subprocess
import sys
import time
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from aai.design import read_design
from aai.fleet import numerics, resident, transport, verification
from aai.journal import encode
from aai.recovery import host
from aai.sealed import Projection
from aai.worker import Worker


class Launch(unittest.TestCase):
    def test_initial_environment_and_grants(self):
        members = {numerics.COMPATIBLE: "cpu-build"}
        spec = numerics.profile(members, "1" * 64)
        slot = {
            "host_id": "host",
            "role": "cpu",
            "members": members,
            "runtime": "cpu-build",
            "launch": spec,
            "root": "/isolated/lane",
            "boot": host._boot(),
            "cpu": min(os.sched_getaffinity(0)),
            "core": "0/0",
            "until_ns": time.time_ns() + 30_000_000_000,
        }
        lanes = {
            "code": "v",
            "namespace": "production",
            "slots": {"lane": slot},
            "standing": "proof",
        }
        pin = numerics.identity("lane", slot)
        source = f"""
import os
from pathlib import Path
from unittest.mock import patch
from aai.fleet import __main__, agent, numerics
os.sched_setaffinity(0, {{{slot["cpu"]}}})
os.environ.pop("MKL_ENABLE_INSTRUCTIONS", None)
with patch.object(Path, 'exists', return_value=True), patch('aai.fleet.budget.approved', return_value={lanes!r}), patch('aai.scan.qualification',return_value={"1" * 64!r}):
    assert numerics.startup(Path({slot["root"]!r}), 'v')[0] == {pin!r}
"""
        env = {k: os.environ[k] for k in ("PATH", "PYTHONPATH") if k in os.environ}
        env["PYTHONPATH"] = str(Path(numerics.__file__).resolve().parents[2])
        env.update(host._ENV | spec["environment"])
        subprocess.run([sys.executable, "-c", source], env=env, check=True)
        invalid = subprocess.run(
            [sys.executable, "-c", source],
            env=env | {"MKL_ENABLE_INSTRUCTIONS": "AVX2"},
            capture_output=True,
            check=False,
        )
        self.assertIn(b"numerical launch environment", invalid.stderr)
        self.assertNotEqual(invalid.returncode, 0)
        with self.assertRaises(ValueError):
            numerics.profile([*members, "wikipedia/M2/27614"], "1" * 64)
        g = {
            "standing": "proof",
            "launch": pin,
            "boot": slot["boot"],
            "cpu": slot["cpu"],
            "runtime": slot["runtime"],
            "task": {"member": numerics.COMPATIBLE},
        }
        with (
            patch.dict(os.environ, env, clear=True),
            patch("os.sched_getaffinity", return_value={slot["cpu"]}),
        ):
            numerics.grant((pin, slot), g)
            for bad in [
                {"launch": "another"},
                {"task": {"member": "wikipedia/M2/27614"}},
            ]:
                with self.assertRaises(ValueError):
                    numerics.grant((pin, slot), g | bad)
            with self.assertRaises(ValueError):
                numerics.grant(None, g)
            os.environ["MKL_CBWR"] = "AVX2"
            with self.assertRaises(ValueError):
                numerics.grant((pin, slot), g)

    def test_decoder_is_model_free(self):
        key = "a" * 64
        raw = encode([key, "wikipedia", "M2", 27615, [1], 2, [], [], []])
        projection = sha256(raw).hexdigest()
        w = object.__new__(Worker)
        w.study = read_design()
        meta = {
            "projection": projection,
            "admission": key,
            "namespace": "production",
            "task": {"member": numerics.COMPATIBLE},
            "histories": {},
            "files": {},
            "original": {},
            "version": w.version,
        }
        reader = verification._decoder(meta, {projection: raw})
        self.assertIs(type(reader.case), Projection)
        self.assertFalse(hasattr(reader.case, "model_state"))
        with self.assertRaises(PermissionError):
            reader.execute(None)
        with self.assertRaises(ValueError):
            verification._decoder(
                meta | {"task": {"member": "wikipedia/M2/27614"}}, {projection: raw}
            )
        reader.case = object()
        with self.assertRaisesRegex(ValueError, "model-free"):
            transport.verify_diagnostic(reader, meta["task"], {})

    def test_resident_ownership(self):
        for width in (2, 4):
            package = None
            for i in range(width):
                grant = {
                    "standing": "s",
                    "decision": "s",
                    "lane": "d",
                    "boot": "b",
                    "runtime": "r",
                    "admission": "a",
                    "generation": 1,
                    "launch": "pin",
                    "resident_width": width,
                    "task": {
                        "key": str(i),
                        "family": "isolated",
                        "unit": "u",
                        "parents": ["p"],
                        "profile": "p",
                        "groups": [i],
                    },
                }
                package = resident.Package.next(package, grant)
                self.assertEqual(len(package.ids), i + 1)
                other = resident.Package.next(
                    package,
                    grant
                    | {
                        "launch": "new",
                        "task": grant["task"] | {"groups": [99], "key": "z"},
                    },
                )
                self.assertIsNot(other, package)
            self.assertIsNot(resident.Package.next(package, grant), package)
