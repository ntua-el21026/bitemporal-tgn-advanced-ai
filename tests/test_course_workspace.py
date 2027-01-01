"""Small host-selection and relocation checks. No network or research data."""

import contextlib
import copy
import hashlib
import os
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import course_rebuild as rebuild
import course_run as course


class CourseWorkspace(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.root = self.base / "checkout"
        for name in ("src/aai", "design", "results/n01", "results/n02", "notebooks"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        self.enterContext(contextlib.chdir(self.root))
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "NTUA_EXECUTION": "remote",
                    "NTUA_EXECUTION_HOST": socket.gethostname(),
                    "NTUA_WORKSPACE": str(self.base),
                },
                clear=True,
            )
        )
        self.enterContext(patch("platform.system", return_value="Linux"))
        self.enterContext(patch("platform.release", return_value="6.8.0-generic"))
        self.store = self.base / course.STREAMS
        self.private = self.base / course.COURSE

    def command(self, *args):
        return course.build(self.root, course.parse(args))

    def test_denial_precedes_writes(self):
        for env in (
            {"NTUA_EXECUTION": "local"},
            {"NTUA_EXECUTION_HOST": "wrong-host"},
            {"NTUA_WORKSPACE": ".."},
            {"NTUA_WORKSPACE": str(self.root)},
            {"WSL_DISTRO_NAME": "test"},
            {"PYTHONOPTIMIZE": "1"},
        ):
            with (
                self.subTest(env=env),
                patch.dict(os.environ, env),
                self.assertRaises(ValueError),
            ):
                self.command("report", "--only", "01")
        with (
            patch("platform.release", return_value="6.1-microsoft-standard"),
            self.assertRaises(ValueError),
        ):
            self.command("report", "--only", "01")
        self.assertFalse(self.private.exists())

    def test_review_is_private_and_never_reused(self):
        self.assertEqual(self.command("check"), [])
        self.assertFalse(self.private.exists())
        commands = [self.command("report", "--only", "01") for _ in range(2)]
        self.assertNotEqual(*commands)
        for command in commands:
            folder = Path(command[command.index("--review") + 1])
            self.assertEqual(folder.parent, self.private / "review")
            self.assertEqual(folder.stat().st_mode & 0o077, 0)
            self.assertEqual(command[-2:], ["--only", "01"])

    def test_symlink_and_permissions(self):
        self.private.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.command("report", "--only", "01")
        self.private.unlink()
        self.private.mkdir()
        self.private.chmod(0o755)
        with self.assertRaises(ValueError):
            self.command("report", "--only", "01")

    def test_bounded_inputs_and_fresh_outputs(self):
        (self.store / "records").mkdir(parents=True)
        (self.store / "link").symlink_to(self.root)
        for directory in ("..", "link", str(self.root), "absent"):
            with (
                self.subTest(directory=directory),
                self.assertRaises((ValueError, OSError)),
            ):
                self.command("sources", "--freeze", directory)
        self.assertFalse(self.private.exists())
        args = ["sources", "--freeze", "records"]
        self.assertIn(self.store / "records", self.command(*args))
        with self.assertRaises(FileExistsError):
            self.command(*args)
        read = ["evidence", "--freeze", "records", "--custody", "records"]
        self.assertNotIn("--output", self.command(*read))
        self.assertFalse((self.private / "evidence").exists())
        self.assertIn(self.private / "evidence", self.command(*read, "--export"))
        with self.assertRaises(FileExistsError):
            self.command(*read, "--export")

    def test_projection_comparison_preserves_scientific_evidence(self):
        old = {
            "identity": {
                "database": ["/old/f.sqlite", 12, 4, 5, 6],
                "freeze": "/old/f",
                "manifest": "pin",
            },
            "tables": [1, 2],
        }
        new = copy.deepcopy(old)
        new["identity"].update(database=["/new/f.sqlite", 12, 9, 8, 7], freeze="/new/f")
        self.assertEqual(rebuild.scientific(old), rebuild.scientific(new))
        new["identity"]["database"][1] = 15
        self.assertNotEqual(rebuild.scientific(old), rebuild.scientific(new))
        new["identity"]["database"][1] = 12
        new["tables"].reverse()
        self.assertNotEqual(rebuild.scientific(old), rebuild.scientific(new))
        self.assertEqual(old["identity"]["freeze"], "/old/f")

    def test_old_paths_never_opened_and_payload_rechecked(self):
        self.store.mkdir()
        path = self.store / "object"
        path.write_bytes(b"abc")
        key = hashlib.sha256(b"abc").hexdigest()
        old = {
            "observation": {"seed": 12},
            "s0_target": "pin",
            "sources": {},
            "parents": {},
            "failures": [],
            "files": {
                "stage": {
                    "item": {"key": key, "bytes": 3, "paths": ["/historical/object"]}
                }
            },
        }
        new = copy.deepcopy(old)
        item = new["files"]["stage"]["item"]
        item["paths"] = [str(path)]
        self.assertEqual(rebuild.verify_member(old, new, self.store), 1)
        new["observation"]["seed"] = 99
        with self.assertRaises(ValueError):
            rebuild.verify_member(old, new, self.store)
        new["observation"]["seed"] = 12
        link = self.store / "alias"
        link.symlink_to(path)
        with self.assertRaises(ValueError):
            rebuild.verify(link, self.store, 3, key)
        path.write_bytes(b"abd")
        with self.assertRaises(ValueError):
            rebuild.verify_member(old, new, self.store)
        item["paths"] = []
        with self.assertRaises(ValueError):
            rebuild.verify_member(old, new, self.store)
