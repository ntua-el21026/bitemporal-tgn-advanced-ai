"""Tiny, offline checks for the shared remote storage contract."""

import io
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import academic_broker as broker
import academic_storage as storage
import academic_vault as vault


class StorageTests(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root = Path(t.name).resolve()
        self.data = b"research"
        self.row = {
            "path": "research/stream",
            "size": len(self.data),
            "sha256": vault.sha(self.data),
            "chunks": [[{"id": "block"}, 0, len(self.data)]],
        }
        self.doc = {
            "schema": 1,
            "expires": time.time() + 180,
            "entries": [self.row],
            "grants": {"block": {}},
        }

    def stage(self):
        return storage.restore(self.root, self.doc, ["research"], 2**25, 0)

    def test_denies_implicit_laptop(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            storage.workspace()

    def test_denies_wsl_and_wrong_host(self):
        for kernel, host in [
            ("microsoft-standard-WSL2", socket.gethostname()),
            ("native", "invalid-host.invalid"),
        ]:
            with (
                patch.dict(
                    os.environ,
                    {
                        "NTUA_EXECUTION": "remote",
                        "NTUA_EXECUTION_HOST": host,
                        "NTUA_WORKSPACE": str(self.root),
                    },
                    clear=True,
                ),
                patch.object(storage.platform, "release", return_value=kernel),
                self.assertRaises(ValueError),
            ):
                storage.workspace()

    def test_paths(self):
        for name in [
            "../bad",
            "/tmp/a",
            "data/../../x",
            "a/.git/x",
            "a//b",
            "./file",
            "x\\y",
            "",
        ]:
            with self.assertRaises(ValueError):
                storage.relative(name)

    def test_no_alias(self):
        (self.root / "research").symlink_to(self.root)
        with self.assertRaises(ValueError):
            self.stage()

    def test_expiry_selection_capacity(self):
        for sel, expiry, budget in [
            ("other", 360, 2**25),
            ("research", -5, 2**25),
            ("research", 360, 1),
        ]:
            self.doc["expires"] = time.time() + expiry
            with self.assertRaises(ValueError):
                storage.restore(self.root, self.doc, [sel], budget, 0)

    def test_no_partial_on_corruption(self):
        with (
            patch.object(storage, "fetch", return_value=b"corrupt!"),
            self.assertRaises(ValueError),
        ):
            self.stage()
        self.assertEqual(list((self.root / "research").iterdir()), [])

    def test_reuse_requires_hash(self):
        with patch.object(storage, "fetch", return_value=self.data) as fetch:
            self.assertEqual(self.stage()["materialized"], len(self.data))
            self.assertEqual(self.stage()["reused"], len(self.data))
            fetch.assert_called_once()
            file = self.root / self.row["path"]
            file.chmod(0o600)
            file.write_bytes(b"changed!")
            with self.assertRaises(ValueError):
                self.stage()

    def test_multipart_and_symlink_accounting(self):
        f = self.root / "model.pt"
        f.write_bytes(self.data)
        (self.root / "copy").hardlink_to(f)
        (self.root / "loop").symlink_to(self.root)
        (self.root / ".venv").mkdir()
        info = storage.scan([self.root, f])
        self.assertEqual(
            (info["regular"], info["suspect_files"], info["environment_dirs"]),
            (1, 1, 1),
        )

    def test_version_binding_before_network(self):
        with self.assertRaises(ValueError):
            storage.fetch(
                {"version": "registered"},
                {
                    "url": "https://invalid.invalid/block?versionId=other",
                    "name": "block",
                },
            )

    def test_staged_payload(self):
        path = Path(storage.__file__)
        for cmd in (["init", "-q"], ["add", "model.pt"]):
            (self.root / "model.pt").write_bytes(self.data)
            subprocess.run(["git", *cmd], cwd=self.root, check=True)
        result = subprocess.run(
            [sys.executable, "-IB", str(path), "staged"],
            cwd=self.root,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 2)

    def test_hardlink_key(self):
        f = self.root / "sample"
        f.write_bytes(b"x" * 32)
        f.chmod(0o600)
        (self.root / "link").hardlink_to(f)
        with self.assertRaises(ValueError):
            vault.secret(f)

    def test_missing_and_conflicting_revisions(self):
        with (
            patch.object(vault, "directory", return_value=[]),
            patch.object(
                vault, "members", return_value=[self.row, {**self.row, "size": 88}]
            ),
        ):
            for name in ("absent", "research"):
                with self.assertRaises(ValueError):
                    broker.selection(None, {}, [name])

    def test_reject_unregistered_export(self):
        with self.assertRaises(ValueError):
            vault.ingest(
                None, io.BytesIO(b""), "data/name", 1, "bad", {"origin": "fixture"}
            )

    def test_staged_types(self):
        for name in (
            "tensors.npy",
            "archive.tar.gz",
            "model.pth",
            "cache/data.sqlite",
            "pkg/site-packages/a.py",
            "weights.safetensors",
        ):
            self.assertTrue(storage.suspect(name, 0))
        self.assertTrue(storage.suspect("payload", 5 * storage.MIB))
        self.assertFalse(storage.suspect("src/load.py", 320))

    def test_encrypted_round_trip(self):
        try:
            from cryptography.exceptions import InvalidTag
        except ModuleNotFoundError:
            self.skipTest("cryptography is required on transfer hosts")
        key = os.urandom(32)
        data = self.data * 2000
        raw = vault.seal(key, data, "name")
        self.assertEqual(vault.unseal(key, raw, "name"), data)
        with self.assertRaises(InvalidTag):
            vault.unseal(key, raw, "other")
        with self.assertRaises(InvalidTag):
            vault.unseal(key, raw[:-1] + bytes([raw[-1] ^ 1]), "name")


if __name__ == "__main__":
    unittest.main()
