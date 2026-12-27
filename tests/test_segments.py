"""An indexed copy cannot replace the original verification obligations."""

import tempfile
import unittest
from pathlib import Path

from aai.fleet.segments import Segment, pack
from aai.journal import Journal


class SegmentTest(unittest.TestCase):
    def test_lossless_and_corruption(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            j = Journal(root, "development", True)
            dest = root / "packet"
            scope = {"task": "example", "generation": 2}
            values = [
                ("interrupted", b"earlier"),
                ("ledger", b"x" * (2 << 20)),
                ("group", b"\x00\xffresult"),
            ]
            limit = 3 << 20
            key = pack(j, dest, scope, values, limit=limit)
            archive = Segment(j, dest, scope, key, limit=limit)
            for label, raw in reversed(values):
                self.assertEqual(raw, archive.read(label))
            with self.assertRaisesRegex(ValueError, "scope"):
                Segment(j, dest, {"generation": 3}, key, limit=limit)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                pack(j, root / "repeated", scope, values * 2, limit=limit)
            raw = bytearray(dest.read_bytes())
            raw[-1] ^= 1
            dest.write_bytes(raw)
            with self.assertRaisesRegex(ValueError, "changed evidence"):
                Segment(j, dest, scope, key, limit=limit).read("group")
            raw[20] ^= 1
            dest.write_bytes(raw)
            with self.assertRaisesRegex(ValueError, "index authentication"):
                Segment(j, dest, scope, key, limit=limit)
