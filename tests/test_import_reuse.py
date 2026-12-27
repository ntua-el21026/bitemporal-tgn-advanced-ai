"""Authenticated full-cut reuse and invalidation under changed inputs."""

import tempfile
import unittest
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import continuation, legacy, transport
from aai.journal import Journal
from aai.lineage import digest


@dataclass(frozen=True)
class Case:
    key: str


class ImportEvidence(unittest.TestCase):
    def test_receipt_and_physical_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal = Journal(Path(tmp), "development", create=True)
            context = digest(["source", "activation", "clock"])
            unit = SimpleNamespace(key="unit", member="member", parents=("parent",))
            packet = journal.path(unit, 4)
            packet.parent.mkdir(mode=0o700)
            content = b"immutable test packet"
            packet.write_bytes(journal.sign(content) + content)
            expected = {4: sha256(content).hexdigest()}
            reader = SimpleNamespace(
                journal=journal, version="legacy", case=Case("old")
            )
            record = {
                "key": unit.key,
                "member": unit.member,
                "admission": "old",
                "version": reader.version,
                "groups": [[4, expected[4], "words"]],
                "attempts": digest([]),
                "parents": {"parent": "prior"},
                "seal": "bound",
            }
            owner = SimpleNamespace(
                case=SimpleNamespace(key="new"),
                version="current",
                units={unit.key: unit},
                original={unit.key: record, "parent": {"seal": "prior"}},
            )
            proof = digest(
                ["aai-verified-import-v2", digest(record), "new", "current", "bound"]
            )
            stamp = journal.base / "verified-imports" / (digest(unit.key) + ".json")
            transport.send(
                stamp,
                journal.secret,
                {
                    "schema": "aai-import-readback-v1",
                    "record": record,
                    "context": context,
                    "proof": proof,
                    "seed": "initial",
                    "version": owner.version,
                    "admission": owner.case.key,
                },
            )
            item = continuation._prepared(journal, context)[unit.key]
            self.assertFalse(continuation._prepared(journal, digest("other clock")))
            self.assertEqual(
                continuation._proof(owner, unit.key, item, "initial", context), proof
            )
            for name in ("version", "admission", "seed", "context"):
                self.assertIsNone(
                    continuation._proof(
                        owner, unit.key, item | {name: "other"}, "initial", context
                    )
                )
            owner.original["parent"]["seal"] = "changed"
            with self.assertRaisesRegex(ValueError, "parents"):
                continuation._proof(owner, unit.key, item, "initial", context)
            with patch.object(journal, "seed", return_value="initial"):
                self.assertTrue(legacy._retained(reader, unit, expected, item))
                self.assertFalse(
                    legacy._retained(reader, unit, expected | {5: "new"}, item)
                )
                with patch.object(
                    journal, "attempts", return_value=[{"attempt": "replacement"}]
                ):
                    self.assertFalse(legacy._retained(reader, unit, expected, item))
                for changed in (
                    journal.sign(content) + b"bad",
                    journal.sign(b"bad") + b"bad",
                ):
                    packet.write_bytes(changed)
                    with self.assertRaisesRegex(ValueError, "packet"):
                        legacy._retained(reader, unit, expected, item)
            stamp.write_bytes(stamp.read_bytes()[:-1])
            with self.assertRaisesRegex(ValueError, "signature"):
                continuation._prepared(journal, context)

    def test_changed_anchor_prevents_reuse(self):
        prior = {"tables": {"tasks": "new"}}
        with (
            patch.object(continuation, "_linked", return_value={"run": "same"}),
            patch.object(continuation.authority, "recorded", return_value="same clock"),
            patch.object(continuation, "Journal"),
            patch.object(continuation, "_prepared", return_value={"unit": "proof"}),
            patch.object(legacy, "predecessor", return_value=prior) as read,
            patch.object(continuation, "_inputs") as inputs,
            self.assertRaisesRegex(ValueError, "ledger"),
        ):
            continuation._review(
                None, None, None, "pin", 120, anchor=digest({"tasks": "original"})
            )
        self.assertEqual(read.call_args.kwargs["prepared"], {"unit": "proof"})
        inputs.assert_not_called()
