"""An updated platform must retain the exact numerical class and member scope."""

import unittest
from copy import deepcopy

from aai.fleet import requalification
from aai.lineage import digest


class PlatformRequalification(unittest.TestCase):
    def test_change_only_platform_and_authority(self):
        old = {"platform": "A", "threads": 1, "build": "original"}
        evidence = {"runtime": old, "clock": 1, "live": {"score": [3, 5]}}
        snapshot = deepcopy(evidence)
        other = old | {"platform": "B"}
        self.assertEqual(
            requalification._changed(evidence, other, 2),
            snapshot | {"clock": 2, "runtime": other},
        )
        self.assertEqual(evidence, snapshot)
        for invalid in (
            old,
            other | {"build": "alternative"},
            other | {"threads": 2},
            other | {"extra": True},
            {"platform": "B"},
        ):
            with self.subTest(runtime=invalid), self.assertRaises(ValueError):
                requalification._changed(evidence, invalid, 2)

    def test_exclusive_assignment_and_bounded_probe(self):
        runtime, decision = digest("runtime"), digest("decision")
        region = {
            "host": "worker",
            "root": "/isolated",
            "members": {"one": {"runtime": runtime, "decision": decision}},
            "until_ns": 10,
        }
        worker = {
            "role": "worker",
            "protected": True,
            "paid": False,
            "until_ns": 12,
            "runtimes": [runtime],
        }
        permit = {
            "from_ns": 1,
            "prepare_until_ns": 11,
            "hosts": {"worker": worker},
            "continuation": {},
            "platform_check": region,
            "carry_from": {"members": {"two": digest("prior")}},
        }
        proof = {"boots": {"worker": digest("boot")}}
        self.assertEqual(
            requalification.supplemental(permit, proof),
            {"platform_check": region | {"boot": digest("boot")}},
        )
        for changes in (
            {"carry_from": {"members": {"one": decision}}},
            {"platform_check": region | {"until_ns": 1}},
            {"platform_check": region | {"until_ns": 12}},
            {"platform_check": region | {"root": "/isolated/../other"}},
            {"hosts": {"worker": worker | {"runtimes": [digest("other")]}}},
            {"hosts": {"worker": worker | {"protected": False}}},
            {"hosts": {"worker": worker | {"role": "restore"}}},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                requalification.supplemental(permit | changes, proof)
