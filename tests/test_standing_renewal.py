"""Exercise policy renewal across a deterministic claim boundary."""

import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_successor import BOOTS, CONTROL, END, FIRST, N, T, machines

from aai.fleet import budget, controller, policy, review, standing
from aai.journal import encode
from aai.lineage import digest


class StandingRenewal(unittest.TestCase):
    def setUp(self):
        permit, proof, cap, _ = machines(digest("runtime"), digest("member"), {})
        self.at = T + 30 * N
        self.now = self.at
        slot = cap["slots"]["legacy"]
        slot["allowed"] = [FIRST["key"]]
        cap.update(
            pricing="diagnosis",
            standing={"renew_ns": N},
            windows={
                FIRST["profile"]: {
                    "work_ns": 10 * N,
                    "collection_ns": 5 * N,
                    "transfer_ns": 3 * N,
                }
            },
        )
        config = {k: cap[k] for k in ("clock", "code", "slots")}
        config["evidence"] = digest(cap)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.executescript(controller.SCHEMA)
        db.execute(
            "insert into tasks values(?,?,?,?,?,null)",
            (FIRST["key"], "ready", 0, T, encode(FIRST["groups"])),
        )
        c = self.c = SimpleNamespace(
            db=db,
            folder=Path(self.enterContext(TemporaryDirectory())),
            clock=lambda: proof["clock"],
            row=lambda: {"mode": "running", "assessment": None},
            present=Mock(return_value=True),
            config=config,
            graph={FIRST["key"]: FIRST},
            slots=cap["slots"],
            standing=cap["standing"]
            | {"permit": permit, "capacity": cap, "identity": digest(config)},
            supervise_until=END,
        )
        # Simulate the local clock, host, transport and signed-file reads. Use
        # the policy responder, standing proposal, and actual ledger checks.
        self.enterContext(
            patch.object(standing, "time_ns", side_effect=lambda: self.now)
        )
        self.enterContext(
            patch.object(policy.host, "_boot", return_value=BOOTS[CONTROL])
        )
        self.enterContext(
            patch.object(
                budget,
                "approved",
                side_effect=lambda folder, key: {"capacity": cap, "binding": proof}[
                    key
                ],
            )
        )
        self.rpc = self.enterContext(
            patch.object(
                policy,
                "_call",
                side_effect=lambda permit, frame: standing.renewal(
                    c.folder, permit, frame, self.now
                ),
            )
        )
        doc = standing.proposal(c, {"legacy": FIRST["key"]}, self.at)
        self.g = {
            "lane": "legacy",
            "task": FIRST,
            "token": "one",
            "namespace": "production",
            "code": cap["code"],
            "placement": controller._placement(slot),
            "chunk": None,
            "admission": cap["admissions"][FIRST["member"]],
            "transfer_until": policy.transfer_cutoff(
                doc, "legacy", standing.cut(c), self.at
            ),
            **{k: slot[k] for k in ("cpu", "boot", "runtime", "lease_ns")},
        }
        standing.bind(c, self.g, doc)
        self.boundary = c.standing["renewed_until"]
        self.assertEqual(self.boundary, self.at + N)
        self.rpc.reset_mock()

    def cross(self, *_):
        self.now = self.boundary
        return True

    def test_expired_before_claim_uses_one_fresh_approval(self):
        self.now = self.boundary
        review.valid_issue(self.c, self.g, self.now)
        self.rpc.assert_called_once()
        self.c.present.assert_called_once()

    def test_crossing_at_presence_rechecks_unchanged_grant(self):
        before = encode(self.g)
        self.c.present.side_effect = self.cross
        review.valid_issue(self.c, self.g, self.at)
        self.assertEqual(encode(self.g), before)
        self.rpc.assert_called_once()
        self.assertEqual(self.c.standing["renewed_until"], self.boundary + N)
        self.assertEqual(
            [x.args[1] for x in self.c.present.call_args_list], [self.at, self.boundary]
        )

    def test_fresh_permission_cannot_restore_an_occupied_lane(self):
        def changed(*args):
            self.c.db.execute("update tasks set state='active',generation=1")
            return self.cross()

        self.c.present.side_effect = changed
        with self.assertRaisesRegex(ValueError, "occupied lane"):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.assert_called_once()

    def test_renewal_denied_or_mismatched_fails_closed(self):
        self.c.present.side_effect = self.cross
        self.rpc.side_effect = PermissionError("denied")
        with self.assertRaises(PermissionError):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.side_effect = None
        self.rpc.return_value = {
            "at": self.boundary,
            "until_ns": self.boundary + N,
            "evidence": digest("different"),
        }
        with self.assertRaises(ValueError):
            review.valid_issue(self.c, self.g, self.now)
        self.assertEqual(self.c.standing["renewed_until"], self.boundary)

    def test_does_not_retry_an_expired_transfer(self):
        def late(*args):
            self.now = self.g["transfer_until"]
            return True

        self.c.present.side_effect = late
        with self.assertRaisesRegex(ValueError, "lost supervision"):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.assert_not_called()

    def test_revocation_during_presence_stops_reauthorization(self):
        def revoked(*_):
            (self.c.folder / "revoked").touch()
            return self.cross()

        self.c.present.side_effect = revoked
        with self.assertRaisesRegex(ValueError, "revoked or expired assignment"):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.assert_not_called()

    def test_renewal_latency_cannot_extend_the_transfer(self):
        def delayed(permit, request):
            self.now = self.g["transfer_until"]
            return standing.renewal(self.c.folder, permit, request, self.now)

        self.now = self.boundary
        self.rpc.side_effect = delayed
        with self.assertRaisesRegex(ValueError, "lost supervision"):
            review.valid_issue(self.c, self.g, self.now)
        self.rpc.assert_called_once()

    def test_changed_placement_cannot_be_renewed(self):
        def replaced(*_):
            self.c.standing["identity"] = digest("new placement")
            return self.cross()

        self.c.present.side_effect = replaced
        with self.assertRaisesRegex(ValueError, "placement no longer authorized"):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.assert_called_once()

    def test_slow_revalidation_does_not_loop(self):
        def slow(*args):
            self.now += N
            return True

        self.c.present.side_effect = slow
        with self.assertRaisesRegex(ValueError, "expired authorization"):
            review.valid_issue(self.c, self.g, self.at)
        self.rpc.assert_called_once()
        self.assertEqual(self.c.present.call_count, 2)
