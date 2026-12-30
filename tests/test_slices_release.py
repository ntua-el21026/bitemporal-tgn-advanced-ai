"""Ordered SLICES upgrade without changing the historical execution path."""

from copy import deepcopy
from unittest import TestCase
from unittest.mock import patch

import test_operating

from aai.fleet import extension, graph
from aai.lineage import digest


class SlicesReleaseTest(TestCase):
    def setUp(self):
        fixture = test_operating.OperatingTest("test_commit_and_three_generations")
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.fixture = fixture
        self.db = fixture.db
        self.db.execute("update tasks set state='ready' where id='closed-1'")
        self.parent = None
        self.advance("ax", digest("first"))
        self.append("c", 3)
        self.advance("expand", digest("second"))
        self.append("d", 4)

    def cut(self, phase, code):
        prior = self.parent["code"] if self.parent else "v2"
        return extension.boundary(
            self.db,
            self.fixture.keys,
            prior,
            phase=phase,
            parent=self.parent,
            successor=code,
        )

    def advance(self, phase, code):
        cut = self.cut(phase, code)
        proposal = {
            "predecessor": "v2",
            "epoch": cut,
            "code": code,
            "issued_ns": 10 * (cut["generation"] + 2),
            "prior": digest(self.parent),
            "expansion": {"new": {"host": {"provider": "slices"}}},
        }
        with self.db:
            extension._commit(self.db, proposal)
            self.db.execute("update operating set published=1")
        self.parent = proposal
        extension.check_epoch(self.db, proposal)

    def append(self, token, i):
        self.fixture.append(
            token, i, self.parent["code"], self.parent["issued_ns"] + 1, "continued"
        )
        self.db.execute("insert into allocation values(?,'{}','mac')", (token,))
        self.db.commit()

    def rotate(self):
        self.db.execute("update tasks set state='accepted' where id='closed-1'")
        self.advance("au", digest("second"))
        self.advance("growth", digest("second"))

    def test_requires_distinct_completed_boundary(self):
        with self.assertRaisesRegex(ValueError, "unsupported release boundary"):
            self.cut("expand", digest("third"))
        self.db.execute("update tasks set state='accepted' where id='closed-1'")
        with self.assertRaisesRegex(ValueError, "unsupported release boundary"):
            self.cut("au", digest("third"))
        self.rotate()
        with self.assertRaisesRegex(ValueError, "unsupported release boundary"):
            self.cut("growth", digest("third"))

    def test_empty_epochs_and_historical_attempts(self):
        self.rotate()
        self.advance("expand", digest("third"))
        extension._check_lineage(self.parent)
        self.assertEqual(extension._prior_code(self.parent), digest("second"))
        self.append("e", 5)
        self.advance("expand", digest("third"))
        self.assertEqual(extension._prior_code(self.parent), digest("third"))
        self.assertEqual(
            [extension.attempt_code(self.parent, i, "v2") for i in range(2, 6)],
            ["v2", digest("first"), digest("second"), digest("third")],
        )
        with self.assertRaises(ValueError):
            self.cut("expand", digest("fourth"))
        self.db.execute("update operating set first_row=4 where id=5")
        with self.assertRaisesRegex(ValueError, "broken operating chain"):
            extension.check_epoch(self.db, self.parent)

    def test_previous_grant_code_and_order_are_pinned(self):
        self.rotate()
        self.advance("expand", digest("third"))
        for k, v in (("row", 3), ("generation", 2), ("previous", digest("third"))):
            p = deepcopy(self.parent)
            p["epoch"]["upgrade"][k] = v
            with self.assertRaises(ValueError):
                extension._check_lineage(p)
        p = deepcopy(self.parent)
        p["expansion"]["new"]["host"]["provider"] = "oracle"
        with self.assertRaises(ValueError):
            extension._check_lineage(p)
        self.db.execute(
            "update attempts set grant=json_set(grant,'$.code','new') where rowid=4"
        )
        with self.assertRaisesRegex(ValueError, "wrong earlier release"):
            extension.check_epoch(self.db, self.parent)

    def test_gate_is_an_exact_pair_not_an_open_compiler_exception(self):
        before = {
            "fleet/graph.py": extension._GATE_FROM,
            "fleet/extension.py": digest("old"),
        }
        after = {
            "fleet/graph.py": extension._GATE_TO,
            "fleet/extension.py": digest("new"),
        }
        producer = digest("producer")
        permit = {"code": digest([producer, before])}
        with (
            patch.object(extension.budget, "producer", return_value=producer),
            patch.object(extension.budget, "sources", return_value=after),
        ):
            release = extension.compare_sources(permit, before)
            extension.check_release(permit, release)
            after["fleet/graph.py"] = digest("different graph")
            with self.assertRaises(ValueError):
                extension.compare_sources(permit, before)

    def test_slices_is_never_an_exclusive_resource(self):
        slot = {
            "provider": "slices",
            "role": "cpu",
            "threads": 1,
            "until_ns": 10,
            "protected": True,
            "paid": False,
            "runtime": "r",
            "members": {"m": "r"},
            "profiles": {"p": {"memory": 1, "scratch": 1, "bandwidth": 1}},
            "memory": 1,
            "scratch": 1,
            "bandwidth": 1,
        }
        task = {"member": "m", "profile": "p", "exclusive": False}
        self.assertIsNone(graph.reason(task, slot, 1))
        self.assertEqual(
            graph.reason(task | {"exclusive": True}, slot, 1), "ineligible resource"
        )
        self.assertEqual(
            graph.reason(task, slot | {"provider": "other"}, 1), "ineligible resource"
        )
