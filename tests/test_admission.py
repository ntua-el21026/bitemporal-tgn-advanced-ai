"""Small course fixtures exercise the qualification boundary without opening real inputs."""

import gzip
import io
import sqlite3
import unittest
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aai.admission import consume, decision_path, generated, qualify_set, verify_case
from aai.design import read_design
from aai.lineage import digest
from aai.readback import (
    Event,
    canonical,
    contexts,
    operands,
    population,
    prediction,
    read_predictions,
)
from aai.retrieval import Index, plan
from aai.sealed import open_case, verify_sealed


class TestAdmissions(unittest.TestCase):
    def test_registered_development_routes(self):
        for ds, model, seed in read_design().roster("diagnosis"):
            if seed != 27611:
                continue
            with self.subTest(dataset=ds, model=model):
                case = generated(model, ds, seed)
                self.assertIs(verify_case(case), case)
                self.assertEqual(case.namespace, "development")
                self.assertEqual(len(case.op.events), len(case.warmup))
                self.assertEqual(case.key, digest(case.decision))
                with self.assertRaisesRegex(ValueError, "unissued"):
                    verify_case(replace(case, namespace="production"))
                with self.assertRaises(ValueError):
                    consume(Path("missing"), case.decision)
                case.decision["admitted"] = True
                with self.assertRaisesRegex(ValueError, "changed"):
                    verify_case(case)

    def test_self_asserted_production_file(self):
        member = ["collegemsg", "M1", 27611]
        decision = {
            "schema": "aai-admission-v1",
            "role": "diagnosis",
            "member": member,
            "namespace": "production",
            "admitted": True,
            "accessible": True,
        }
        with TemporaryDirectory() as work:
            private = Path(work)
            path = decision_path(private, tuple(member))
            path.parent.mkdir(parents=True)
            path.write_bytes(canonical(decision))
            with self.assertRaises((ValueError, FileNotFoundError)):
                consume(private, decision)
            with self.assertRaisesRegex(ValueError, "role"):
                consume(private, decision, role="recovery")

    def test_requested_set(self):
        member = ("mooc", "M2", 27611)
        with patch("aai.admission.qualify", return_value={"example": 1}) as qualify:
            for keys in ([], [member, member], [("mooc", "M2", 27612)]):
                with self.assertRaises(ValueError):
                    qualify_set(Path("missing"), keys, "recovery")
            qualify.assert_not_called()
            self.assertFalse(
                qualify_set(Path("missing"), [member], "recovery")["complete_role"]
            )
            qualify.side_effect = [ValueError("pending member"), {}]
            with self.assertRaisesRegex(ValueError, "pending member"):
                qualify_set(Path("missing"), role="recovery")

    def test_tied_prediction_rows(self):
        events = tuple(Event(i, "u", str(i), 0, i, 9, 9, (0.0,)) for i in (1, 2))
        catalog = (1, 2, 3, 4)
        _, queries = next(contexts(events, catalog))
        rows = []
        for q in queries:
            x, labels = operands(q)
            rows.append(
                {
                    "score_input": x,
                    "evaluator": labels,
                    "predictions": {"neural": prediction(q, [0.0] * len(catalog))},
                }
            )

        def check(data, expected=None, key=None):
            blob = gzip.compress(b"".join(canonical(r) + b"\n" for r in data), mtime=0)
            info = {"bytes": len(blob), "sha256": key or sha256(blob).hexdigest()}
            return read_predictions(io.BytesIO(blob), info, events, catalog, expected)

        expected, first = check(rows)
        self.assertEqual(first, expected["scored_rows_sha256"])
        self.assertEqual(expected["mrr"], 0.5)
        self.assertEqual(expected, check(rows, expected)[0])
        for wrong in (rows[::-1], rows[:1], rows * 2):
            with self.assertRaises(ValueError):
                check(wrong, expected)
        with self.assertRaises(ValueError):
            check(rows, expected, key="1" * 64)
        with self.assertRaises(ValueError):
            check(rows, dict(expected, eligible=1))
        labels = rows[0]["evaluator"]
        mask = list(labels["mask"])
        masked = mask.index(True)
        destination = next(
            i for i, v in enumerate(queries[0].input.candidates) if v in (3, 4)
        )
        mask[destination], mask[masked] = True, False
        labels.update(mask=mask, evaluator_mask_id=digest(mask))
        with self.assertRaisesRegex(ValueError, "layout, mask"):
            check(rows)

    def test_ordered_projection(self):
        partitions = ("train", "validation", "test")
        with TemporaryDirectory() as work:
            path = Path(work) / "fixture.db"
            with closing(sqlite3.connect(path)) as db:
                db.executescript("""
                    CREATE TABLE nodes(node_id, map_index, destination_admissible);
                    INSERT INTO nodes VALUES ('a',1,1),('b',2,1);
                    CREATE TABLE events(event_id,source,destination,time_tick,split);
                    INSERT INTO events VALUES (2,'a','b',3,'test'),(3,'a','b',1,'train'),(1,'a','b',2,'validation');
                    """)
            blob = path.read_bytes()
            data = {
                "processed_sha256": sha256(blob).hexdigest(),
                "splits": [
                    {
                        "split": s,
                        "start_tick": t,
                        "end_tick": t,
                        "mask_sha256": sha256(i.to_bytes(8, "big")).hexdigest(),
                    }
                    for t, (s, i) in enumerate(
                        zip(partitions, (3, 1, 2), strict=True), 1
                    )
                ],
                "catalog": {"n_destinations": 2},
                "split_counts": dict.fromkeys(partitions, 1),
            }
            source = {"identity": {"database": [str(path), len(blob)]}}
            target = SimpleNamespace(stream=SimpleNamespace(data=data, source=source))
            features = {
                "source_width": 0,
                "transform": "absent-edge-attributes-zero-carrier-v1",
                "output_width": 1,
            }
            events = {
                i: Event(i, "a", "b", 0, 1, t, t, (0.0,))
                for t, i in enumerate((3, 1), 1)
            }
            op = SimpleNamespace(nodes=2, events=events)
            warm, test, catalog = population(target, features, op)
            self.assertEqual(tuple(events.values()), warm)
            self.assertEqual([e.eid for e in test], [2])
            self.assertEqual(catalog, (0, 1))
            self._sealed_projection(
                Path(work), source, data["processed_sha256"], catalog
            )
            op.events = dict(reversed(events.items()))
            with self.assertRaisesRegex(ValueError, "warmup"):
                population(target, features, op)
            path.write_bytes(blob[:-1] + bytes([blob[-1] ^ 1]))
            with self.assertRaisesRegex(ValueError, "identity"):
                population(target, features, op)

    def _sealed_projection(self, work, source, pin, catalog):
        # A local test double supplies signed records. No campaign or production
        # authority is created, and no operator can be constructed from this view.
        from aai.admission import _implementation, _original
        from aai.journal import Journal
        from aai.sources import FREEZE, _digest, source_design

        journal = Journal(work, "development", True)
        study = read_design()
        member = ("collegemsg", "M1", 27611)
        clock = {"example": True}
        tables = {"sources": [{"dataset": member[0]}]}
        source = {
            "identity": dict(
                source["identity"],
                design=_digest(source_design()),
                freeze_sha256=FREEZE,
            ),
            "tables": tables,
            "summary_sha256": _digest(tables),
        }
        chronology = [
            canonical([index, digest([]), []]).decode()
            for index in _original(study, member, "production")
        ]
        decision = {
            "schema": "aai-admission-v1",
            "namespace": "production",
            "role": "diagnosis",
            "design": study.spec["id"],
            "member": member,
            "freeze": FREEZE,
            "register": digest(
                [
                    study.spec,
                    study.cells,
                    study.primary,
                    study.extension,
                    study.recovery,
                ]
            ),
            "code": _implementation(),
            "database": pin,
            "source_summary": digest(source),
            "chronological": digest(chronology),
            "clock": clock,
        }
        receipt = {
            "schema": "n03-signed-admission-v1",
            "decision": digest(decision),
            "nodes": 2,
            "catalog": digest(catalog),
            "chronology": chronology,
            "warmup": 2,
            "events": 1,
        }
        record = decision_path(work, member)
        record.parent.mkdir(parents=True)
        record.write_bytes(canonical(decision))
        (work / "sources").mkdir()
        (work / "sources/collegemsg.json").write_bytes(canonical(source))
        (work / "sources/index.json").write_bytes(
            canonical(
                {
                    "design": study.spec["id"],
                    "freeze_sha256": FREEZE,
                    "sources": ["collegemsg.json"],
                    "missing_or_invalid": {},
                    "summaries": {"collegemsg": _digest(source)},
                }
            )
        )
        witness = journal.base / "admission" / digest(member)
        witness.parent.mkdir()
        for path, obj in ((journal.base / "clock", clock), (witness, receipt)):
            encoded = canonical(obj)
            path.write_bytes(journal.sign(encoded) + encoded)
        with patch("aai.sealed.Journal", return_value=journal):
            view = open_case(work, member)
            self.assertIs(verify_sealed(view), view)
            self.assertFalse(hasattr(view, "op"))
            self.assertEqual(view.chronology, tuple(chronology))
            with self.assertRaisesRegex(ValueError, "unissued"):
                verify_case(view)
            with self.assertRaisesRegex(ValueError, "unissued"):
                verify_sealed(replace(view, events=()))
            witness.write_bytes(witness.read_bytes()[:-1])
            with self.assertRaisesRegex(ValueError, "authentication"):
                open_case(work, member)

    def test_nested_retrieval(self):
        a, b = ("mooc", "M2", 27611), ("mooc", "M2", 27612)
        targets, missing = {}, []
        for idx, key in enumerate((a, b)):
            wanted = {"training": "1" * 64, "selected_weights": str(idx + 2) * 64}
            targets[str(idx)] = {
                "files": {
                    "training": {
                        k: {"paths": [], "bytes": 12, "key": v}
                        for k, v in wanted.items()
                    }
                },
                "failures": [["training", k, "missing"] for k in wanted],
            }
            missing.extend(
                {
                    "dataset": key[0],
                    "model": key[1],
                    "seed": key[2],
                    "stage": "training",
                    "item": k,
                    "expected_key": v,
                    "reason": "missing",
                    "bytes": "12",
                }
                for k, v in wanted.items()
            )
        index = Index(
            Path("missing"),
            read_design(),
            {"targets": targets},
            {a: "0", b: "1"},
            {"baseline": {a, b}, "diagnosis": {a}, "recovery": {a}},
            {},
        )
        with self.assertRaisesRegex(ValueError, "stale"):
            plan(index, missing[:-1])
        result = plan(index, missing)
        self.assertEqual(result["summary"]["combined"]["known_bytes"], 24)
        self.assertEqual(result["summary"]["F04"]["objects"], 1)
        self.assertEqual(len(result["objects"][0]["dependencies"]), 2)
        self.assertEqual(len(result["outside_objectives"]), 1)
        missing[0]["expected_key"] = ""
        missing[1]["expected_key"] = "0" * 64
        result = plan(index, missing)
        self.assertEqual(len(result["missing_keys"]), 1)
        self.assertEqual(len(result["invalid"]), 1)
