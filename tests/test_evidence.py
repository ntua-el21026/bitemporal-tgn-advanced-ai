"""Small synthetic receipts test joins. They cannot enter the study inventory."""

import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.design import read_design
from aai.evidence import Stores, assessment, select
from aai.lineage import Stream, Target, checked_epoch, digest, support


class ReceiptTest(unittest.TestCase):
    def setUp(self):
        stamp = "a" * 64
        test = {
            "split": "test",
            "start_tick": 20,
            "end_tick": 21,
            "n": 2,
            "mask_sha256": "test-mask",
        }
        stream = Stream(
            "collegemsg",
            {"processed_sha256": "variant", "splits": [test], "catalog": {"n_destinations": 3}},
            {"tables": {"splits": [{"split": "test", "groups": 2}]}},
        )
        route = {"phase_devices": {"s0": "cpu", "frozen": "cpu", "replay": "cpu"}}
        refs = {
            "training": {
                "training": "train",
                "selection": "selection",
                "selected_weights": "checkpoint",
            },
            "s0": {"s0": "state", "snapshot": "snapshot"},
            "pcore": {"rows": "rows"},
        }
        self.target = Target(
            "predictor",
            {"route": "M1/collegemsg", "training_seed": 27611},
            route,
            "plan",
            stream,
            "initial",
            {"training": "source-T", "pcore": "source-P"},
            refs,
            {"rows": 12},
        )
        runtime = {
            "cpu_threads": 1,
            "interop_threads": 1,
            "dtype": "float32",
            "deterministic_algorithms": True,
            "tf32_cudnn": False,
            "tf32_matmul": False,
            "device": "cpu",
            "uv_lock_sha256": stamp,
            **{
                k: "version"
                for k in ("torch", "numpy", "torch_geometric", "torch_scatter", "python")
            },
        }
        self.reference = {"eligible": 2, "denominator": 2.0, "layouts_sha256": stamp}
        self.receipt = {
            "schema": "n02-13-pcore-v1",
            "target": "predictor",
            "training_seed": 27611,
            "training_result_sha256": "train",
            "training_selection_sha256": "selection",
            "s0_target": "initial",
            "plan_sha256": "plan",
            "route": "M1/collegemsg",
            "dataset_sha256": "variant",
            "device": "cpu",
            "environment_sha256": digest(runtime),
            "source_sha256": "source-P",
            "training_source_sha256": "source-T",
            "selected_checkpoint_sha256": "checkpoint",
            "s0_receipt_sha256": "state",
            "snapshot_sha256": "snapshot",
            "feature_transform_id": "feature",
            "weights_sha256": "weights",
            "test": stream.test,
            "rows": {"sha256": "rows", "bytes": 12},
            "metrics": {
                **self.reference,
                "candidate_scores": 6,
                "no_valid_negatives": 0,
                "queries": 2,
                "physical_events": 2,
                "weighted_sum": 1.5,
                "mrr": 0.75,
                "scored_rows_sha256": "b" * 64,
                "groups": 2,
            },
        }
        self.docs = {
            "pcore": self.receipt,
            "pcore_environment": runtime,
            "s0": {"environment_sha256": digest(runtime)},
            "training": {"weights_sha256": "weights"},
            "population": {"features": {"transform_id": "feature"}},
        }

    def test_correct_then_self_consistent_substitutions(self):
        self.receipt["result_id"] = digest(self.receipt)
        self.target.prediction(self.docs, self.reference)
        for k, bad in (
            ("training_seed", 27612),
            ("s0_receipt_sha256", "other"),
            ("training_selection_sha256", "other"),
            ("feature_transform_id", "new"),
            ("source_sha256", "source-T"),
            ("snapshot_sha256", "old"),
            ("metrics", {**self.receipt["metrics"], "layouts_sha256": "b" * 64}),
            ("metrics", {**self.receipt["metrics"], "queries": 1}),
        ):
            with self.subTest(field=k), self.assertRaises(ValueError):
                altered = {a: v for a, v in self.receipt.items() if a != "result_id"}
                altered[k] = bad
                altered["result_id"] = digest(altered)
                self.target.prediction({**self.docs, "pcore": altered}, self.reference)

    def test_no_readable_selection_preserves_recorded_intersection(self):
        flags = {"trained": 1, "s0": 1, "pcore": 1, "baseline": 1, "complete": 1}
        row, epochs = assessment(
            self.target, self.docs, flags, [("training", "selection", "missing")], self.reference
        )
        self.assertEqual(
            (row["complete"], row["metric_status"], row["accessible"], row["admitted"]),
            (1, "missing", 0, 0),
        )
        self.assertNotIn("mrr", row)
        self.assertEqual(epochs, [])

    def test_validated_tie_and_changed_population(self):
        count = {
            "eligible": 2,
            "queries": 2,
            "denominator": 2.0,
            "weighted_sum": 1.5,
            "mrr": 0.75,
            "no_valid_negatives": 0,
            "layouts_sha256": "a" * 64,
            "scored_rows_sha256": "b" * 64,
        }
        epochs = [
            {
                **count,
                "step": i,
                "weights_sha256": str(i) * 64,
                "device": "cpu",
                "warmup_mask": "train",
                "validation_mask": "validation",
                "metric": "pcore-full-validation-sampled-mrr-v1",
            }
            for i in [2, 4]
        ]
        record = {
            "validation": epochs,
            "optimizer_steps": 4,
            "completed_epochs": 2,
            "training_events": 10,
            "selected_step": 2,
            "weights_sha256": "2" * 64,
            "selected_mrr": 0.75,
            "selected_replay": epochs[0],
            "split": {
                "optimization_groups": 5,
                "optimization_events": 5,
                "validation_events": 2,
                "orientations_per_validation_event": 1,
                "train_mask": "train",
                "validation_mask": "validation",
            },
        }
        self.assertEqual(checked_epoch(record, "cpu"), 1)
        with self.assertRaises(ValueError):
            checked_epoch(
                {
                    **record,
                    "selected_step": 4,
                    "selected_replay": epochs[1],
                    "weights_sha256": "4" * 64,
                },
                "cpu",
            )
        epochs[1].update(eligible=1, denominator=1.0, weighted_sum=0.75, no_valid_negatives=1)
        with self.assertRaises(ValueError):
            checked_epoch(record, "cpu")
        with self.assertRaises(ValueError):
            support({**count, "weighted_sum": float("inf")}, 2, 1)
        support({**count, "denominator": 1.0, "weighted_sum": 0.75}, 1, 2)

    def test_duplicate_compact_object_conflict_and_missing_rows(self):
        with TemporaryDirectory() as root:
            a, b = Path(root) / "a", Path(root) / "b"
            key = hashlib.sha256(b"{}").hexdigest()
            stores = Stores((a, b), {key: 2, "c" * 64: 1, "d" * 64: 1})
            task = {
                "stage": "heuristics",
                "state": "completed",
                "result": "d" * 64,
                "result_artifacts": {"heuristics": key, "rows": "c" * 64},
            }
            for folder, data in ((a, b"{}"), (b, b"[]")):
                (folder / key[:2]).mkdir(parents=True)
                (folder / key[:2] / key).write_bytes(data)
            self.assertEqual(
                stores.inspect(task)[2], [("heuristics", "invalid"), ("rows", "missing")]
            )

    def test_selection_rejects_missing_or_unadmitted_members(self):
        study = read_design()
        request = study.roster("recovery")[0]
        record = {
            "dataset": request[0],
            "model": request[1],
            "seed": request[2],
            "accessible": 1,
            "recovery": 1,
            "admitted": 0,
            "input_status": "live_checks_pending",
            "metric_status": "supported",
        }
        inventory = {"targets": {"member": {"observation": record, "failures": []}}}
        with self.assertRaisesRegex(ValueError, "incomplete requested"):
            select(inventory, study, "recovery")
        for group in ([request], [request, request], []):
            with self.assertRaises(ValueError):
                select(inventory, study, "recovery", group)
