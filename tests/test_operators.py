"""Small tests of serialized and live CPU state. All weights are generated."""

import io
import random
import unittest
from hashlib import sha256
from unittest.mock import patch

import torch

from aai.evaluation import ScoreInput
from aai.operators import Event, codec, generated, restore
from aai.operators.fingerprints import fingerprint
from aai.operators.live import disjoint


def archive(value, logical):
    stream = io.BytesIO()
    torch.save(value, stream)
    data = stream.getvalue()
    return data, {
        "bytes": len(data),
        "sha256": sha256(data).hexdigest(),
        "state_sha256": fingerprint(logical),
    }


class LiveState(unittest.TestCase):
    def test_signed_late_update_and_aliases(self):
        op = generated("M1", "mooc", 27611, 12, tuple(range(5, 12)))
        feature = (1.0, 0.0, 0.0, -0.5)
        first = Event(1, 0, 5, 3000000, 3000000, feature)
        late = Event(2, 0, 6, 1000000, 4000000, feature)
        query = ScoreInput(0, 5000000, (5, 6), ((0, 2),))
        op.step(first)
        initial = op.identity()
        untouched = op.fork()
        discarded = op.fork()
        discarded.step(late)
        self.assertEqual(discarded.live()["0"]["neighbors"], [2, 1])
        self.assertEqual(initial, op.identity())
        self.assertEqual(op.score(query), untouched.fork().score(query))
        op.step(late)
        untouched.step(late)
        self.assertEqual(op.identity(), untouched.identity())
        self.assertEqual(op.identity(), discarded.identity())

        alias = discarded.op.loader.neighbors.view(-1)
        alias[0] = 4
        with self.assertRaisesRegex(ValueError, "active neighbor"):
            discarded.dump()
        discarded.op.loader.neighbors = op.op.loader.neighbors.view_as(
            op.op.loader.neighbors
        )
        with self.assertRaisesRegex(ValueError, "storage alias"):
            disjoint(discarded.op, op.op)

        # Consuming an unannounced draw while returning exactly the same logits
        # must fail before the caller can replace the damaged state.
        score = op.op.score

        def changed(*args):
            random.random()
            return score(*args)

        prior = random.getstate()
        try:
            with (
                patch.object(op.op, "score", side_effect=changed),
                self.assertRaisesRegex(ValueError, "score mutated"),
            ):
                op.score(query)
        finally:
            random.setstate(prior)

    def test_receipt_selected_and_packed_boundary(self):
        args = "M1", "wikipedia", 27611
        op = generated(*args, 12, tuple(range(5, 12)))
        for eid in range(1, 33):
            op.step(Event(eid, 0, 5, eid, eid, (-0.0,) + (0.25,) * 171))
        logical = op._state()
        chosen = {"step": 1, "metric": 0.5, "weights": logical["weights"]}
        weights, selection = archive(chosen, chosen)
        selection["optimizer_step"] = 1
        bindings = dict.fromkeys(
            (
                "plan_sha256",
                "target",
                "s0_target",
                "route",
                "training_result_sha256",
                "training_selection_sha256",
                "training_source_sha256",
                "source_sha256",
                "dataset_sha256",
                "feature_transform_id",
                "environment_sha256",
            ),
            "generated",
        )
        bindings.update(
            training_seed=27611,
            device="cpu",
            selected_checkpoint_sha256=selection["sha256"],
            weights_sha256=op.weights_hash,
        )
        logical["bindings"] = bindings
        packed = codec.encode(logical)
        self.assertEqual(packed["storage_codec"], codec.FORMAT)
        snapshot, receipt = archive(packed, logical)
        s0 = dict(
            bindings, snapshot=receipt, restored_state_sha256=receipt["state_sha256"]
        )
        config = op.op.config
        with self.assertRaisesRegex(ValueError, "unmatched model payload"):
            restore(*args, config, weights, snapshot[:-1], selection=selection, s0=s0)
        with self.assertRaisesRegex(ValueError, "bindings"):
            restore(
                *args,
                config,
                weights,
                snapshot,
                selection=selection,
                s0=dict(s0, route="foreign"),
            )
        result = restore(*args, config, weights, snapshot, selection=selection, s0=s0)
        self.assertEqual(result.state_hash(), receipt["state_sha256"])
        self.assertEqual(op.live(), result.live())
        self.assertEqual(result.live()["0"]["neighbors"], list(range(32, 22, -1)))
