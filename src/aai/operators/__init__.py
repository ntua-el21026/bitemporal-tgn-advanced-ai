"""CPU-only P-core operators. Import only from a model-enabled worker process.

The frozen operators adapt M. A. Peppas's production mappings and live
checks. See NOTICE.md for scientific provenance and third-party notices.
"""

import io
import random
from collections import Counter
from copy import deepcopy
from functools import partial
from hashlib import sha256

import numpy as np
import torch

from ..design import require
from ..evaluation import ScoreInput
from . import access, codec
from .common import Event
from .fingerprints import fingerprint, rng_state, set_rng
from .graph import TemporalGraphOperator
from .history import HistoryOperator
from .indexed import cooccurrence_counts
from .jodie import JodieOperator
from .live import disjoint, fork_memo, privatize, score_guard, witness
from .message_trace import observe_messages
from .tgat import score_frozen_query

__all__ = ["Event", "Frozen", "configure_cpu", "generated", "restore"]

_WIDTHS = {"collegemsg": 1, "mooc": 4, "wikipedia": 172}
_GRAPH = {
    "memory_dim": 100,
    "time_dim": 100,
    "embedding_dim": 100,
    "neighbors": 10,
    "numerical_policy": "pcore-temporal-rne32-v1",
}
_HISTORY = {
    "node_feat_dim": 172,
    "edge_model_dim": 172,
    "time_feat_dim": 100,
    "num_layers": 2,
    "num_heads": 2,
    "dropout": 0.1,
}
_LAYERS = {
    "M1": _GRAPH,
    "M2": {"embedding_dim": 128},
    "M3": _GRAPH,
    "M4": {**_HISTORY, "num_neighbors": 20},
    "M5": {
        **_HISTORY,
        "patch_size": 1,
        "max_input_sequence_length": 32,
        "channel_embedding_dim": 50,
    },
}
_CODEC = "complete-torch-frozen-state-v1"


def configure_cpu():
    """Establish the registered process-wide numerical path in an isolated worker."""
    if torch.get_num_interop_threads() != 1:
        torch.set_num_interop_threads(1)
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    torch.set_float32_matmul_precision("highest")
    torch.backends.cudnn.allow_tf32 = False
    torch.set_default_dtype(torch.float32)
    _cpu()


def _cpu():
    require(
        torch.get_num_threads() == torch.get_num_interop_threads() == 1
        and torch.are_deterministic_algorithms_enabled()
        and not torch.is_deterministic_algorithms_warn_only_enabled()
        and torch.get_float32_matmul_precision() == "highest"
        and not torch.backends.cudnn.allow_tf32
        and not torch.is_autocast_enabled("cpu")
        and torch.get_default_dtype() == torch.float32,
        "CPU inference numerical path",
    )


def _architecture(model, dataset):
    require(
        model in _LAYERS
        and dataset in _WIDTHS
        and (
            model in ("M1", "M3")
            or model == "M2"
            and dataset != "collegemsg"
            or model in ("M4", "M5")
            and dataset == "collegemsg"
        ),
        "diagnostic CPU route",
    )
    return {
        "model_id": model,
        "raw_msg_dim": _WIDTHS[dataset],
        "dtype": "float32",
        "ticks_per_second": 1 if dataset == "collegemsg" else 1_000_000,
        **_LAYERS[model],
    }


@torch.no_grad()
def _build(model, dataset, seed, config, weights=None):
    _cpu()
    expected = _architecture(model, dataset)
    require(
        type(seed) is int
        and "state_layout" not in config
        and all(
            type(config[k]) is type(v) and config[k] == v for k, v in expected.items()
        ),
        "model architecture, scale or feature path",
    )
    factory = {
        "M1": TemporalGraphOperator,
        "M3": TemporalGraphOperator,
        "M2": JodieOperator,
        "M4": HistoryOperator,
        "M5": HistoryOperator,
    }[model]
    with torch.random.fork_rng(devices=[]):
        torch.random.default_generator.manual_seed(seed)
        op = privatize(factory(dict(config, seed=seed), "cpu"))
    if weights is not None:
        op.load_weights(weights)
    if isinstance(op, TemporalGraphOperator):
        # The empty frozen bank must not go through a training-to-eval flush.
        op.bounded_tgb = op.frozen_owned_updates = True
        op.training = op.memory.training = False
    if isinstance(op, HistoryOperator):
        op.index_history_reads = True
        if model == "M5":
            encoder = op.net[0].neighbor_co_occurrence_encoder
            encoder.count_nodes_appearances = partial(
                cooccurrence_counts, device=op.device
            )
    op.eval()
    if isinstance(op, JodieOperator):
        op.direct_targets = op.frozen_row_updates = True
        op.reset_temporal()
    op.requires_grad_(False)
    return op


def generated(model, dataset, seed, nodes, destinations):
    """Fresh, untrained CPU instance, ineligible for a production decision."""
    configure_cpu()
    random.seed(seed)
    np.random.seed(seed)
    torch.random.default_generator.manual_seed(seed)
    config = {**_architecture(model, dataset), "num_nodes": nodes}
    if model == "M2":
        items = sorted(destinations)
        config.update(
            user_ids=sorted(set(range(nodes)) - set(items)),
            item_ids=items,
            scaler={
                "origin_tick": 0,
                "provenance": "declared synthetic fixture constants",
                "user_mean_plus_one_seconds": 1.0,
                "user_std_seconds": 1.0,
                "item_mean_plus_one_seconds": 1.0,
                "item_std_seconds": 1.0,
            },
        )
    op = _build(model, dataset, seed, config)
    return Frozen(
        op, dataset, {"generated": True, "training_seed": seed, "device": "cpu"}
    )


class Frozen:
    """One owner per trajectory. A calling process must not interleave unrelated RNG work."""

    def __init__(self, op, dataset, bindings):
        self.op = op
        self.dataset = dataset
        self.bindings = deepcopy(bindings)
        initial = witness(op)
        self.weights_hash = initial.weights
        self._rng = initial.rng
        self._context = fingerprint((op.config, self.bindings, dataset))

    @property
    def nodes(self):
        return self.op.nodes

    @property
    def events(self):
        return self.op.events

    def _checked(self, live):
        _cpu()
        require(
            live.weights == self.weights_hash
            and live.rng == self._rng
            and self._context
            == fingerprint((self.op.config, self.bindings, self.dataset)),
            "frozen weights, random generators or context changed",
        )
        return live.pin

    def identity(self):
        return self._checked(witness(self.op))

    def live(self):
        """Observe actual stores before any export can reconstruct derived indexes."""
        self.identity()
        return access.components(self.op)

    def fork(self):
        return self.fork_with_identity()[0]

    @torch.no_grad()
    def fork_with_identity(self):
        """Check storage ranges and mutable ownership on both sides of detachment."""
        pin = self.identity()
        child = deepcopy(self, fork_memo(self.op))
        disjoint(self.op, child.op)
        require(pin == self.identity() == child.identity(), "detached owner changed")
        return child, pin

    def _traced_components(self, owners):
        """Collect physical incidences during the independent live index scan."""
        incidence = {n: [] for n in owners}
        self._checked(witness(self.op, incidence=incidence))
        return access.components(self.op, owners, incidence=incidence)

    @torch.no_grad()
    def step(self, event, trace=False):
        _cpu()
        e = Event(
            event.eid, event.src, event.dst, event.tick, event.available, event.feature
        )
        require(
            e.eid > 0 and (self.dataset != "collegemsg" or e.feature == (0.0,)),
            "physical identity or CollegeMsg carrier",
        )
        read = access.dependencies(self.op, event=e)
        if trace:
            owners = set(read["reads"]) | set(read["writes"])
            read.update(before=self._traced_components(owners), rng_before=self._rng)
        if isinstance(self.op, JodieOperator):
            self.op.observe(e, smoothness=False)
        elif trace and isinstance(self.op, TemporalGraphOperator):
            with observe_messages(self.op, e) as rows:
                self.op.observe(e)
            read["message_inputs"] = rows
        else:
            self.op.observe(e)
        if trace:
            after = self._traced_components(owners)
            evicted = {}
            for owner, row in after.items():
                old = Counter(read["before"][owner].get("neighbors", ()))
                lost = old - Counter(row.get("neighbors", ()))
                if lost:
                    evicted[owner] = list(lost.elements())
            read.update(after=after, rng_after=self._rng, evicted=evicted)
            access.update_witness(self.op, e, read)
        return read

    @torch.no_grad()
    def score(self, query):
        """Return exact FP32 values and read witnesses. No evaluator labels enter this call."""
        require(
            type(query) is ScoreInput
            and query.padding == "none"
            and query.chunks
            == tuple(
                (i, min(i + 32, len(query.candidates)))
                for i in range(0, len(query.candidates), 32)
            )
            and query.candidates,
            "expected complete fixed-layout ScoreInput",
        )
        op = self.op
        before = score_guard(op)
        self._checked(before[0])
        try:
            with access.observe_retrieval() as lookups:
                if isinstance(op, JodieOperator):
                    values = op.score_frozen_chunks(query, interval=False)
                elif isinstance(op, HistoryOperator) and op.model == "M4":
                    values = score_frozen_query(op, query, interval=False).tolist()
                else:
                    values = []
                    for lo, hi in query.chunks:
                        out = op.score(
                            query.source, query.candidates[lo:hi], query.decision_time
                        )
                        require(
                            out.shape == (hi - lo,)
                            and out.dtype == torch.float32
                            and bool(torch.isfinite(out).all()),
                            "invalid FP32 outputs",
                        )
                        values.extend(out.tolist())
                read = access.dependencies(op, query=query, lookups=lookups)
        finally:
            require(
                before == score_guard(op), "score mutated live state, storage or RNG"
            )
        return tuple(values), read

    def _state(self):
        self.identity()
        return {
            "codec": _CODEC,
            "bindings": self.bindings,
            "weights": self.op.weight_state(),
            "temporal": self.op.export_temporal(),
            "rng": rng_state("cpu"),
        }

    def state_hash(self):
        """Exact producer logical fingerprint, including original RNG and weight words."""
        return fingerprint(self._state())

    def dump(self):
        pin = self.identity()
        out = io.BytesIO()
        torch.save(
            {
                "context": self._context,
                "pin": pin,
                "state": codec.encode(self._state()),
            },
            out,
        )
        require(pin == self.identity(), "checkpoint changed owner")
        return out.getvalue()

    def resume(self, blob):
        """Restore only an authenticated worker checkpoint with this same initial owner."""
        self.identity()
        archive = _load(blob)
        require(archive["context"] == self._context, "foreign checkpoint")
        saved = codec.decode(archive["state"])
        require(
            saved["bindings"] == self.bindings
            and saved["codec"] == _CODEC
            and fingerprint(saved["weights"]) == self.weights_hash
            and fingerprint(saved["rng"]) == self._rng,
            "wrong checkpoint context",
        )
        child = self.fork()
        child.op.import_temporal(saved["temporal"])
        require(child.identity() == archive["pin"], "checkpoint restoration differs")
        return child


def _load(blob):
    require(type(blob) is bytes, "weights-only bytes required")
    # PyG registers custom globals at import. These archives use none of
    # them. The worker exclusively owns the process and restores prior settings.
    prior = torch.serialization.get_safe_globals()
    torch.serialization.clear_safe_globals()
    try:
        return torch.load(io.BytesIO(blob), map_location="cpu", weights_only=True)
    finally:
        torch.serialization.add_safe_globals(prior)


def restore(model, dataset, seed, config, weights, snapshot, *, selection, s0):
    """Install verified raw payloads under accepted training and state receipts.

    Admission owns the trusted receipt chain. No returned operator by itself
    constitutes a course admission.
    """
    configure_cpu()
    marker = s0["snapshot"]
    for raw, ref in ((weights, selection), (snapshot, marker)):
        require(
            type(raw) is bytes
            and len(raw) == ref["bytes"]
            and sha256(raw).hexdigest() == ref["sha256"],
            "unmatched model payload",
        )
    chosen = _load(weights)
    require(
        fingerprint(chosen) == selection["state_sha256"]
        and chosen["step"] == selection["optimizer_step"]
        and fingerprint(chosen["weights"]) == s0["weights_sha256"]
        and selection["sha256"] == s0["selected_checkpoint_sha256"],
        "selected checkpoint",
    )
    del chosen
    state = codec.decode(_load(snapshot))
    names = (
        "plan_sha256",
        "target",
        "s0_target",
        "route",
        "training_seed",
        "training_result_sha256",
        "training_selection_sha256",
        "training_source_sha256",
        "source_sha256",
        "weights_sha256",
        "selected_checkpoint_sha256",
        "dataset_sha256",
        "feature_transform_id",
        "device",
        "environment_sha256",
    )
    bindings = {key: s0[key] for key in names}
    require(
        set(state) == {"codec", "bindings", "weights", "temporal", "rng"}
        and state["codec"] == _CODEC
        and bindings == state["bindings"]
        and bindings["device"] == "cpu"
        and bindings["training_seed"] == seed
        and fingerprint(state["weights"]) == bindings["weights_sha256"]
        and fingerprint(state) == marker["state_sha256"] == s0["restored_state_sha256"],
        "S0 logical state or bindings",
    )
    op = _build(model, dataset, seed, config, state["weights"])
    op.import_temporal(state["temporal"])
    prior = rng_state("cpu")
    try:
        set_rng(state["rng"], "cpu")
        restored = Frozen(op, dataset, bindings)
        require(restored.state_hash() == marker["state_sha256"], "installed S0 differs")
        return restored
    except BaseException:
        set_rng(prior, "cpu")
        raise
