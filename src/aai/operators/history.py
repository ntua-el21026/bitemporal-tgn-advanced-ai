"""Differentiable DyGLib encoders on a request-local, lawful history view."""

import copy

import numpy as np

from .common import Operator
from .network import (
    EMPTY_INCIDENCES,
    append_event,
    zero_node_network,
)


def _encoder_device(module, inputs):
    return (inputs[0].to(module.w.weight.device),)


class HistoryOperator(Operator):
    # Execution controls are independent of scientific configuration and snapshots.
    index_history_reads = False

    def __init__(self, config, device):
        super().__init__(config, device)
        self.model = config["model_id"]
        self.edge_width = config["edge_model_dim"]
        if self.width > self.edge_width:
            raise ValueError("input exceeds the declared DyGLib feature carrier")
        edges = np.zeros((1, self.edge_width), dtype=np.float32)
        self.net = zero_node_network(self.model, config, edges, self.device)
        self.net.train()
        backbone = self.net[0]
        backbone.device = self.device
        backbone.time_encoder.register_forward_pre_hook(_encoder_device)
        self.components = {"head": "net.1.", "time": "net.0.time_encoder."}
        if self.model == "M4":
            self.components.update(
                attention="net.0.temporal_conv_layers.", merge="net.0.merge_layers."
            )
        else:
            backbone.neighbor_co_occurrence_encoder.device = self.device
            self.components.update(
                cooccurrence="net.0.neighbor_co_occurrence_encoder.",
                patch="net.0.projection_layer.",
                transformer="net.0.transformers.",
                output="net.0.output_layer.",
            )
        self.reset_temporal()

    def reset_temporal(self):
        self._reset_events()
        self.ordinals = []
        self._incidences = [EMPTY_INCIDENCES] * self.nodes
        self._index_exposed = False

    @property
    def index(self):
        """Preserve mutable native list rows when a caller explicitly requests them."""
        if not self._index_exposed:
            for node, row in enumerate(self._incidences):
                if row is EMPTY_INCIDENCES:
                    self._incidences[node] = []
            self._index_exposed = True
        return self._incidences

    @index.setter
    def index(self, rows):
        self._incidences = rows
        self._index_exposed = True

    def observe(self, event):
        append_event(
            event,
            self.events,
            self.ordinals,
            self._incidences,
            self.config,
            indexed=self.index_history_reads,
        )

    def _request_view(self, tick, interval):
        from .indexed import FeatureRows, IndexedView

        view = IndexedView(self, tick, interval)
        return view, FeatureRows(view)

    def score(self, source, candidates, tick, *, interval=False):
        self._query(source, candidates, tick, interval)
        reader = copy.copy(self.net[0])
        reader.neighbor_sampler, reader.edge_raw_features = self._scoring_view(
            tick, interval
        )
        if self.index_history_reads and self.device.type == "cpu":
            from .indexed import IndexedView

            if type(reader.neighbor_sampler) is IndexedView:
                reader.neighbor_sampler.native_sequence_inputs = self.model == "M5"
                reader.neighbor_sampler.native_tgat_inputs = self.model == "M4"
        n = len(candidates)
        src = np.full(n, source + 1, dtype=np.int64)
        dst = np.asarray(candidates, dtype=np.int64) + 1
        times = np.full(n, tick, dtype=np.int64)
        kwargs = (
            {"num_neighbors": self.config["num_neighbors"]}
            if self.model == "M4"
            else {}
        )
        endpoints = reader.compute_src_dst_node_temporal_embeddings(
            src, dst, times, **kwargs
        )
        return self.net[1](*endpoints).reshape(-1)

    def _scoring_view(self, tick, interval):
        return self._request_view(tick, interval)

    def detach(self):
        # The chronological history consists solely of immutable observed records.
        pass

    def export_temporal(self):
        return {"events": self._event_rows()}

    def import_temporal(self, state):
        events = self._rows(state, set())
        self.reset_temporal()
        for e in events:
            self.observe(e)
