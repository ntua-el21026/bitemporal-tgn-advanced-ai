"""DyGLib operators with P-core visibility, integer temporal indexes and seconds encoding."""

import numpy as np
import torch

from .dyglib.dygformer import DyGFormer
from .dyglib.tgat import TGAT


class _ConstantNodes:
    """One private FP32 row on the execution device, shared by shallow readers."""

    def __init__(self, row, count):
        self.values = row.expand(count, -1)

    def mutable(self):
        # A caller requesting the public native tensor may mutate any one row.
        # Detach the broadcast only on that explicit escape, including on readers.
        if self.values.stride(0) == 0:
            self.values = self.values.clone(memory_format=torch.contiguous_format)
        return self.values


class _NodeFeatures:
    @property
    def node_raw_features(self):
        bank = self._node_bank
        return bank.mutable() if isinstance(bank, _ConstantNodes) else bank

    @node_raw_features.setter
    def node_raw_features(self, value):
        self._node_bank = value

    @property
    def node_feature_values(self):
        """Internal read-only input for native-shaped advanced indexing."""
        bank = self._node_bank
        return bank.values if isinstance(bank, _ConstantNodes) else bank

    def expand_constant_nodes(self, count, device):
        # The pinned constructor copied only the single private row on CPU.
        # Transferring an already expanded tensor would allocate every logical row.
        self._node_bank = _ConstantNodes(self.node_raw_features.to(device), count)


class ExactTGAT(_NodeFeatures, TGAT):
    def compute_node_temporal_embeddings(
        self,
        node_ids,
        node_interact_times,
        current_layer_num,
        num_neighbors=20,
        *,
        root_cutoff=True,
        _center_inputs=None,
    ):
        raw = self.node_feature_values[torch.from_numpy(node_ids)]
        if current_layer_num == 0:
            return raw
        view = self.neighbor_sampler
        layer = current_layer_num - 1
        if (
            layer
            and _center_inputs is None
            and getattr(view, "native_tgat_inputs", False)
        ):
            # The center recursion visits the same endpoints, clocks and cutoff.
            # This list belongs only to that call chain. Child neighborhoods,
            # learned encodings, dropout and gradient graphs are independent.
            _center_inputs = []
        if (
            layer == 0
            and isinstance(self._node_bank, _ConstantNodes)
            and not raw.requires_grad
        ):
            # The depth-zero center is exactly this same native gather. No
            # parameter or differentiable input participates in a constant gather.
            center = raw
        else:
            center = self.compute_node_temporal_embeddings(
                node_ids,
                node_interact_times,
                layer,
                num_neighbors,
                root_cutoff=root_cutoff,
                _center_inputs=_center_inputs,
            )
        if _center_inputs:
            peers, clocks, elapsed, edges = _center_inputs[0]
        else:
            peers, slots, clocks = view.recent(
                node_ids,
                node_interact_times,
                num_neighbors,
                root_cutoff and view.interval,
            )
        neighbor = self.compute_node_temporal_embeddings(
            peers.ravel(), clocks.ravel(), layer, num_neighbors, root_cutoff=False
        ).reshape(len(node_ids), num_neighbors, self.node_feat_dim)
        if not _center_inputs:
            elapsed = view.elapsed(node_interact_times, clocks)
        encoded = self.time_encoder(elapsed)
        zero = self.time_encoder(torch.zeros((len(node_ids), 1)))
        if not _center_inputs:
            edges = self.edge_raw_features[torch.from_numpy(slots)]
            if _center_inputs is not None and not edges.requires_grad:
                _center_inputs.append((peers, clocks, elapsed, edges))
        attended, _ = self.temporal_conv_layers[layer](
            center,
            zero,
            neighbor,
            encoded,
            edges,
            peers,
        )
        return self.merge_layers[layer](attended, raw)


class ExactDyGFormer(_NodeFeatures, DyGFormer):
    def pad_sequences(
        self,
        node_ids,
        node_interact_times,
        nodes_neighbor_ids_list,
        nodes_edge_ids_list,
        nodes_neighbor_times_list,
        patch_size=1,
        max_input_sequence_length=256,
    ):
        if getattr(self.neighbor_sampler, "cpu_tensor_inputs", False):
            assert max_input_sequence_length > 1
            limit = max_input_sequence_length - 1
            # The native routine exposes truncation on the caller's mutable
            # peer/slot lists. Indexed requests normally arrive pre-truncated.
            longest = 0
            for i, peers_in in enumerate(nodes_neighbor_ids_list):
                assert (
                    len(peers_in)
                    == len(nodes_edge_ids_list[i])
                    == len(nodes_neighbor_times_list[i])
                )
                if len(peers_in) > limit:
                    nodes_neighbor_ids_list[i] = peers_in[-limit:]
                    nodes_edge_ids_list[i] = nodes_edge_ids_list[i][-limit:]
                longest = max(longest, len(nodes_neighbor_ids_list[i]))
            length = 1 + longest
            length += -length % patch_size
            peers = np.zeros((len(node_ids), length), dtype=np.int64)
            slots = np.zeros_like(peers)
            ordered_clocks = getattr(
                self.neighbor_sampler, "native_sequence_inputs", False
            )
            if ordered_clocks:
                times = np.zeros_like(peers)
            peers[:, 0] = node_ids
            for i, (p, s) in enumerate(
                zip(nodes_neighbor_ids_list, nodes_edge_ids_list, strict=True)
            ):
                count = len(p)
                if count:
                    peers[i, 1 : count + 1], slots[i, 1 : count + 1] = p, s
                    if ordered_clocks:
                        # The private indexed lookup returns clocks in the same
                        # signed-int64 suffix order as these physical slots.
                        times[i, 1 : count + 1] = nodes_neighbor_times_list[i][-count:]
            if not ordered_clocks:
                # Public callers may supply independent or mutated timestamp arrays.
                times = self.neighbor_sampler.slot_times[slots]
            times[:, 0] = node_interact_times
            return peers, slots, times
        # Apply the native truncation and batch-dependent padding to the IDs.
        # Its timestamp buffer is float32; reconstruct actual times from integer slots.
        peers, slots, _ = super().pad_sequences(
            node_ids,
            np.zeros_like(node_interact_times),
            nodes_neighbor_ids_list,
            nodes_edge_ids_list,
            [np.zeros_like(t) for t in nodes_neighbor_times_list],
            patch_size=patch_size,
            max_input_sequence_length=max_input_sequence_length,
        )
        times = self.neighbor_sampler.slot_times[slots].copy()
        times[:, 0] = node_interact_times
        return peers, slots, times

    def get_features(
        self,
        node_interact_times,
        padded_nodes_neighbor_ids,
        padded_nodes_edge_ids,
        padded_nodes_neighbor_times,
        time_encoder,
    ):
        node_ids = torch.from_numpy(padded_nodes_neighbor_ids)
        edge_ids = torch.from_numpy(padded_nodes_edge_ids)
        delta = self.neighbor_sampler.elapsed(
            node_interact_times, padded_nodes_neighbor_times
        )
        encoded = time_encoder(delta)
        encoded[node_ids == 0] = 0
        return (
            self.node_feature_values[node_ids],
            self.edge_raw_features[edge_ids],
            encoded,
        )

    def get_patches(
        self,
        padded_nodes_neighbor_node_raw_features,
        padded_nodes_edge_raw_features,
        padded_nodes_neighbor_time_features,
        padded_nodes_neighbor_co_occurrence_features=None,
        patch_size=1,
    ):
        features = (
            padded_nodes_neighbor_node_raw_features,
            padded_nodes_edge_raw_features,
            padded_nodes_neighbor_time_features,
            padded_nodes_neighbor_co_occurrence_features,
        )
        if (
            getattr(self.neighbor_sampler, "cpu_tensor_inputs", False)
            and not self.training
            and not torch.is_grad_enabled()
            and all(x is not None and x.is_contiguous() for x in features)
        ):
            # Each native stack joins successive, disjoint slices of the same
            # contiguous sequence. The following four projections only read it.
            batch, length, _ = features[0].shape
            assert length % patch_size == 0
            return tuple(
                x.view(batch, length // patch_size, patch_size * x.size(2))
                for x in features
            )
        return super().get_patches(*features, patch_size=patch_size)
