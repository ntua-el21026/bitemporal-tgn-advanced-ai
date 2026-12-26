"""Deterministic CPU TGAT with request-local same-width reuse."""

import copy
from itertools import islice

import numpy as np
import torch

from ..evaluation import ScoreInput
from .encoders import ExactTGAT
from .history import HistoryOperator

POLICY = "m4-cpu-same-width-query-local-source-and-layer-inputs-v3"


def _chunk_widths(query):
    position = 0
    widths = []
    for lo, hi in query.chunks:
        if (
            type(lo) is not int
            or type(hi) is not int
            or lo != position
            or not lo < hi <= len(query.candidates)
        ):
            raise ValueError("Invalid ordered chunks")
        widths.append(hi - lo)
        position = hi
    if not widths or position != len(query.candidates) or query.padding != "none":
        raise ValueError("Expected complete unpadded candidate layout")
    return widths


def _frozen_query(query, widths, embed, head, by_width=None):
    """Both endpoint inputs retain their native row order, width, dtype and strides."""
    if by_width is None:
        by_width = {}
    outputs = []
    for (lo, hi), width in zip(query.chunks, widths, strict=True):
        ticks = np.full(width, query.decision_time, dtype=np.int64)
        if width not in by_width:
            src = np.full(width, query.source + 1, dtype=np.int64)
            by_width[width] = embed(src, ticks)
        dst = np.asarray(query.candidates[lo:hi], dtype=np.int64) + 1
        chunk = head(by_width[width], embed(dst, ticks)).reshape(-1)
        if (
            chunk.shape != (width,)
            or chunk.dtype != torch.float32
            or not torch.isfinite(chunk).all()
        ):
            raise ValueError("Invalid fixed-layout scores")
        outputs.append(chunk)
    return torch.cat(outputs)


def _embedding_levels(
    reader, nodes, ticks, depth, neighbors, inclusive, zeros, edges_by_shape, padding
):
    """Yield each native layer for this ordered batch on this single frozen view."""
    # An entire native child batch may consist of padding. Its depth-one
    # inputs are identical across independent destination chunks of this
    # width. Neither row count nor attention reduction shape changes.
    padded_child = (
        depth == 1
        and depth < reader.num_layers
        and not inclusive
        and not nodes.any()
        and not ticks.any()
    )
    if padded_child and len(nodes) in padding:
        yield from padding[len(nodes)]
        return
    raw = reader.node_feature_values[torch.from_numpy(nodes)]
    yield raw
    if not depth:
        return
    view = reader.neighbor_sampler
    peers, slots, clocks = view.recent(nodes, ticks, neighbors, inclusive)
    encoded = reader.time_encoder(view.elapsed(ticks, clocks))
    # RequestedHistoryOperator gathers from a single immutable expanded row.
    # Retain the first ordinary contiguous gather at each native shape.
    if edges_by_shape is None:
        edges = reader.edge_raw_features[torch.from_numpy(slots)]
    else:
        edges = edges_by_shape.get(slots.shape)
        if edges is None:
            edges = reader.edge_raw_features[torch.from_numpy(slots)]
            edges_by_shape[slots.shape] = edges
    width = len(nodes)
    if width not in zeros:
        zeros[width] = reader.time_encoder(torch.zeros((width, 1)))
    center = raw
    # The same child node IDs and clocks supply each parent layer. Preserve
    # every row, including repeats and padding, and its original GEMM shape.
    children = _embedding_levels(
        reader,
        peers.ravel(),
        clocks.ravel(),
        depth - 1,
        neighbors,
        False,
        zeros,
        edges_by_shape,
        padding,
    )
    for layer, child in enumerate(children):
        attended, _ = reader.temporal_conv_layers[layer](
            center,
            zeros[width],
            child.reshape(width, neighbors, reader.node_feat_dim),
            encoded,
            edges,
            peers,
        )
        center = reader.merge_layers[layer](attended, raw)
        if padded_child:
            padding[len(nodes)] = (raw, center)
        yield center


def score_frozen_query(operator, query, *, interval, _source_embeddings=None):
    """Score one immutable N01 layout; scope ends before the caller can observe another event."""
    if (
        type(operator) is not HistoryOperator
        or operator.model != "M4"
        or type(operator.net[0]) is not ExactTGAT
        or operator.device.type != "cpu"
        or torch.is_grad_enabled()
        or any(module.training for module in operator.modules())
        or torch.get_num_threads() != 1
        or not torch.are_deterministic_algorithms_enabled()
        or torch.is_autocast_enabled("cpu")
        or torch.get_float32_matmul_precision() != "highest"
        or torch.get_default_dtype() != torch.float32
        or any(
            p.device.type != "cpu" or p.dtype != torch.float32
            for p in operator.parameters()
        )
    ):
        raise ValueError(
            "Expected the deterministic single-thread FP32 frozen CPU TGAT contract"
        )
    if type(query) is not ScoreInput:
        raise TypeError("Expected only the scorer-facing query")
    widths = _chunk_widths(query)
    operator._query(query.source, query.candidates, query.decision_time, interval)
    reader = copy.copy(operator.net[0])
    reader.neighbor_sampler, reader.edge_raw_features = operator._scoring_view(
        query.decision_time, interval
    )

    zeros, padding = {}, {}
    edges_by_shape = None
    active_width = None

    def embed(nodes, times):
        nonlocal active_width
        if len(nodes) != active_width:
            # The native short tail needs its own computations. Release the
            # wider contiguous feature matrices before allocating that tail.
            if edges_by_shape is not None:
                edges_by_shape.clear()
            padding.clear()
            active_width = len(nodes)
        if getattr(reader.neighbor_sampler, "cpu_tensor_inputs", False):
            levels = _embedding_levels(
                reader,
                nodes,
                times,
                reader.num_layers,
                operator.config["num_neighbors"],
                interval,
                zeros,
                edges_by_shape,
                padding,
            )
            return next(islice(levels, reader.num_layers, None))
        return reader.compute_node_temporal_embeddings(
            node_ids=nodes,
            node_interact_times=times,
            current_layer_num=reader.num_layers,
            num_neighbors=operator.config["num_neighbors"],
        )

    return _frozen_query(query, widths, embed, operator.net[1], _source_embeddings)
