"""Bounded CPU TGAT / DyGFormer adapters and complete history snapshots."""

from bisect import bisect_right

import numpy as np
import torch
from torch import nn

from .common import Event
from .dyglib.modules import MergeLayer
from .encoders import ExactDyGFormer, ExactTGAT

# Only committed immutable empty rows are shared. The first endpoint incidence
# installs a private list before append or ordered insertion.
EMPTY_INCIDENCES = ()


def network(model_id, cfg, node_features, edge_features, sampler):
    if model_id not in ("M4", "M5") or cfg["model_id"] != model_id:
        raise ValueError("history model/configuration identity mismatch")
    args = {k: cfg[k] for k in ("time_feat_dim", "num_layers", "num_heads", "dropout")}
    if model_id == "M4":
        factory = ExactTGAT
    else:
        factory = ExactDyGFormer
        args.update(
            {
                k: cfg[k]
                for k in (
                    "channel_embedding_dim",
                    "patch_size",
                    "max_input_sequence_length",
                )
            }
        )
    d = cfg["node_feat_dim"]
    with torch.random.fork_rng(devices=[]):
        torch.random.default_generator.manual_seed(cfg["seed"])
        backbone = factory(node_features, edge_features, sampler, **args, device="cpu")
        return nn.Sequential(backbone, MergeLayer(d, d, d, 1)).eval()


def zero_node_network(model_id, cfg, edges, device):
    """Construct the native layers at their unchanged width with one constant row."""
    row = np.zeros((1, cfg["node_feat_dim"]), dtype=np.float32)
    modules = network(model_id, cfg, row, edges, None).to(device)
    modules[0].expand_constant_nodes(cfg["num_nodes"] + 1, device)
    return modules


def append_event(event, events, ordinals, index, cfg, *, indexed=False):
    if not isinstance(event, Event):
        raise TypeError("history updates require a validated model Event")
    if event.eid in events:
        raise ValueError(f"duplicate stable event ID {event.eid}")
    if (
        max(event.src, event.dst) >= cfg["num_nodes"]
        or len(event.feature) != cfg["raw_msg_dim"]
    ):
        raise ValueError(
            "history event does not match node catalog or raw feature width"
        )
    events[event.eid] = event
    ordinals.append(event.eid)
    slot = len(ordinals)

    def order(item):
        eid = ordinals[item[0] - 1]
        return events[eid].tick, eid

    # DyGLib indexes both incidences of a physical interaction.
    for node, peer in ((event.src, event.dst), (event.dst, event.src)):
        entries = index[node]
        if entries is EMPTY_INCIDENCES:
            index[node] = entries = []
        item = (slot, peer)
        if not indexed:
            entries.append(item)
            entries.sort(key=order)
        elif not entries or order(entries[-1]) <= (event.tick, event.eid):
            entries.append(item)
        else:
            # bisect_right preserves the stable ordering of both self incidences.
            entries.insert(
                bisect_right(entries, (event.tick, event.eid), key=order), item
            )
