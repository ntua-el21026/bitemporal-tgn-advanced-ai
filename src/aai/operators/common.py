"""Typed physical inputs, clocks and state shared by frozen CPU operators."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass

import torch
from torch import nn

FP32_MAX = torch.finfo(torch.float32).max


def integer_tick(value, name):
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError(f"{name} requires exact integers in the signed 64-bit range")
    return value


def tick_scale(value):
    if integer_tick(value, "tick scale") <= 0:
        raise ValueError("tick scale must be positive")
    return value


@dataclass(frozen=True, slots=True)
class Event:
    eid: int
    src: int
    dst: int
    tick: int
    available: int
    feature: tuple

    def __post_init__(self):
        for field in ("eid", "src", "dst", "tick", "available"):
            integer_tick(getattr(self, field), field)
        if min(self.src, self.dst) < 0 or self.available < self.tick:
            raise ValueError("invalid endpoint or availability")
        if not isinstance(self.feature, (tuple, list)):
            raise TypeError("feature must be a sequence of numbers")
        if any(
            type(v) not in (int, float) or not -FP32_MAX <= v <= FP32_MAX
            for v in self.feature
        ):
            raise ValueError("features must be finite and representable in float32")
        object.__setattr__(self, "feature", tuple(self.feature))

    @property
    def event_id(self):
        return self.eid

    def __deepcopy__(self, memo):
        # Validated scalar and tuple fields are immutable.
        return self

    @classmethod
    def from_row(cls, row):
        return cls(*row)

    def row(self):
        return [
            self.eid,
            self.src,
            self.dst,
            self.tick,
            self.available,
            list(self.feature),
        ]


class ObservedEvents(Mapping):
    """Insertion-ordered, append-only physical events with derived cutoff extrema."""

    def __init__(self):
        self._by_id = {}
        self.extrema = None

    def __getitem__(self, eid):
        return self._by_id[eid]

    def __iter__(self):
        return iter(self._by_id)

    def __len__(self):
        return len(self._by_id)

    def __contains__(self, eid):
        return eid in self._by_id

    def values(self):
        return self._by_id.values()

    def items(self):
        return self._by_id.items()

    def copy(self):
        clone = ObservedEvents()
        clone._by_id = self._by_id.copy()
        clone.extrema = self.extrema
        return clone

    def clear(self):
        self._by_id.clear()
        self.extrema = None

    def __setitem__(self, eid, event):
        if eid != event.eid or eid in self._by_id:
            raise ValueError(
                "physical event insertion requires a new, matching stable ID"
            )
        extrema = self.extrema
        if extrema is None:
            extrema = (event.tick, event.available)
        else:
            extrema = (max(extrema[0], event.tick), max(extrema[1], event.available))
        self._by_id[eid] = event
        self.extrema = extrema


class Operator(nn.Module):
    # Qualification may run the original predicate on the same operator and state.
    reference_cutoff = False

    def __init__(self, config, device):
        super().__init__()
        self.config = deepcopy(config)
        self.device = torch.device(device)
        self.nodes = integer_tick(config["num_nodes"], "catalog size")
        self.width = integer_tick(config["raw_msg_dim"], "feature width")
        self.scale = tick_scale(config["ticks_per_second"])
        if self.nodes < 2 or self.width < 1:
            raise ValueError(
                "expected a nonempty catalog and explicit feature representation"
            )
        self._reset_events()

    def _reset_events(self):
        self.events = ObservedEvents()

    def _event(self, event):
        if not isinstance(event, Event):
            raise TypeError("expected a validated Event")
        if event.eid in self.events or max(event.src, event.dst) >= self.nodes:
            raise ValueError("duplicate physical ID or endpoint outside catalog")
        if len(event.feature) != self.width:
            raise ValueError("event feature width disagrees with transform contract")

    def _query(self, source, candidates, tick, interval):
        integer_tick(tick, "decision tick")
        if type(interval) is not bool or not len(candidates):
            raise ValueError(
                "expected an explicit cutoff and nonempty candidate layout"
            )
        if any(
            type(n) is not int or not 0 <= n < self.nodes for n in (source, *candidates)
        ):
            raise ValueError("query outside declared catalog")
        if self.reference_cutoff:
            self._check_cutoff_reference(tick, interval)
        else:
            self._check_cutoff(tick, interval)

    def _check_cutoff(self, tick, interval):
        extrema = self.events.extrema
        if extrema is None:
            return
        latest_tick, latest_availability = extrema
        if (
            latest_availability > tick
            or latest_tick > tick
            or (latest_tick == tick and not interval)
        ):
            raise ValueError(
                "temporal state includes an event beyond the decision boundary"
            )

    def _check_cutoff_reference(self, tick, interval):
        if any(
            e.available > tick or e.tick > tick or (e.tick == tick and not interval)
            for e in self.events.values()
        ):
            raise ValueError(
                "temporal state includes an event beyond the decision boundary"
            )

    def long(self, values):
        return torch.tensor(values, dtype=torch.long, device=self.device)

    def floats(self, values):
        return torch.tensor(values, dtype=torch.float32, device=self.device)

    def _event_rows(self):
        return [e.row() for e in self.events.values()]

    @staticmethod
    def _export_tensor(value):
        """Own one independent CPU tensor in a serialized temporal snapshot."""
        return value.detach().to("cpu", copy=True)

    def _rows(self, state, required):
        if set(state) != {"events", *required}:
            raise ValueError("incomplete temporal checkpoint fields")
        events = [Event.from_row(row) for row in state["events"]]
        if len({e.eid for e in events}) != len(events):
            raise ValueError("duplicate physical identity in temporal checkpoint")
        if any(
            max(e.src, e.dst) >= self.nodes or len(e.feature) != self.width
            for e in events
        ):
            raise ValueError("temporal checkpoint event schema mismatch")
        return events

    def restored(self, state, name, like):
        v = state[name]
        if (
            not isinstance(v, torch.Tensor)
            or v.shape != like.shape
            or v.dtype != like.dtype
            or (
                (v.is_floating_point() or v.is_complex())
                and not torch.isfinite(v).all()
            )
        ):
            raise ValueError(f"invalid temporal checkpoint tensor {name}")
        return v.detach().to(self.device, copy=True)

    def weight_state(self):
        # The maintained operators have no learned running statistics. TGB's
        # registered memory, clocks and scratch belong to the resume state.
        return {n: p.detach().to("cpu", copy=True) for n, p in self.named_parameters()}

    @torch.no_grad()
    def load_weights(self, state):
        params = dict(self.named_parameters())
        if state.keys() != params.keys():
            raise ValueError("selected checkpoint weight names do not match")
        values = {n: self.restored(state, n, p) for n, p in params.items()}
        for n, v in values.items():
            params[n].copy_(v)
