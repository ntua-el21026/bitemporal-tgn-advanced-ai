"""Coupled original JODIE with chronological training-only role scaling."""

import math
import re
from types import SimpleNamespace
from typing import ClassVar

import torch
from torch.nn import functional as F

from .common import ObservedEvents, Operator, integer_tick
from .native_jodie import JODIE


class JodieOperator(Operator):
    direct_targets = False
    frozen_row_updates = False
    components: ClassVar = {
        "user update": "net.user_rnn.",
        "item update": "net.item_rnn.",
        "projection": "net.embedding_layer.",
        "regression": "net.prediction_layer.",
        "user initialization": "net.initial_user_embedding",
        "item initialization": "net.initial_item_embedding",
    }

    def __init__(self, config, device):
        super().__init__(config, device)
        self.users = {v: i for i, v in enumerate(config["user_ids"])}
        self.items = {v: i for i, v in enumerate(config["item_ids"])}
        if (
            not self.users
            or not self.items
            or self.users.keys() & self.items.keys()
            or len(self.users) != len(config["user_ids"])
            or len(self.items) != len(config["item_ids"])
            or any(
                type(v) is not int or not 0 <= v < self.nodes
                for v in (*self.users, *self.items)
            )
        ):
            raise ValueError("invalid JODIE role catalogs")
        if config.get("dataset") in {
            "googlelocal",
            "email-eu",
            "collegemsg",
            "highschool2013",
        }:
            raise ValueError("original JODIE excluded under the role/capacity contract")
        self.scaler = config["scaler"]
        provenance = self.scaler.get("provenance")
        if provenance == "bounded chronological training only":
            if not re.fullmatch(
                r"[0-9a-f]{64}", self.scaler.get("fit_input_sha256", "")
            ):
                raise ValueError(
                    "training-only role scaler requires the fitted input identity"
                )
        elif provenance != "declared synthetic fixture constants":
            raise ValueError(
                "role scaler requires an identified training partition or synthetic constants"
            )
        for role in ("user", "item"):
            if not (
                math.isfinite(self.scaler[role + "_mean_plus_one_seconds"])
                and math.isfinite(self.scaler[role + "_std_seconds"])
                and self.scaler[role + "_std_seconds"] > 0
            ):
                raise ValueError("invalid role scale")
        self.origin = integer_tick(self.scaler["origin_tick"], "JODIE scaler origin")
        self.d = config["embedding_dim"]
        self.dummy = len(self.items)
        self.net = JODIE(
            SimpleNamespace(model="jodie", embedding_dim=self.d),
            self.width,
            len(self.users),
            self.dummy + 1,
        )
        with torch.no_grad():
            for p in (self.net.initial_user_embedding, self.net.initial_item_embedding):
                p.copy_(F.normalize(torch.rand_like(p), dim=0))
        self.net.to(self.device)
        self.reset_temporal()

    def reset_temporal(self):
        self._reset_events()
        self.user_bank = self.net.initial_user_embedding.repeat(len(self.users), 1)
        self.item_bank = self.net.initial_item_embedding.repeat(self.dummy + 1, 1)
        self.user_clock = [self.origin] * len(self.users)
        self.item_clock = [self.origin] * (self.dummy + 1)
        self.previous = [self.dummy] * len(self.users)

    def _time(self, role, tick, last):
        seconds = integer_tick(tick - last, "JODIE signed role delta") / self.scale
        return self.floats(
            [
                [
                    (seconds + 1 - self.scaler[role + "_mean_plus_one_seconds"])
                    / self.scaler[role + "_std_seconds"]
                ]
            ]
        )

    def _prediction(self, source, tick):
        u = self.users[source]
        prev = self.previous[u]
        projected = self.net(
            self.user_bank[u : u + 1],
            None,
            self._time("user", tick, self.user_clock[u]),
            select="project",
        )
        dyn = torch.cat((projected, self.item_bank[prev : prev + 1]), dim=1)
        head = self.net.prediction_layer
        return (
            F.linear(dyn, head.weight[:, : 2 * self.d], head.bias)
            + head.weight[:, 2 * self.d + prev]
            + head.weight[:, 2 * self.d + self.dummy + 1 + u]
        )

    def score(self, source, candidates, tick, *, interval=False):
        if interval:
            raise ValueError("original JODIE requires a bipartite point workload")
        self._query(source, candidates, tick, False)
        pred = self._prediction(source, tick)
        return self._distances(pred, candidates)

    def _distances(self, pred, candidates):
        ids = self.long([self.items[i] for i in candidates])
        if (
            self.direct_targets
            and not self.training
            and not torch.is_grad_enabled()
            and self.device.type == "cpu"
        ):
            # pred minus an FP32 +0 identity entry is pred, including -0.
            # Only the dynamic prefix and the selected one-hot coordinate differ.
            # The final vector_norm sees the same contiguous, full-width input.
            diff = pred.expand(len(candidates), -1).clone(
                memory_format=torch.contiguous_format
            )
            diff[:, : self.d] = pred[:, : self.d] - self.item_bank[ids]
            cols = self.d + ids
            diff.scatter_(1, cols[:, None], (pred[0, cols] - 1.0)[:, None])
            return -torch.linalg.vector_norm(diff, dim=1)
        if self.direct_targets:
            targets = pred.new_zeros((len(candidates), self.d + self.dummy + 1))
            targets.scatter_(1, (ids + self.d).unsqueeze(1), 1.0)
            targets[:, : self.d] = self.item_bank[ids]
        else:
            targets = torch.cat(
                (self.item_bank[ids], F.one_hot(ids, self.dummy + 1).to(pred)), dim=1
            )
        return -torch.linalg.vector_norm(pred - targets, dim=1)

    def score_frozen_chunks(self, query, *, interval):
        if (
            self.training
            or torch.is_grad_enabled()
            or self.device.type != "cpu"
            or interval
        ):
            raise ValueError("Expected frozen JODIE CPU point-event inference")
        result, pred = [], None
        for lo, hi in query.chunks:
            candidates = query.candidates[lo:hi]
            self._query(query.source, candidates, query.decision_time, False)
            if pred is None:
                pred = self._prediction(query.source, query.decision_time)
            out = self._distances(pred, candidates)
            if (
                out.shape != (hi - lo,)
                or out.dtype != torch.float32
                or not torch.isfinite(out).all()
            ):
                raise ValueError("Incomplete or nonfinite fixed-layout score vector")
            result.extend(out.tolist())
        return result

    def _index(self, event):
        u, i = self.users[event.src], self.items[event.dst]
        self.events[event.eid] = event
        self.user_clock[u] = self.item_clock[i] = event.tick
        self.previous[u] = i

    def observe(self, event, *, smoothness=True):
        if not smoothness and (self.training or torch.is_grad_enabled()):
            raise ValueError(
                "Smoothness is required during differentiable JODIE observation"
            )
        self._event(event)
        u, i = self.users[event.src], self.items[event.dst]
        user, item = self.user_bank[u : u + 1], self.item_bank[i : i + 1]
        feature = self.floats([event.feature])
        du = self._time("user", event.tick, self.user_clock[u])
        di = self._time("item", event.tick, self.item_clock[i])
        nu = self.net(user, item, du, feature, select="user_update")
        ni = self.net(user, item, di, feature, select="item_update")
        # Compute smoothness before overwriting the two old rows. The ordinary
        # differentiable observation still installs new non-aliased banks.
        regularizer = (
            F.mse_loss(nu, user.detach()) + F.mse_loss(ni, item.detach())
            if smoothness
            else None
        )
        if (
            self.frozen_row_updates
            and not self.training
            and not torch.is_grad_enabled()
            and not self.user_bank.requires_grad
            and not self.item_bank.requires_grad
        ):
            self.user_bank[u : u + 1].copy_(nu)
            self.item_bank[i : i + 1].copy_(ni)
        else:
            self.user_bank = self.user_bank.index_copy(0, self.long([u]), nu)
            self.item_bank = self.item_bank.index_copy(0, self.long([i]), ni)
        self._index(event)
        return regularizer

    def detach(self):
        self.user_bank, self.item_bank = (
            self.user_bank.detach(),
            self.item_bank.detach(),
        )

    def export_temporal(self):
        return {
            "events": self._event_rows(),
            "user_bank": self._export_tensor(self.user_bank),
            "item_bank": self._export_tensor(self.item_bank),
            "previous": list(self.previous),
            "user_clock": list(self.user_clock),
            "item_clock": list(self.item_clock),
        }

    def import_temporal(self, state):
        events = self._rows(
            state, {"user_bank", "item_bank", "previous", "user_clock", "item_clock"}
        )
        ub = self.restored(state, "user_bank", self.user_bank)
        ib = self.restored(state, "item_bank", self.item_bank)
        ledger = ObservedEvents()
        previous = [self.dummy] * len(self.users)
        user_clock = [self.origin] * len(self.users)
        item_clock = [self.origin] * (self.dummy + 1)
        for event in events:
            u, i = self.users[event.src], self.items[event.dst]
            ledger[event.eid] = event
            previous[u] = i
            user_clock[u] = item_clock[i] = event.tick
        for k, expected in (
            ("previous", previous),
            ("user_clock", user_clock),
            ("item_clock", item_clock),
        ):
            if expected != state[k] or any(type(i) is not int for i in state[k]):
                raise ValueError(f"JODIE {k} disagrees with physical history")
        self.events, self.previous = ledger, previous
        self.user_clock, self.item_clock = user_clock, item_clock
        self.user_bank, self.item_bank = ub, ib
