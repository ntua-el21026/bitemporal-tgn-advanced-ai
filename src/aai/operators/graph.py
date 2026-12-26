"""P-core TGB graph memory, signed clock handling and typed state installation."""

import copy
from typing import ClassVar

import torch

from .common import Operator, integer_tick
from .message_trace import constructed
from .tgb.decoder import LinkPredictor
from .tgb.dyrep_memory import DyRepMemory
from .tgb.emb_module import GraphAttentionEmbedding
from .tgb.memory_module import TGNMemory
from .tgb.msg_agg import LastAggregator
from .tgb.msg_func import IdentityMessage
from .tgb.neighbor_loader import LastNeighborLoader


def _check_message(row, count, width, device):
    # Atomic observe constructs three long vectors and a float32 message matrix.
    # Values alone would allow equal-valued casts, especially in empty stores.
    if (
        not isinstance(row, tuple)
        or len(row) != 4
        or any(not isinstance(t, torch.Tensor) or t.device != device for t in row)
        or any(t.dtype != torch.long or t.shape != (count,) for t in row[:3])
        or row[3].dtype != torch.float32
        or row[3].shape != (count, width)
    ):
        raise ValueError("unexpected pending message signature")


class _EmptyRoleStores:
    def _compute_msg(self, n_id, msg_store, msg_module, *args, **kwargs):
        result = super()._compute_msg(n_id, msg_store, msg_module, *args, **kwargs)
        constructed(self, msg_store, result)
        return result

    def _reset_message_store(self):
        # The native empty stores already share these two zero-element tensors.
        # Their tuple is immutable; replacing any mapping entry stays role-local.
        ids = self.memory.new_empty((0,), dtype=torch.long)
        msg = self.memory.new_empty((0, self.raw_msg_dim))
        empty = (ids, ids, ids, msg)
        self._empty_message = empty
        self.msg_s_store = dict.fromkeys(range(self.num_nodes), empty)
        self.msg_d_store = self.msg_s_store.copy()


class _TGNMemory(_EmptyRoleStores, TGNMemory):
    pass


class _DyRepMemory(_EmptyRoleStores, DyRepMemory):
    pass


class FrameAssociation:
    """Overlay the native loader's one sorted-frame write on its raw association."""

    def __init__(self, raw):
        self.raw = raw

    def __setitem__(self, frame, labels):
        # LastNeighborLoader.__call__ writes exactly once, after sorted unique().
        # Preserve the values written by the pinned implementation.
        self.frame = frame
        self.labels = labels

    def __getitem__(self, nodes):
        ids = torch.as_tensor(nodes, dtype=torch.long, device=self.raw.device)
        if not self.frame.numel():
            return self.raw[ids]
        where = torch.searchsorted(self.frame, ids).clamp_max(self.frame.numel() - 1)
        # DyRep can assemble a pending-message frame including peers outside the
        # current attention frame. The original cloned scratch retained their values.
        return torch.where(self.frame[where] == ids, self.labels[where], self.raw[ids])


class TemporalGraphOperator(Operator):
    bounded_tgb = False
    frozen_owned_updates = False
    components: ClassVar = {
        "time": "memory.time_enc.",
        "recurrence": "memory.memory_updater.",
        "attention": "embedding.conv.",
        "prediction": "head.",
    }

    def __init__(self, config, device):
        super().__init__(config, device)
        m, t, d = (config[k] for k in ("memory_dim", "time_dim", "embedding_dim"))
        self.dyrep = config["model_id"] == "M3"
        msg = IdentityMessage(self.width, m, t)
        if d % 2 or (self.dyrep and d != m):
            raise ValueError("incompatible TGB head or DyRep embedding width")
        if self.dyrep:
            self.memory = _DyRepMemory(
                self.nodes,
                self.width,
                m,
                t,
                msg,
                LastAggregator(),
                memory_updater_type="rnn",
                use_dst_emb_in_msg=True,
            )
        else:
            self.memory = _TGNMemory(
                self.nodes, self.width, m, t, msg, LastAggregator()
            )
        from .arithmetic import SingleRoundLinear, scaled_temporal_input

        self.memory.time_enc.lin = SingleRoundLinear(self.memory.time_enc.lin)
        self.embedding = GraphAttentionEmbedding(m, d, self.width, self.memory.time_enc)
        self.head = LinkPredictor(d)
        self.memory.time_enc.register_forward_pre_hook(
            scaled_temporal_input(self.scale)
        )
        self.to(self.device)
        self.reset_temporal()

    def reset_temporal(self):
        self._reset_events()
        self.ordinals = []
        self.pending_src, self.pending_dst = {}, {}
        with torch.no_grad():
            self.memory.memory = self.memory.memory.detach()
            self.memory.reset_state()
            self.memory._assoc.zero_()
        self.loader = LastNeighborLoader(
            self.nodes, self.config["neighbors"], self.device
        )
        self.loader.neighbors.fill_(-1)
        self.loader._assoc.zero_()

    def train(self, mode=True):
        if mode:
            self.frozen_owned_updates = False
        flush = self.training and not mode
        if flush:
            self._check_pending(range(self.nodes))
        super().train(mode)
        if flush:
            # The pinned memory.train(False) materializes all nodes and clears both stores.
            self.pending_src.clear()
            self.pending_dst.clear()
        return self

    def _check_pending(self, nodes):
        # Native message arithmetic subtracts int64 ticks before neural conversion.
        # Check the signed difference in Python before the tensor operation.
        for n in nodes:
            for store in (self.pending_src, self.pending_dst):
                if n in store:
                    integer_tick(
                        self.events[store[n]].tick - int(self.memory.last_update[n]),
                        "TGB pending message age",
                    )

    def _read_memory(self, nodes):
        if self.training:
            self._check_pending(nodes.tolist())
        if self.bounded_tgb and self.device.type == "cpu" and not self.memory.training:
            # Both pinned forward methods perform only indexed reads in eval mode.
            return self.memory(nodes)
        assoc = self.memory._assoc
        self.memory._assoc = assoc.clone()
        try:
            return self.memory(nodes)
        finally:
            self.memory._assoc = assoc

    def _neighbor_frame(self, request):
        reader = copy.copy(self.loader)
        if self.bounded_tgb and self.device.type == "cpu":
            reader._assoc = FrameAssociation(self.loader._assoc)
        else:
            reader._assoc = self.loader._assoc.clone()
        nodes, edges, slots = reader(request.unique())
        return nodes, edges, slots, reader._assoc

    def _attention(self, request):
        nodes, edges, slots, assoc = self._neighbor_frame(request)
        past = [self.events[self.ordinals[o]] for o in slots.tolist()]
        memory, last = self._read_memory(nodes)
        for prior, clock in zip(past, last[edges[0]].tolist(), strict=True):
            integer_tick(clock - prior.tick, "TGB neighbor age")
        z = self.embedding(
            memory,
            last,
            edges,
            self.long([e.tick for e in past]),
            self.floats([e.feature for e in past]).reshape(-1, self.width),
        )
        return z, assoc

    def score(self, source, candidates, tick, *, interval=False):
        self._query(source, candidates, tick, interval)
        request = self.long([source, *candidates])
        if self.dyrep:
            nodes, inverse = request.unique(return_inverse=True)
            z = self._read_memory(nodes)[0][inverse]
        else:
            z, assoc = self._attention(request)
            z = z[assoc[request]]
        # Expose the learned head before its native sigmoid for BCEWithLogits.
        hidden = (self.head.lin_src(z[:1]) + self.head.lin_dst(z[1:])).relu()
        return self.head.lin_final(hidden).flatten()

    def _insert_singleton(self, e):
        # Canonical loader columns are the descending insertion ordinals. A
        # self contact contributes two identical incidences (one if K == 1).
        loader = self.loader
        nodes = [e.src] if e.src == e.dst else [e.src, e.dst]
        peers = nodes if e.src == e.dst else [e.dst, e.src]
        width = min(2 if e.src == e.dst else 1, loader.size)
        if width < loader.size:
            loader.neighbors[nodes, width:] = loader.neighbors[nodes, :-width]
            loader.e_id[nodes, width:] = loader.e_id[nodes, :-width]
        loader.neighbors[nodes, :width] = self.long(peers)[:, None]
        loader.e_id[nodes, :width] = loader.cur_e_id
        # The native loader labels its two distinct nodes in sorted order.
        loader._assoc[min(nodes)] = 0
        if len(nodes) == 2:
            loader._assoc[max(nodes)] = 1
        loader.cur_e_id += 1

    def _insert(self, e):
        self.events[e.eid] = e
        self.ordinals.append(e.eid)
        if (
            self.bounded_tgb
            and self.device.type == "cpu"
            and not self.training
            and not torch.is_grad_enabled()
        ):
            self._insert_singleton(e)
            return
        endpoints = self.long([e.src, e.dst])
        self.loader.insert(endpoints[:1], endpoints[1:])
        if self.bounded_tgb and self.device.type == "cpu":
            # reset establishes canonical padding. Native insert rewrites only
            # these endpoint rows (one row for a physical self-loop).
            nodes = endpoints.unique()
            rows = self.loader.neighbors[nodes]
            self.loader.neighbors[nodes] = rows.masked_fill(
                self.loader.e_id[nodes] < 0, -1
            )
        else:
            self.loader.neighbors.masked_fill_(self.loader.e_id < 0, -1)

    def observe(self, event):
        self._event(event)
        src, dst = self.long([event.src]), self.long([event.dst])
        for node in (event.src, event.dst):
            clock = int(self.memory.last_update[node])
            integer_tick(event.tick - clock, "TGB message age")
        if self.training:
            self._check_pending((event.src, event.dst))
        inputs = (src, dst, self.long([event.tick]), self.floats([event.feature]))
        self._commit_messages(inputs)
        self._insert(event)
        self.pending_src[event.src] = self.pending_dst[event.dst] = event.eid

    def _commit_messages(self, inputs):
        src, dst = inputs[:2]
        # The native operator writes to these buffers. Keep earlier in-window reads
        # intact while retaining the graph across successive observation groups.
        if not (
            self.frozen_owned_updates
            and self.bounded_tgb
            and self.device.type == "cpu"
            and not self.training
            and not self.memory.training
            and not torch.is_grad_enabled()
            and not self.memory.memory.requires_grad
        ):
            self.memory.memory = self.memory.memory.clone()
            self.memory.last_update = self.memory.last_update.clone()
        if self.dyrep:
            z, assoc = self._attention(torch.cat((src, dst)))
            self.memory.update_state(*inputs, z, assoc)
        else:
            self.memory.update_state(*inputs)

    def detach(self):
        self.memory.detach()

    def export_temporal(self):
        # Both atomic insertion paths advance once per observed event, including
        # self-loops. Import reconstructs these two fields from insertion order.
        cursor = self.loader.cur_e_id
        if (
            type(cursor) is not int
            or cursor != len(self.events)
            or cursor != len(self.ordinals)
            or any(
                type(o) is not int or o != eid
                for o, eid in zip(self.ordinals, self.events, strict=True)
            )
        ):
            raise ValueError(
                "TGB insertion cursor or ordinals disagree with event sequence"
            )

        # Import rebuilds both matrices from the event sequence. Their live
        # indexing signatures matter even when the visible coordinates agree.
        device = self.memory.memory.device
        size = self.config["neighbors"]
        if type(self.loader.size) is not int or self.loader.size != size:
            raise ValueError("TGB loader size disagrees with configuration")
        for matrix in (self.loader.neighbors, self.loader.e_id):
            if (
                not isinstance(matrix, torch.Tensor)
                or matrix.dtype != torch.long
                or matrix.device != device
                or matrix.shape != (self.nodes, size)
            ):
                raise ValueError("invalid TGB loader matrix signature")

        # Validate the shared zero-row tuple once per certification. Check each
        # replacement separately before reducing a message to its stable ID.
        empty = self.memory._empty_message
        _check_message(empty, 0, self.width, device)
        reuse_expected = self.bounded_tgb and self.device.type == "cpu"
        last_features = last_expected = None
        for ids, store, reverse in (
            (self.pending_src, self.memory.msg_s_store, False),
            (self.pending_dst, self.memory.msg_d_store, True),
        ):
            seen = 0
            for n, row in store.items():
                if type(n) is not int or not 0 <= n < self.nodes:
                    raise ValueError("unexpected pending message node")
                if n not in ids:
                    if row is not empty:
                        _check_message(row, 0, self.width, device)
                else:
                    _check_message(row, 1, self.width, device)
                    src, dst, tick, msg = row
                    seen += 1
                    e = self.events[ids[n]]
                    # Event owns a tuple of immutable built-in finite numbers. Torch
                    # equality treats signed zeros equally. Always inspect the actual
                    # live message, even on a hit for the expected coordinates.
                    if reuse_expected and e.feature == last_features:
                        expected = last_expected
                    else:
                        expected = self.floats([e.feature])
                        if reuse_expected:
                            last_features, last_expected = e.feature, expected
                    pair = (e.dst, e.src) if reverse else (e.src, e.dst)
                    if (
                        n != pair[0]
                        or (src.tolist(), dst.tolist(), tick.tolist())
                        != (
                            [pair[0]],
                            [pair[1]],
                            [e.tick],
                        )
                        or not torch.equal(msg, expected)
                    ):
                        raise ValueError(
                            "pending role message disagrees with physical identity"
                        )
            if seen != len(ids) or len(store) != self.nodes:
                raise ValueError("pending physical identity has no role message")
        return {
            "events": self._event_rows(),
            "training": self.training,
            "memory": self._export_tensor(self.memory.memory),
            "clock": self._export_tensor(self.memory.last_update),
            "memory_assoc": self._export_tensor(self.memory._assoc),
            "loader_assoc": self._export_tensor(self.loader._assoc),
            "pending_src": dict(self.pending_src),
            "pending_dst": dict(self.pending_dst),
        }

    def import_temporal(self, state):
        events = self._rows(
            state,
            {
                "training",
                "memory",
                "clock",
                "memory_assoc",
                "loader_assoc",
                "pending_src",
                "pending_dst",
            },
        )
        if type(state["training"]) is not bool or state["training"] != self.training:
            raise ValueError("checkpoint TGB training phase disagrees")
        memory = self.restored(state, "memory", self.memory.memory)
        clock = self.restored(state, "clock", self.memory.last_update)
        scratch = self.restored(state, "memory_assoc", self.memory._assoc)
        loader_scratch = self.restored(state, "loader_assoc", self.loader._assoc)
        self.reset_temporal()
        if self.bounded_tgb and self.device.type == "cpu":
            # Restore exactly the native top-K insertion ordinals per endpoint.
            # Scan newest first so each surviving cell is filled exactly once.
            # The authenticated raw association is installed separately below.
            for event in events:
                self.events[event.eid] = event
                self.ordinals.append(event.eid)
            loader = self.loader
            loader.cur_e_id = len(events)
            counts = [0] * self.nodes
            peers, ordinals = loader.neighbors.numpy(), loader.e_id.numpy()
            for ordinal in range(len(events) - 1, -1, -1):
                event = events[ordinal]
                for node, other in ((event.src, event.dst), (event.dst, event.src)):
                    col = counts[node]
                    if col < loader.size:
                        peers[node, col], ordinals[node, col] = other, ordinal
                        counts[node] = col + 1
        else:
            for e in events:
                self._insert(e)
        # Training starts cold and its role stores are deferred until the native
        # train/eval flush. A resume checkpoint is restricted to training boundaries.
        for key, store, reverse in (
            ("pending_src", self.memory.msg_s_store, False),
            ("pending_dst", self.memory.msg_d_store, True),
        ):
            ids = state[key]
            latest = {(e.dst if reverse else e.src): e.eid for e in events}
            if state["training"] and ids != latest:
                raise ValueError(f"{key} omits or changes pending training messages")
            for n, eid in ids.items():
                if type(n) is not int or type(eid) is not int or latest.get(n) != eid:
                    raise ValueError("incorrect message role or stable event identity")
                e = self.events[eid]
                u, v = (e.dst, e.src) if reverse else (e.src, e.dst)
                store[n] = (
                    self.long([u]),
                    self.long([v]),
                    self.long([e.tick]),
                    self.floats([e.feature]),
                )
            setattr(self, key, dict(ids))
        self.memory.memory, self.memory.last_update, self.memory._assoc = (
            memory,
            clock,
            scratch,
        )
        self.loader._assoc = loader_scratch
