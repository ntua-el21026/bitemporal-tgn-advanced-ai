"""Read request-local neighborhoods and physical feature slots from the observed index."""

from bisect import bisect_left, bisect_right

import numpy as np
import torch


class SlotTimes:
    def __init__(self, view):
        self.view = view

    def __getitem__(self, slots):
        # DyGFormer reconstructs padded clocks from exactly these physical slots.
        unique, inverse = np.unique(slots, return_inverse=True)
        times = []
        for slot in unique:
            e = self.view.event(slot) if slot else None
            times.append(e.tick if e is not None and self.view.visible(e) else 0)
        return np.asarray(times, dtype=np.int64)[inverse].reshape(slots.shape)


class RequestedView:
    def __init__(self, operator, tick, interval):
        self.operator = operator
        self.tick = tick
        self.interval = interval
        self.scale = operator.scale
        self.slot_times = SlotTimes(self)

    def event(self, slot):
        return self.operator.events[self.operator.ordinals[slot - 1]]

    def visible(self, event):
        return event.available <= self.tick and (
            event.tick < self.tick or (self.interval and event.tick == self.tick)
        )


class IndexedView(RequestedView):
    """Lookup by exact event tick; visibility also depends on the root availability horizon."""

    native_sequence_inputs = False

    def __init__(self, operator, tick, interval):
        if operator.device.type != "cpu" and not (
            operator.device.type == "cuda"
            and getattr(operator, "cuda_wikipedia_history", False)
        ):
            raise ValueError(
                "Indexed history reads require a qualified execution profile"
            )
        super().__init__(operator, tick, interval)
        if operator.model == "M5":
            # This is the exact suffix retained by native DyGFormer.pad_sequences.
            self.model_history_limit = operator.config["max_input_sequence_length"] - 1
        self.cache = {}
        self.cpu_tensor_inputs = operator.device.type == "cpu"

    def elapsed(self, query, historical):
        # Keep the scalar contract for wide differences, unusual scales and
        # direct callers with non-native arrays. A Python int subtraction of
        # the extrema tests both int64 overflow and exact float64 conversion.
        if (
            self.cpu_tensor_inputs
            and isinstance(query, np.ndarray)
            and isinstance(historical, np.ndarray)
            and query.dtype == historical.dtype == np.int64
            and query.ndim == 1
            and historical.ndim == 2
            and len(query) == len(historical)
            and historical.size
            and type(self.scale) is int
            and 0 < self.scale <= 2**53
            and int(query.max()) - int(historical.min()) <= 2**53
            and int(historical.max()) - int(query.min()) <= 2**53
        ):
            delta = query[:, None] - historical
            seconds = np.divide(delta, self.scale, dtype=np.float64)
            return torch.from_numpy(seconds.astype(np.float32))
        raise ValueError("Unexpected historical tick range or shape")

    def get_all_first_hop_neighbors(self, node_ids, node_interact_times):
        # DyGLib supplies one source per candidate. Project a repeated
        # ordered suffix only once, preserving a private array per native row.
        peers, slots, clocks = [], [], []
        prepared = {}
        for node, tick in zip(node_ids, node_interact_times, strict=True):
            key = node, tick
            if key in prepared:
                p, s, t = prepared[key]
                if not self.native_sequence_inputs:
                    p, s, t = p.copy(), s.copy(), t.copy()
            else:
                entries = self._neighbors(
                    node,
                    tick,
                    self.interval,
                    getattr(self, "model_history_limit", None),
                )
                p = np.asarray([r[1] for r in entries], dtype=np.int64)
                s = np.asarray([r[2] for r in entries], dtype=np.int64)
                t = np.asarray([r[0] for r in entries], dtype=np.int64)
                prepared[key] = p, s, t
            peers.append(p)
            slots.append(s)
            clocks.append(t)
        return peers, slots, clocks

    def recent(self, nodes, ticks, neighbors, inclusive):
        if not self.cpu_tensor_inputs:
            raise ValueError("CPU route required")
        shape = (len(nodes), neighbors)
        peers, slots, clocks = (np.zeros(shape, dtype=np.int64) for _ in range(3))
        # A native batch retains repeated rows. Copy their exact padded integer
        # inputs without rebuilding each position or changing any neural shape.
        previous = {}
        for row, (node, tick) in enumerate(zip(nodes, ticks, strict=True)):
            if not node:
                continue
            key = node, tick
            if key in previous:
                first = previous[key]
                peers[row], slots[row], clocks[row] = (
                    peers[first],
                    slots[first],
                    clocks[first],
                )
                continue
            previous[key] = row
            entries = self._neighbors(node, tick, inclusive, neighbors)
            for col, (t, peer, slot) in enumerate(entries, neighbors - len(entries)):
                peers[row, col], slots[row, col], clocks[row, col] = peer, slot, t
        return peers, slots, clocks

    def _neighbors(self, node, tick, inclusive, limit):
        key = (node, tick, inclusive, limit)
        cached = self.cache.get(key)
        if cached is not None:
            return cached
        rows = []
        if node:
            incidences = self.operator._incidences[node - 1]
            bound = bisect_right if inclusive else bisect_left
            extrema = self.operator.events.extrema
            visible = extrema is None or (
                extrema[1] <= self.tick
                and (
                    extrema[0] < self.tick
                    or (self.interval and extrema[0] == self.tick)
                )
            )
            if visible and tick == self.tick and (inclusive or not self.interval):
                stop = len(incidences)
            else:
                stop = bound(
                    incidences, tick, key=lambda entry: self.event(entry[0]).tick
                )
            # Read backward until the native recent-K suffix is complete. Visibility
            # is still checked even when a direct view is used without Operator._query.
            for i in range(stop - 1, -1, -1):
                slot, peer = incidences[i]
                event = self.event(slot)
                if visible or self.visible(event):
                    rows.append((event.tick, peer + 1, slot))
                    if len(rows) == limit:
                        break
        rows.reverse()
        from .access import history_lookup

        history_lookup(self.operator, node, tick, rows)
        self.cache[key] = rows
        return rows


def cooccurrence_counts(
    src_padded_nodes_neighbor_ids, dst_padded_nodes_neighbor_ids, *, device
):
    """Build the native two count channels on CPU before the differentiable encoder."""
    src, dst = src_padded_nodes_neighbor_ids, dst_padded_nodes_neighbor_ids
    if (
        src.dtype == dst.dtype == np.int64
        and len(src) == len(dst)
        and len(src) > 2
        and src.size
        and dst.size
    ):
        # Every ordered pair has its own frequency table. Use a disjoint
        # integer range per row, then compress observed keys before counting.
        # The allocation depends on actual occurrences, never catalog size.
        stride = max(int(src.max()), int(dst.max())) + 1
        if (
            src.min() >= 0
            and dst.min() >= 0
            and stride <= np.iinfo(np.int64).max // len(src)
        ):
            keys = np.concatenate((src, dst), axis=1)
            keys += np.arange(len(src), dtype=np.int64)[:, None] * stride
            unique, inverse = np.unique(keys, return_inverse=True)
            inverse = inverse.reshape(keys.shape)
            a, b = inverse[:, : src.shape[1]], inverse[:, src.shape[1] :]
            left_counts = np.bincount(a.ravel(), minlength=len(unique))
            right_counts = np.bincount(b.ravel(), minlength=len(unique))
            # Zero is DyGLib padding in every row.
            padding = unique % stride == 0
            left_counts[padding] = right_counts[padding] = 0

            def channels(index):
                out = np.empty((*index.shape, 2), dtype=np.float32)
                out[..., 0], out[..., 1] = left_counts[index], right_counts[index]
                return torch.from_numpy(out).to(device)

            return channels(a), channels(b)
    source = np.empty((*src.shape, 2), dtype=np.float32)
    destination = np.empty((*dst.shape, 2), dtype=np.float32)
    for i, (left, right) in enumerate(zip(src, dst, strict=True)):
        keys, inverse = np.unique(np.concatenate((left, right)), return_inverse=True)
        a, b = inverse[: len(left)], inverse[len(left) :]
        left_counts = np.bincount(a, minlength=len(keys))
        right_counts = np.bincount(b, minlength=len(keys))
        # Positive model IDs are one-based. All padded occurrences are zero
        # in both channels even when they appear in both padded sequences.
        if len(keys) and keys[0] == 0:
            left_counts[0] = right_counts[0] = 0
        source[i, :, 0], source[i, :, 1] = left_counts[a], right_counts[a]
        destination[i, :, 0], destination[i, :, 1] = left_counts[b], right_counts[b]
    return torch.from_numpy(source).to(device), torch.from_numpy(destination).to(device)


class FeatureRows:
    """Materialize only the physical slots gathered by a native encoder layer."""

    def __init__(self, view):
        self.view = view

    def __getitem__(self, slots):
        unique, inverse = np.unique(slots.numpy(), return_inverse=True)
        op = self.view.operator
        table = np.zeros((len(unique), op.edge_width), dtype=np.float32)
        for i, slot in enumerate(unique):
            if slot:
                event = self.view.event(slot)
                if self.view.visible(event):
                    table[i, : op.width] = event.feature
        gathered = table[inverse.reshape(slots.shape)]
        return torch.from_numpy(gathered).to(op.device)
