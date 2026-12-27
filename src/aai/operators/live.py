"""Read-only, same-route witnesses of the actual frozen operator before export.

A typed snapshot omits several derived indices and replaces native pending
messages with IDs. Neither export nor a round trip can certify those fields.
Inspect owner order and live storage directly. Process-local identity and
tensor version guards supplement, but never replace, the portable word pin.
"""

from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from itertools import islice
from struct import Struct

import numpy as np
import torch

from ..design import require
from ..scan import scanner
from .common import Event, ObservedEvents
from .fingerprints import fingerprint, history_fingerprint, rng_state, row_words
from .graph import TemporalGraphOperator, _check_message
from .history import HistoryOperator
from .jodie import JodieOperator


@dataclass(frozen=True)
class LiveWitness:
    model: str
    device: str
    weights: str
    rng: str
    history: str
    stores: str
    schema: str = "v13-live-operator-v1"

    @property
    def pin(self):
        return fingerprint(vars(self))


def privatize(op):
    """Call on a new install. The frozen JODIE factory borrows a scaler dict."""
    if isinstance(op, JodieOperator):
        op.scaler = deepcopy(op.scaler)
    return op


def _check(actual, expected, label):
    # Python equality alone merges bool/int, float/int and the two signed zeros.
    require(fingerprint(actual) == fingerprint(expected), f"Live {label} differs")


def _independent_rows(*rows):
    ids = {id(row) for row in rows}
    require(len(ids) == len(rows), "Live row alias")


def _banks(*values):
    spans = []
    for value in values:
        storage = value.untyped_storage()
        start = storage.data_ptr()
        if storage.nbytes():
            spans.append((str(value.device), start, start + storage.nbytes()))
    prior = {}
    for device, start, end in sorted(spans):
        require(start >= prior.get(device, 0), "Live bank alias")
        prior[device] = end


_SCAN = scanner()


def _typed(op, literals, incidence=None):
    """One exact pass over current inputs. No temporal observation is cached."""
    require(type(op.events) is ObservedEvents, "different live event store")
    graph = isinstance(op, TemporalGraphOperator)
    size = op.config["neighbors"] if graph else 0
    h = sha256()
    data, words, tick, availability = _SCAN(
        op.events._by_id,
        Event,
        op.ordinals if graph else None,
        op.nodes,
        op.width,
        size,
        h.update,
        incidence,
    )
    if graph:
        literals[id(op.ordinals)] = words
    index = np.frombuffer(data, dtype=np.int64).reshape(op.nodes, 4 + 2 * size)
    return h.hexdigest(), (tick, availability) if op.events else None, index


def _packed_messages(op, raw, literals):
    """Read each native tensor, comparing all FP32 words, including signed zero."""
    from .fingerprints import canonical

    def frame(tag, value):
        return tag + len(value).to_bytes(8, "big") + value

    def scalar(n):
        return frame(b"J", str(n).encode("ascii"))

    def prefix(dtype, shape, size):
        return frame(b"T", canonical([dtype, shape])) + b"B" + size.to_bytes(8, "big")

    # _check_message has checked shape, device and dtype of each source.
    # cat makes logical copies in the same order as contiguous().numpy().
    columns = [torch.cat([row[i] for _, _, row in raw]) for i in range(4)]
    expected = []
    features = []
    for rev, owner, _ in raw:
        e = op.events[(op.pending_dst if rev else op.pending_src)[owner]]
        expected.append((owner, e.src if rev else e.dst, e.tick))
        features.append(e.feature)
    require(
        torch.equal(torch.stack(columns[:3], dim=1), op.long(expected))
        and torch.equal(
            columns[3].view(torch.int32), op.floats(features).view(torch.int32)
        ),
        "Live pending role endpoints, clock or message differ",
    )
    n = len(raw)
    ids = prefix("torch.int64", [1], 8)
    msg = prefix("torch.float32", [1, op.width], 4 * op.width)
    start = frame(b"U", b"3")
    row_header = frame(b"U", b"4")
    packed = bytearray(frame(b"L", str(n).encode("ascii")))
    values = [
        t.contiguous().view(torch.uint8).reshape(n, -1).numpy().tobytes()
        for t in columns
    ]
    width = op.width * 4
    for i, (rev, owner, row) in enumerate(raw):
        require(type(row) is tuple, "changed native message type")
        offset = 8 * i
        packed.extend(
            start
            + scalar(rev)
            + scalar(owner)
            + row_header
            + ids
            + values[0][offset : offset + 8]
            + ids
            + values[1][offset : offset + 8]
            + ids
            + values[2][offset : offset + 8]
            + msg
            + values[3][i * width : (i + 1) * width]
        )
    literals[id(raw)] = packed


def _tgb(op, incidence=None, *, index=None, literals=None):
    loader, mem = op.loader, op.memory
    n, size = op.nodes, op.config["neighbors"]
    require(
        type(loader.cur_e_id) is int
        and loader.cur_e_id == len(op.events)
        and type(loader.size) is int
        and loader.size == size,
        "Live loader cursor or width differs",
    )
    if index is None:
        _check(op.ordinals, list(op.events), "TGB ordinals")
    for value in (loader.neighbors, loader.e_id):
        require(
            value.dtype == torch.long
            and value.device == mem.memory.device
            and value.shape == (n, size),
            "Invalid live loader matrix",
        )
    # Independent ordered incidence definition. A self event contributes twice.
    # Inactive peer cells are implementation storage. Pin their bytes below too.
    slots = {}
    _independent_rows(op.pending_src, op.pending_dst, mem.msg_s_store, mem.msg_d_store)
    roles = ({}, {})
    if index is not None:
        # Reconstruct the expected insertion window independently of the loader.
        expected = index[:, 4::2]
        ids, peers = loader.e_id.numpy(), loader.neighbors.numpy()
        active = expected >= 0
        require(
            np.array_equal(ids, expected)
            and np.array_equal(peers[active], index[:, 5::2][active]),
            "Live active neighbor or insertion ordinal differs",
        )
        for reverse in range(2):
            roles[reverse].update(
                (k, v) for k, v in enumerate(index[:, reverse].tolist()) if v >= 0
            )
    else:
        for ordinal, e in enumerate(op.events.values()):
            for node, peer in ((e.src, e.dst), (e.dst, e.src)):
                if incidence is not None and node in incidence:
                    incidence[node].append(e.eid)
                if node not in slots:
                    slots[node] = deque(maxlen=size)
                slots[node].appendleft((ordinal, peer))
            roles[0][e.src] = roles[1][e.dst] = e.eid
        # Bound conversion to Python integers even on a large catalog.
        for start in range(0, n, 512):
            ids = loader.e_id[start : start + 512].tolist()
            peers = loader.neighbors[start : start + 512].tolist()
            for node, (indices, neighbors) in enumerate(
                zip(ids, peers, strict=True), start
            ):
                row = slots.get(node, ())
                require(
                    list(zip(indices[: len(row)], neighbors[: len(row)], strict=True))
                    == list(row)
                    and all(i == -1 for i in indices[len(row) :]),
                    "Live active neighbor or insertion ordinal differs",
                )

    # Read the actual message words, before the lossy reduction to stable IDs.
    device = mem.memory.device
    empty = mem._empty_message
    _check_message(empty, 0, op.width, device)
    raw = []
    for reverse, (pending, store) in enumerate(
        ((op.pending_src, mem.msg_s_store), (op.pending_dst, mem.msg_d_store))
    ):
        _check(pending, roles[reverse], "pending role owners")
        require(len(store) == n, "Live pending role coverage differs")
        for owner, row in store.items():
            require(type(owner) is int and 0 <= owner < n, "Live pending role key")
            if owner not in pending:
                if row is not empty:
                    _check_message(row, 0, op.width, device)
                continue
            _check_message(row, 1, op.width, device)
            if index is None:
                e = op.events[pending[owner]]
                u, v = (e.dst, e.src) if reverse else (e.src, e.dst)
                require(
                    tuple(int(t.item()) for t in row[:3]) == (u, v, e.tick),
                    "Live pending role endpoints or clock differ",
                )
                _check(row[3], op.floats([e.feature]), "pending role message")
            raw.append((reverse, owner, row))
    if raw and index is not None:
        _packed_messages(op, raw, literals)
    _banks(
        loader.e_id,
        loader.neighbors,
        loader._assoc,
        mem._assoc,
        mem.memory,
        mem.last_update,
        *(t for _, _, row in raw for t in row),
    )
    return (
        op.ordinals,
        loader.cur_e_id,
        loader.size,
        loader.e_id,
        loader.neighbors,
        loader._assoc,
        mem._assoc,
        mem.memory,
        mem.last_update,
        op.pending_src,
        op.pending_dst,
        raw,
        op.dyrep,
    )


def _jodie(op, incidence=None, *, index=None, literals=None):
    _banks(op.user_bank, op.item_bank)
    _independent_rows(op.previous, op.user_clock, op.item_clock)
    users = {u: i for i, u in enumerate(op.config["user_ids"])}
    items = {v: i for i, v in enumerate(op.config["item_ids"])}
    _check((op.users, op.items, op.dummy), (users, items, len(items)), "role catalogs")
    _check(op.scaler, op.config["scaler"], "JODIE scaler")
    _check(op.origin, op.scaler["origin_tick"], "JODIE origin")
    previous = [op.dummy] * len(users)
    user = [op.origin] * len(users)
    item = [op.origin] * (op.dummy + 1)
    if index is not None:
        for node, (src, dst, ut, it) in enumerate(index.tolist()):
            if src >= 0:
                u = users[node]
                previous[u] = items[op.events[src].dst]
                user[u] = ut
            if dst >= 0:
                item[items[node]] = it
    else:
        for e in op.events.values():
            if incidence is not None:
                for node in (e.src, e.dst):
                    if node in incidence:
                        incidence[node].append(e.eid)
            u, v = users[e.src], items[e.dst]
            previous[u] = v
            user[u] = item[v] = e.tick
    _check(op.previous, previous, "JODIE previous item")
    _check((op.user_clock, op.item_clock), (user, item), "JODIE role clocks")
    return (
        op.users,
        op.items,
        op.scaler,
        op.origin,
        op.previous,
        op.user_clock,
        op.item_clock,
        op.user_bank,
        op.item_bank,
        op.dummy,
        op.d,
    )


def _history(op, incidence=None):
    _independent_rows(*(row for row in op._incidences if isinstance(row, list)))
    _check(op.ordinals, list(op.events), "history ordinals")
    rows = [[] for _ in range(op.nodes)]
    for slot, e in enumerate(op.events.values(), 1):
        for node, peer in ((e.src, e.dst), (e.dst, e.src)):
            if incidence is not None and node in incidence:
                incidence[node].append(e.eid)
            rows[node].append((e.tick, e.eid, slot, peer))
    # Do not call .index or .node_raw_features. Both expose mutable storage.
    for expected, actual in zip(rows, op._incidences, strict=True):
        _check(
            list(actual),
            [(s, p) for _, _, s, p in sorted(expected)],
            "history incidence",
        )
    backbone = op.net[0]
    require(backbone.neighbor_sampler is None, "Leaked history request sampler")
    bank = backbone.node_feature_values
    # The constant catalog is a broadcast view. Hash its actual one-row backing.
    nodes = bank[:1] if bank.stride(0) == 0 else bank
    return (
        op.model,
        op.edge_width,
        op.ordinals,
        op._incidences,
        op._index_exposed,
        tuple(bank.shape),
        nodes,
        backbone.edge_raw_features,
    )


_ROUTES = {
    "M1": (TemporalGraphOperator, _tgb),
    "M2": (JodieOperator, _jodie),
    "M3": (TemporalGraphOperator, _tgb),
    "M4": (HistoryOperator, _history),
    "M5": (HistoryOperator, _history),
}
_CONTROLS = (
    "reference_cutoff",
    "index_history_reads",
    "bounded_tgb",
    "frozen_owned_updates",
    "frozen_row_updates",
    "direct_targets",
    "paired_clock_access",
)


_SESSION = ContextVar("n03_live_history", default=None)


@contextmanager
def session(op, metrics, *, warm, fork, recovery=False):
    """Bounded literal input words for one isolated batch or private service run.

    Each use still compares every live field in order and rehashes the bytes.
    A nonmatching block is encoded directly. No model tensor or mutable index
    is certified by an earlier fingerprint.
    """
    require(_SESSION.get() is None, "nested live owner")
    rows, blocks = [], []
    used = 0
    # The larger allowance covers the two registered recovery histories.
    # This limit only controls reuse. Later rows always use the full encoder.
    limit, budget = (350000, 64 << 20) if recovery else (65536, 12 << 20)
    pack = Struct(f">{op.width}d").pack
    if warm and _SCAN is None:
        source = iter(op.events.values())
        while len(rows) < limit:
            part = tuple(islice(source, min(limit - len(rows), 64)))
            if not part or any(
                type(e) is not Event
                or type(e.tick) is not int
                or type(e.available) is not int
                or type(e.feature) is not tuple
                or len(e.feature) != op.width
                or any(type(v) is not float for v in e.feature)
                for e in part
            ):
                break
            block = row_words(e.row() for e in part)
            if used + len(block) > budget:
                break
            blocks.append(block)
            used += len(block)
            rows.extend(
                (e.eid, e.src, e.dst, e.tick, e.available, pack(*e.feature))
                for e in part
            )
    if metrics is not None:
        metrics["warm_bytes"] = max(metrics["warm_bytes"], used)
    # Like the literal bytes, the maxima belong to the immutable comparison
    # keys. They apply only once every live tick has matched in order.
    maxima = (max(r[3] for r in rows), max(r[4] for r in rows)) if rows else None
    token = _SESSION.set((tuple(rows), tuple(blocks), fork, metrics, pack, maxima))
    try:
        yield
    finally:
        _SESSION.reset(token)


def fork_memo(op):
    """Share only immutable input objects, while copying the owning map."""
    current = _SESSION.get()
    if not current or not current[2]:
        return None
    if current[3] is not None:
        current[3]["fast_forks"] += 1
    memo = {id(op.events): op.events.copy()}
    if isinstance(op, TemporalGraphOperator):
        # Active role messages have exclusive storage, established by the
        # preceding live witness. Skip generic Python tensor pickling.
        for pending, store in (
            (op.pending_src, op.memory.msg_s_store),
            (op.pending_dst, op.memory.msg_d_store),
        ):
            for owner in pending:
                for t in store[owner]:
                    if type(t) is torch.Tensor and t.is_contiguous():
                        memo[id(t)] = t.clone()
    return memo


def _direct_history(op):
    ordered = []
    extrema = None
    for eid, event in op.events.items():
        require(type(eid) is int and eid == event.eid, "Live event owner differs")
        ordered.append(event.row())
        if extrema is None:
            extrema = event.tick, event.available
        else:
            extrema = max(extrema[0], event.tick), max(extrema[1], event.available)
    return fingerprint((ordered, extrema)), extrema


def _live_history(op):
    current = _SESSION.get()
    if not current or not current[0]:
        return _direct_history(op)
    warm, blocks, _, metrics, pack, maxima = current
    source = iter(op.events.items())
    for event_id, src, dst, tick, available, feature in warm:
        eid, e = next(source, (None, None))
        if (
            type(eid) is not int
            or type(e) is not Event
            or eid != event_id
            or type(e.eid) is not int
            or e.eid != event_id
            or type(e.src) is not int
            or e.src != src
            or type(e.dst) is not int
            or e.dst != dst
            or type(e.tick) is not int
            or e.tick != tick
            or type(e.available) is not int
            or e.available != available
            or type(e.feature) is not tuple
            or len(e.feature) * 8 != len(feature)
        ):
            return _direct_history(op)
        for value in e.feature:
            if type(value) is not float:
                return _direct_history(op)
        if pack(*e.feature) != feature:
            return _direct_history(op)
    latest_tick, latest_available = maxima
    tail = []
    for eid, e in source:
        require(type(eid) is int and eid == e.eid, "Live event owner differs")
        tail.append(e.row())
        latest_tick = max(latest_tick, e.tick)
        latest_available = max(latest_available, e.available)
    extrema = latest_tick, latest_available
    if metrics is not None:
        metrics["warm_rows_checked"] += len(warm)
    return history_fingerprint(len(op.events), blocks, tail, extrema), extrema


def witness(op, *, device=None, incidence=None):
    """Certify actual frozen stores, with no export, repair or state installation."""
    model = op.config["model_id"]
    target = op.device.type
    require(
        model in _ROUTES
        and isinstance(op, _ROUTES[model][0])
        and target in ("cpu", "cuda")
        and (device is None or torch.device(device).type == target)
        and all(not m.training for m in op.modules())
        and not getattr(op, "live_rows", None),
        "Unfrozen or unsupported live operator",
    )
    literals = {}
    fast = _SCAN is not None and target == "cpu" and model in ("M1", "M2", "M3")
    if fast:
        history, extrema, index = _typed(op, literals, incidence)
    else:
        history, extrema = _live_history(op)
    _check(op.events.extrema, extrema, "history extrema")
    params = dict(op.named_parameters())
    require(
        all(t.device.type == target for t in params.values()),
        "Live weight device differs",
    )
    controls = tuple((k, getattr(op, k)) for k in _CONTROLS if hasattr(op, k))
    stores = (
        type(op).__module__,
        type(op).__qualname__,
        op.config,
        controls,
        op.nodes,
        op.width,
        op.scale,
        dict(op.named_buffers()),
        (
            _ROUTES[model][1](op, incidence, index=index, literals=literals)
            if fast
            else _ROUTES[model][1](op, incidence)
        ),
    )
    return LiveWitness(
        model,
        str(op.device),
        fingerprint(params),
        fingerprint(rng_state(target)),
        history,
        fingerprint(stores, literals=literals),
    )


def _roots(op):
    yield op
    yield op.config
    yield op.events
    yield op.events._by_id
    for module in op.modules():
        yield module
        yield module._parameters
        yield module._buffers
        yield module._modules
    if isinstance(op, TemporalGraphOperator):
        yield op.loader
        yield vars(op.loader)
        yield op.ordinals
        yield op.pending_src
        yield op.pending_dst
        yield op.memory.msg_s_store
        yield op.memory.msg_d_store
        yield op.memory._empty_message
    elif isinstance(op, JodieOperator):
        for name in (
            "users",
            "items",
            "scaler",
            "previous",
            "user_clock",
            "item_clock",
            "user_bank",
            "item_bank",
        ):
            yield getattr(op, name)
    elif isinstance(op, HistoryOperator):
        yield op.ordinals
        yield op._incidences
        yield op.net[0]._node_bank
        yield op.net[0].node_feature_values
        yield op.net[0].edge_raw_features
    else:
        raise TypeError("Unsupported live ownership route")
    if hasattr(op, "live_rows"):
        yield op.live_rows


def _backing(op):
    """Object ownership plus device byte intervals, even for rewrapped views."""
    seen, stores = {}, []

    def visit(value):
        if type(value) in (Event, int, float, str, bytes):
            return
        if id(value) in seen:
            return
        if isinstance(value, tuple):
            for item in value:
                visit(item)
        elif isinstance(value, (list, dict)):
            seen[id(value)] = None
            for item in value.values() if isinstance(value, dict) else value:
                visit(item)
        elif torch.is_tensor(value):
            seen[id(value)] = None
            storage = value.untyped_storage()
            if storage.nbytes():
                start = storage.data_ptr()
                stores.append(
                    (
                        str(value.device),
                        start,
                        start + storage.nbytes(),
                        id(value),
                        value.storage_offset(),
                        tuple(value.stride()),
                        value._version,
                    )
                )
        elif not isinstance(value, (str, int, float, bytes, Event, type(None))):
            seen[id(value)] = None

    for root in _roots(op):
        visit(root)
    return tuple(seen), tuple(stores)


def disjoint(left, right):
    """Reject mutable object sharing and any overlap of backing storage."""
    a, sa = _backing(left)
    b, sb = _backing(right)
    require(set(a).isdisjoint(b), "Live mutable object alias")
    # Sort by starting address, retaining each owner's furthest end. Distinct
    # storage wrappers can describe overlapping spans, e.g. torch.from_numpy.
    ends = {}
    for device, start, end, side in sorted(
        (device, start, end, side)
        for side, spans in enumerate((sa, sb))
        for device, start, end, *_ in spans
    ):
        require(start >= ends.get((device, 1 - side), 0), "Live storage alias")
        ends[device, side] = max(end, ends.get((device, side), 0))


def score_guard(op):
    """Local identity and writes, including in-place tensor edits later undone."""
    return witness(op), _backing(op)
