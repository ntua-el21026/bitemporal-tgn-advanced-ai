"""Operation-local evidence from the two native evaluation message paths."""

from contextlib import contextmanager
from contextvars import ContextVar

from ..design import require

_active = ContextVar("native_message_observation", default=None)


@contextmanager
def observe_messages(op, event):
    """Record message construction separately from selection by the aggregator."""
    rows = []
    token = _active.set((op, event, rows))
    try:
        yield rows
        require(
            rows and all("selected" in row for row in rows),
            "missing native message observation",
        )
    finally:
        _active.reset(token)


def constructed(memory, store, result):
    context = _active.get()
    if context is None:
        return
    op, event, rows = context
    require(memory is op.memory and not memory.training, "unexpected message operator")
    source = store is memory.msg_s_store
    require(source or store is memory.msg_d_store, "unknown native message role")
    role = "source" if source else "destination"
    current = event.src if source else event.dst
    pending = op.pending_src if source else op.pending_dst
    _, ticks, owners, peers = result
    for owner, peer, tick in zip(
        owners.tolist(), peers.tolist(), ticks.tolist(), strict=True
    ):
        # The physical maps still describe the pre-update stores. Both incoming
        # slots have already been replaced in the native tensor dictionaries.
        value = event if owner == current else op.events[pending[owner]]
        endpoints = (value.src, value.dst) if source else (value.dst, value.src)
        require(
            (owner, peer) == endpoints and tick == value.tick,
            "misaligned native message",
        )
        rows.append(
            {
                "owner": owner,
                "role": role,
                "event": value.eid,
                "tick": tick,
                "peer": peer,
                "origin": "incoming" if owner == current else "retained",
            }
        )


def aggregated(argmax):
    context = _active.get()
    if context is None:
        return
    _, event, rows = context
    for row in rows:
        row["selected"] = False
    # The native association uses torch.unique's sorted endpoint order.
    # Observe the actual scatter winner, including ties. Never break ties here.
    for owner, position in zip(
        sorted({event.src, event.dst}), argmax.tolist(), strict=True
    ):
        require(
            0 <= position < len(rows) and rows[position]["owner"] == owner,
            "invalid native message selection",
        )
        rows[position]["selected"] = True
