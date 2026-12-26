"""Semantic reads of the CPU operators, attributed to physical owners and IDs."""

from collections import defaultdict
from contextlib import contextmanager
from contextvars import ContextVar

from ..design import require
from .graph import TemporalGraphOperator
from .jodie import JodieOperator

_HISTORY = ContextVar("indexed_neighborhoods", default=None)


@contextmanager
def observe_retrieval():
    """Request-local instrumentation. No observer state is stored in the predictor."""
    rows = []
    token = _HISTORY.set(rows)
    try:
        yield rows
    finally:
        _HISTORY.reset(token)


def history_lookup(op, owner, tick, entries):
    observed = _HISTORY.get()
    if observed is not None and owner:
        observed.append(
            [
                int(owner) - 1,
                int(tick),
                [op.ordinals[slot - 1] for _, _, slot in entries],
            ]
        )


def neighborhood(op, owner):
    if isinstance(op, TemporalGraphOperator):
        slots = op.loader.e_id[owner].tolist()
        peers = op.loader.neighbors[owner].tolist()
        return [
            (op.ordinals[i], u) for i, u in zip(slots, peers, strict=True) if i >= 0
        ]
    return [(op.ordinals[i - 1], u) for i, u in op._incidences[owner]]


def components(op, owners=None, *, incidence=None):
    """Align the logical neighborhood, never compare a raw local slot across executions."""
    owners = set(range(op.nodes)) if owners is None else set(owners)
    global_row = {"cursor": len(op.events)}
    if incidence is None:
        # Direct definition for standalone observations and independent checks.
        incidence = {n: [] for n in owners}
        for e in op.events.values():
            for owner in (e.src, e.dst):
                if owner in owners:
                    incidence[owner].append(e.eid)
    require(incidence.keys() == owners, "incomplete incidence observation")
    rows = {str(n): {"incidence": incidence[n]} for n in sorted(owners)}
    rows["-1"] = global_row
    if isinstance(op, JodieOperator):
        global_row.update(
            memory=op.item_bank[op.dummy].tolist(), clock=op.item_clock[op.dummy]
        )
    for n in owners:
        row = rows[str(n)]
        if isinstance(op, JodieOperator):
            if n in op.users:
                i = op.users[n]
                previous = op.previous[i]
                row.update(
                    memory=op.user_bank[i].tolist(),
                    clock=op.user_clock[i],
                    previous_item=-1
                    if previous == op.dummy
                    else op.config["item_ids"][previous],
                )
            else:
                i = op.items[n]
                row.update(memory=op.item_bank[i].tolist(), clock=op.item_clock[i])
        else:
            members = neighborhood(op, n)
            row.update(
                neighbors=[e for e, _ in members], indexes=[u for _, u in members]
            )
            if isinstance(op, TemporalGraphOperator):
                row.update(
                    memory=op.memory.memory[n].tolist(),
                    clock=int(op.memory.last_update[n]),
                    messages=[op.pending_src.get(n, -1), op.pending_dst.get(n, -1)],
                )
    return rows


def dependencies(op, *, event=None, query=None, lookups=()):
    """The native graph operations read endpoints, retained role messages and selected peers."""
    fields = defaultdict(set)
    retrieved = defaultdict(list)
    update = event is not None
    ids = {event.src, event.dst} if update else {query.source, *query.candidates}
    writes = sorted(ids) if update else []
    if update:
        fields[-1].add("cursor")
    if isinstance(op, TemporalGraphOperator):
        for n in ids:
            fields[n].add("memory")
            if update:
                fields[n].add("clock")
            # DyRep consumes the attention frame when updating. TGN does so when scoring.
            if update == op.dyrep:
                fields[n].update(("neighbors", "indexes"))
                for eid, peer in neighborhood(op, n):
                    retrieved[str(n)].append(eid)
                    fields[peer].update(("memory", "clock"))
            if update:
                # The new role message replaces the old one before the two stores are read.
                for role, attr, current in (
                    ("source", op.pending_src, event.src),
                    ("destination", op.pending_dst, event.dst),
                ):
                    if n != current and n in attr:
                        fields[n].add("messages." + role)
                        old = op.events[attr[n]]
                        fields[old.src].add("memory")
                        fields[old.dst].add("memory")
    elif isinstance(op, JodieOperator):
        for n in ids:
            fields[n].add("memory")
            if update or n == query.source:
                fields[n].add("clock")
        if not update:
            fields[query.source].add("previous_item")
            previous = op.previous[op.users[query.source]]
            owner = -1 if previous == op.dummy else op.config["item_ids"][previous]
            fields[owner].add("memory")
    elif update:
        for n in ids:
            fields[n].update(("neighbors", "indexes"))
    else:
        for owner, _, eids in lookups:
            fields[owner].update(("neighbors", "indexes"))
            retrieved[str(owner)].extend(eids)
    return {
        "reads": sorted(n for n in fields if n >= 0),
        "writes": writes,
        "components": {str(n): sorted(fields[n]) for n in sorted(fields)},
        "retrieved": dict(retrieved),
        "lookups": list(lookups),
    }


def update_witness(op, event, trace):
    """Distinguish addresses written from pre-existing values actually used.

    The native singleton insertion copies up to K - width live incidences.
    These copies maintain the loader independently of attention or recurrence.
    """
    writes = {n: {"incidence"} for n in trace["writes"]}
    writes[-1] = {"cursor"}
    for owner in trace["writes"]:
        if isinstance(op, (TemporalGraphOperator, JodieOperator)):
            writes[owner].update(("memory", "clock"))
        if not isinstance(op, JodieOperator):
            writes[owner].update(("neighbors", "indexes"))
    if isinstance(op, JodieOperator):
        writes[event.src].add("previous_item")
    if isinstance(op, TemporalGraphOperator):
        overwritten = []
        maintenance = {}
        capacity = op.loader.size
        width = min(capacity, 1 + (event.src == event.dst))
        for owner in trace["writes"]:
            before = trace["before"][str(owner)]
            maintenance[str(owner)] = {
                name: before[name][: capacity - width]
                for name in ("neighbors", "indexes")
            }
        for j, (role, current) in enumerate(
            (("source", event.src), ("destination", event.dst))
        ):
            writes[current].add("messages." + role)
            old = trace["before"][str(current)]["messages"][j]
            if old != -1:
                overwritten.append({"owner": current, "role": role, "event": old})
        retained = {
            (str(row["owner"]), "messages." + row["role"])
            for row in trace["message_inputs"]
            if row["origin"] == "retained"
        }
        require(
            retained
            == {
                (owner, field)
                for owner, fields in trace["components"].items()
                for field in fields
                if field.startswith("messages.")
            },
            "native role consumption differs from the semantic read set",
        )
        trace.update(
            maintenance=maintenance,
            capacity=capacity,
            overwritten=overwritten,
            potential_messages={
                str(n): ["messages.destination", "messages.source"]
                for n in trace["writes"]
            },
        )
    trace["write_fields"] = {str(n): sorted(names) for n, names in writes.items()}
