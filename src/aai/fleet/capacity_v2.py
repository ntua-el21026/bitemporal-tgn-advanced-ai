"""Pre-issue physical reservation for simultaneous N03 successor jobs."""

from ..design import require
from . import graph, packages, storage


def peak(
    layout,
    jobs,
    journal_limits,
    retained,
    live,
    recovery,
    queries,
    *,
    tasks=None,
    volumes=None,
    reserve=None,
):
    """Include every active copy. One package per lane, with no sibling discount.

    The caller holds the writer fence and supplies only free, qualified lanes.
    Protected recovery, release and preservation costs outside the historical
    baseline must be explicit, including temporary copies.
    """
    if tasks is None:
        tasks = graph.compile_plan()
    slots = layout["slots"]
    require(jobs and jobs.keys() <= slots.keys(), "unqualified package lane")
    concurrent = [*live, *recovery]
    reader = layout.get("verification")
    if reader:
        concurrent.append(
            {
                "controller": {
                    "retained": reader["retained_bytes"],
                    "temporary": reader["temporary_bytes"],
                }
            }
        )
    seen = set()
    for lane, (package, limits) in jobs.items():
        require(limits.collect_ns <= layout["until_ns"], "collection past authority")
        charge = packages.reservation(package, tasks, slots[lane], limits, queries)
        for batch in package.batches:
            # Packet limits are physical maxima, never a mean over siblings.
            # Every committed packet must also fit at the receiver. The
            # residual approved envelope covers inputs, metadata and logs.
            envelope = storage.charge(slots[lane], tasks[batch.key])
            require(
                all(
                    len(batch.positions) * (limits.packet + 16384) <= v["retained"]
                    and limits.packet <= v["temporary"]
                    for v in envelope.values()
                ),
                "packet bounds exceed a controller or worker envelope",
            )
            for group, _ in batch.positions:
                position = (package.unit, group)
                require(position not in seen, "overlapping package reservations")
                seen.add(position)
        concurrent.append(charge)
    for reservation in concurrent:
        require(
            reservation
            and reservation.keys() <= journal_limits.keys()
            and all(
                set(v) == {"retained", "temporary"}
                and all(type(n) is int and n >= 0 for n in v.values())
                for v in reservation.values()
            ),
            "unbounded volume or invalid charge",
        )
    require(
        retained.keys() <= journal_limits.keys()
        and all(type(n) is int and n >= 0 for n in retained.values()),
        "historic charges",
    )
    if volumes is not None:
        require(
            set(volumes) == set(journal_limits)
            and all(
                retained.get(host, 0)
                == max(0, row["allocated"] - journal_limits[host]["initial"])
                + row["ambiguous"]
                for host, row in volumes.items()
            ),
            "retained allocation differs from inventory",
        )
        return storage.physical(journal_limits, volumes, concurrent, reserve)
    return storage.check(
        journal_limits, {k: retained.get(k, 0) for k in journal_limits}, concurrent
    )
