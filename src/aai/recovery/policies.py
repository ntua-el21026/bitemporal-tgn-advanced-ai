"""Exact point-service transition laws adapted from Peppas, Part A v1.3.

Positions index immutable chronological events. An admission and an application
are different operations. The same transition laws drive the independent
accounting readback without importing any numerical library.
"""

from itertools import groupby

from ..design import require
from ..lineage import digest

FORMAT = "aai-full-cpu-checkpoint-v1"
ACCOUNTING = "aai-service-counters-v1"
COUNTS = [
    "admissions",
    "applications",
    "replayed",
    "repeats",
    "repairs",
    "s0_restores",
    "checkpoint_restores",
    "checkpoints",
    "oversize",
    "evictions",
    "invalidations",
    "checkpoint_reads",
    "checkpoint_read_bytes",
    "checkpoint_bytes",
    "pool_bytes",
    "peak_pool_bytes",
    "peak_staged_archive_bytes",
    "wait_ticks",
    "groups",
    "queries",
    "candidates",
    "eligible",
    "buffer_peak",
    "expiry_flushes",
    "overflow_flushes",
    "request_flushes",
    "terminal_flushes",
    "prefix_events_reused",
    "query_repairs",
    "buffer_fallbacks",
]


def rules(w, policy, pool_bytes, *, stride=None, capacity=32):
    require(
        policy in ("A", "B", "C", "D") and type(pool_bytes) is int and pool_bytes >= 0,
        "policy or pool",
    )
    dev = w.case.namespace == "development"
    if stride is None:
        stride = 4 if dev else 1024
    require(
        all(type(i) is int and i > 0 for i in (stride, capacity, w.ticks_per_second))
        and (dev or (capacity == 32 and stride in (1024, 64, 128, 256))),
        "policy thresholds",
    )
    return {
        "workload": w.key,
        "policy": policy,
        "pool_bytes": pool_bytes,
        "stride": stride,
        "capacity": capacity,
        "expiry_ticks": w.ticks_per_second,
        "slots": 2,
        "format": FORMAT,
        "accounting": ACCOUNTING,
    }


def effective(e):
    return [e.eid, e.src, e.dst, e.tick, e.available, e.feature]


def prefix(events, positions):
    return digest([effective(events[i]) for i in positions])


def first_difference(saved, new):
    """Zero-based first difference. None means saved is a prefix of new."""
    return next((i for i, x in enumerate(saved) if i >= len(new) or x != new[i]), None)


class Policy:
    def __init__(self, w, config, effects):
        self.w, self.config, self.effects = w, config, effects
        self.policy = config["policy"]
        self.arrival = sorted(
            range(len(w.events)), key=lambda i: (w.events[i].available, w.events[i].eid)
        )
        self.offset = 0
        self.group = 0
        self.committed, self.pending, self.deferred, self.pool = [], [], [], []
        self.actions = []
        self.counts = dict.fromkeys(COUNTS, 0)

    @property
    def deadline(self):
        if self.policy == "D" and self.pending:
            return (
                self.w.events[self.pending[0]].available + self.config["expiry_ticks"]
            )
        return None

    def snapshot(self):
        return {
            "group": self.group,
            "arrived": self.offset,
            "committed": self.committed.copy(),
            "pending": self.pending.copy(),
            "deferred": self.deferred.copy(),
            "deadline": self.deadline,
            "pool": self.pool.copy(),
            "counts": self.counts.copy(),
        }

    def _remove(self, slot, reason, **details):
        cp = self.pool.pop(slot)
        self.counts["pool_bytes"] -= cp["bytes"]
        self.counts[reason + "s"] += 1
        self.effects.drop(cp)
        self.actions.append({"action": reason, "pin": cp["pin"], **details})

    def _checkpoint(self, tick, phase):
        # The complete archive includes the typed state, ordered inputs, RNG,
        # weights and configuration. It has no delta or external parent.
        header = {
            "format": FORMAT,
            "workload": self.w.key,
            "group": self.group,
            "tick": tick,
            "phase": phase,
            "positions": self.committed.copy(),
            "prefix": prefix(self.w.events, self.committed),
        }
        entry = self.effects.capture(header)
        require(
            type(entry["bytes"]) is int
            and entry["bytes"] > 0
            and all(len(entry[k]) == 64 for k in ("pin", "live")),
            "checkpoint descriptor",
        )
        cp = header | entry
        size = cp["bytes"]
        c = self.counts
        c["checkpoints"] += 1
        c["checkpoint_bytes"] += size
        total = c["pool_bytes"] + size
        c["peak_staged_archive_bytes"] = max(c["peak_staged_archive_bytes"], total)
        limit = self.config["pool_bytes"]
        self.actions.append({"action": "write", "entry": cp})
        if size > limit:
            c["oversize"] += 1
            self.effects.drop(cp)
            self.actions.append({"action": "oversize", "pin": cp["pin"]})
            return
        while len(self.pool) >= self.config["slots"] or c["pool_bytes"] + size > limit:
            self._remove(0, "eviction")
        self.pool.append(cp)
        c["pool_bytes"] += size
        c["peak_pool_bytes"] = max(c["peak_pool_bytes"], c["pool_bytes"])

    def _restore(self, target):
        c = self.counts
        start = 0
        source = None
        while self.pool:
            cp = self.pool[-1]
            saved = cp["positions"]
            require(
                cp["prefix"] == prefix(self.w.events, saved),
                "effective checkpoint inputs",
            )
            difference = first_difference(saved, target)
            # Charge the read even for an incompatible entry. A bad encoding
            # or wrong state is an error, never a cache miss.
            self.effects.inspect(cp, difference is None)
            c["checkpoint_reads"] += 1
            c["checkpoint_read_bytes"] += cp["bytes"]
            if difference is not None:
                self._remove(-1, "invalidation", rank=difference)
                continue
            start = len(saved)
            source = cp["pin"]
            break
        if source is None:
            self.effects.reset()
            c["s0_restores"] += 1
        else:
            c["checkpoint_restores"] += 1
        c["prefix_events_reused"] += start
        self.actions.append(
            {"action": "restore", "source": source or "S0", "reused": start}
        )
        return start

    def _commit(self, delta, full=False):
        incoming = sorted(delta)
        old = self.committed
        late = bool(old and incoming and incoming[0] < old[-1])
        target = old + incoming
        if late:
            target.sort()
        start = len(old)
        if full or late:
            start = self._restore(target)
            self.counts["repairs"] += int(late)
            self.counts["replayed"] += len(target) - start
            self.counts["repeats"] += len(old) - start
            self.counts["buffer_fallbacks"] += int(self.policy == "D")
        self.effects.apply(target[start:])
        self.counts["applications"] += len(target) - start
        self.committed = target

    def _flush(self, reason, tick):
        if not self.pending:
            return
        self.counts[reason + "_flushes"] += 1
        self.counts["wait_ticks"] += sum(
            tick - self.w.events[i].available for i in self.pending
        )
        self.actions.append(
            {"action": reason, "tick": tick, "positions": self.pending.copy()}
        )
        self._commit(self.pending)
        self.pending.clear()

    def _expire(self, tick):
        deadline = self.deadline
        if deadline is not None and deadline <= tick:
            self._flush("expiry", deadline)

    def _admit(self, positions, tick, phase):
        self._expire(tick)
        c = self.counts
        before = c["admissions"]
        for i in positions:
            if self.policy == "D" and len(self.pending) == self.config["capacity"]:
                self._flush("overflow", tick)
            c["admissions"] += 1
            if self.policy == "B":
                self._commit([i])
            else:
                self.pending.append(i)
                if self.policy == "D":
                    c["buffer_peak"] = max(c["buffer_peak"], len(self.pending))
        stride = self.config["stride"]
        if self.policy == "B" and before // stride < c["admissions"] // stride:
            self._checkpoint(tick, phase)

    def ingress(self, tick, *, inclusive=False):
        """Stop before service. Inclusive ingress is reserved for a private anchor."""
        self.actions = []
        if self.deferred:
            self._admit(
                self.deferred, self.w.groups[self.group - 1].tick, "after_score"
            )
            self.deferred.clear()
        start = self.offset
        events = self.w.events
        while (
            self.offset < len(self.arrival)
            and events[self.arrival[self.offset]].available <= tick
        ):
            self.offset += 1
        for t, batch in groupby(
            self.arrival[start : self.offset], key=lambda i: events[i].available
        ):
            visible = []
            for i in batch:
                (
                    visible if inclusive or events[i].tick < tick else self.deferred
                ).append(i)
            self._admit(visible, t, "ingress")

        self._expire(tick)

    def repair(self):
        if self.policy == "D":
            last = self.group + 1 == len(self.w.groups)
            self._flush(
                "terminal" if last else "request", self.w.groups[self.group].tick
            )
        elif self.policy in ("A", "C"):
            self.counts["query_repairs"] += int(
                self.policy == "C" and bool(self.pending)
            )
            self._commit(self.pending, full=self.policy == "A")
            self.pending.clear()
        require(
            not self.pending
            and len(self.committed)
            == self.counts["admissions"]
            == self.offset - len(self.deferred),
            "incomplete service",
        )

    def finish(self, eligible):
        queries = self.w.groups[self.group].queries
        self.counts["queries"] += len(queries)
        self.counts["candidates"] += sum(len(q.input.candidates) for q in queries)
        self.counts["eligible"] += eligible
        self.counts["groups"] += 1
        self.group += 1
