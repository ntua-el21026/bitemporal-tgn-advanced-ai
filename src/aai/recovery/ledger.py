"""Independent, model-free accounting from physical identities and observed operations.

Build the admission calendar from event and request clocks, independently
of the service cursor. No policy transition or numerical operator runs here.
"""

from bisect import bisect_left
from collections import Counter, defaultdict
from hashlib import sha256

from ..design import require
from ..readback import canonical


def warm_roles(case):
    """Last opposite endpoints for TGN roles addressable during the fixed horizon."""
    if case.model == "M2":
        return [], []
    require(case.model == "M1", "unknown access semantics")
    owners = {n for e in case.events[:2048] for n in (e.src, e.dst)}
    src, dst = {}, {}
    for e in case.warmup:
        if e.src in owners:
            src[e.src] = e.dst
        if e.dst in owners:
            dst[e.dst] = e.src
    return sorted(src.items()), sorted(dst.items())


class Access:
    """Derive update addresses from physical endpoints, independent of Runtime."""

    def __init__(self, workload):
        case = workload.case
        self.events = workload.events
        self.tgn = case.model == "M1"
        require(self.tgn or case.model == "M2", "unknown access semantics")
        initial = case.warm_roles if hasattr(case, "warm_roles") else warm_roles(case)
        self.source, self.destination = map(dict, initial)
        self.cache = [None] * len(self.events)
        self.restore([])

    def restore(self, prefix):
        self.src, self.dst = {}, {}
        if self.tgn:
            for i in prefix:
                e = self.events[i]
                self.src[e.src], self.dst[e.dst] = e.dst, e.src

    def step(self, i):
        e = self.events[i]
        # Singleton evaluation replaces both current roles before reading.
        source = destination = None
        if self.tgn:
            if e.src != e.dst:
                source = self.src.get(e.dst, self.source.get(e.dst))
                destination = self.dst.get(e.src, self.destination.get(e.src))
            self.src[e.src], self.dst[e.dst] = e.dst, e.src
        context = source, destination
        cached = self.cache[i]
        if cached is not None and cached[0] == context:
            return cached[1]

        endpoints = sorted({e.src, e.dst})
        fields = {n: ["clock", "memory"] for n in endpoints}
        if source is not None:
            fields[e.dst].append("messages.source")
            fields.setdefault(source, ["memory"])
        if destination is not None:
            fields[e.src].append("messages.destination")
            fields.setdefault(destination, ["memory"])
        witness = {
            "reads": sorted(fields),
            "writes": endpoints,
            "components": {"-1": ["cursor"], **{str(n): v for n, v in fields.items()}},
            "retrieved": {},
            "lookups": [],
        }
        word = sha256(canonical(witness)).digest()
        self.cache[i] = context, word
        return word


class Ledger:
    def __init__(self, workload, config, *, access=None):
        self.access = access
        self.events = workload.events
        self.policy = config["policy"]
        self.config = config
        self.ticks = [g.tick for g in workload.groups]
        self.batches = defaultdict(lambda: defaultdict(list))
        self.held = defaultdict(list)
        self.delayed = []
        identities = set()
        for i, e in enumerate(self.events):
            require(e.eid not in identities and e.tick <= e.available, "physical event")
            identities.add(e.eid)
            first = bisect_left(self.ticks, e.available)
            if first == len(self.ticks):
                self.delayed.append(i)
                continue
            held = self.ticks[first] == e.tick
            if held:
                self.held[first].append(i)
            self.batches[first + held][e.available, held].append(i)
        self.n = Counter()
        self.pending = []
        self.committed = []
        self.applied = set()
        self.archives = []
        self.requests = 0
        self.exposure = {
            "repairs_with_checkpoint": 0,
            "fifo_opportunities": 0,
            "creations_with_retained": 0,
            "slot_pressure": 0,
            "byte_pressure": 0,
        }

    def _consume(self, action):
        require(next(self.actions, None) == action, "independent operation ledger")

    def _restore(self, target):
        source, prefix = "S0", 0
        if self.archives:
            self.exposure["repairs_with_checkpoint"] += 1
        while self.archives:
            saved, size, pin = self.archives[-1]
            self.n["checkpoint_reads"] += 1
            self.n["checkpoint_read_bytes"] += size
            if saved == target[: len(saved)]:
                source, prefix = pin, len(saved)
                break
            first = next(i for i, old in enumerate(saved) if target[i] != old)
            self._consume({"action": "invalidation", "pin": pin, "rank": first})
            self.n["invalidations"] += 1
            self.n["pool_bytes"] -= size
            self.archives.pop()
        self._consume({"action": "restore", "source": source, "reused": prefix})
        self.n["s0_restores" if source == "S0" else "checkpoint_restores"] += 1
        self.n["prefix_events_reused"] += prefix
        self.n["replayed"] += len(target) - prefix
        if self.access is not None:
            self.access.restore(target[:prefix])
        return prefix

    def _apply(self, incoming):
        if not incoming and self.policy != "A":
            return
        length = len(self.committed)
        repair = length > 0 and bool(incoming) and min(incoming) < self.committed[-1]
        if repair or self.policy == "A":
            self.n["repairs"] += int(repair)
            self.n["buffer_fallbacks"] += int(self.policy == "D")
            target = sorted(self.committed + incoming)
            start = self._restore(target)
            self.committed = target
            steps = target[start:]
        else:
            steps = sorted(incoming)
            self.committed.extend(steps)
        for i in steps:
            require(next(self.steps, None) == i, "independent application order")
            if self.access is not None:
                require(
                    next(self.words, None) == (i, self.access.step(i)),
                    "independent update access",
                )
            eid = self.events[i].eid
            self.n["applications"] += 1
            self.n["repeats"] += int(eid in self.applied)
            self.applied.add(eid)

    def _archive(self, tick, held):
        action = next(self.actions, {})
        require(action.get("action") == "write", "missing checkpoint")
        cp = action["entry"]
        size, pin = cp["bytes"], cp["pin"]
        require(
            cp["positions"] == self.committed
            and cp["group"] == self.requests
            and cp["tick"] == tick
            and cp["phase"] == ("after_score" if held else "ingress")
            and type(size) is int
            and size > 0,
            "wrong checkpoint boundary",
        )
        n = self.n
        limit = self.config["pool_bytes"]
        n["checkpoints"] += 1
        n["checkpoint_bytes"] += size
        n["peak_staged_archive_bytes"] = max(
            n["peak_staged_archive_bytes"], n["pool_bytes"] + size
        )
        self.exposure["creations_with_retained"] += int(bool(self.archives))
        if size > limit:
            self._consume({"action": "oversize", "pin": pin})
            n["oversize"] += 1
            return
        slots = self.config["slots"]
        self.exposure["slot_pressure"] += int(len(self.archives) >= slots)
        self.exposure["byte_pressure"] += int(n["pool_bytes"] + size > limit)
        self.exposure["fifo_opportunities"] += int(
            len(self.archives) >= slots or n["pool_bytes"] + size > limit
        )
        self.archives.append((self.committed.copy(), size, pin))
        n["pool_bytes"] += size
        while len(self.archives) > slots or n["pool_bytes"] > limit:
            _, old, discard = self.archives.pop(0)
            self._consume({"action": "eviction", "pin": discard})
            n["pool_bytes"] -= old
            n["evictions"] += 1
        n["peak_pool_bytes"] = max(n["pool_bytes"], n["peak_pool_bytes"])

    def _deadline(self):
        if self.pending and self.policy == "D":
            return (
                min(self.events[i].available for i in self.pending)
                + self.config["expiry_ticks"]
            )

    def _flush(self, reason, tick):
        self._consume({"action": reason, "tick": tick, "positions": self.pending})
        self.n[reason + "_flushes"] += 1
        self.n["wait_ticks"] += sum(
            tick - self.events[i].available for i in self.pending
        )
        self._apply(self.pending)
        self.pending = []

    def _inspect(self, snapshot, held):
        require(
            snapshot["pending"] == self.pending
            and snapshot["committed"] == self.committed
            and snapshot["deadline"] == self._deadline()
            and snapshot["deferred"] == held
            and snapshot["arrived"] == self.n["admissions"] + len(held)
            and snapshot["group"] == self.n["groups"]
            and [(x["positions"], x["bytes"], x["pin"]) for x in snapshot["pool"]]
            == self.archives,
            "independent service backlog",
        )
        self._counts(snapshot["counts"])

    def _counts(self, values):
        require(
            all(type(v) is int and self.n[k] == v for k, v in values.items())
            and self.n.keys() <= values.keys(),
            "independent service counters",
        )

    def check(self, group, row, steps, eligible, *, words=()):
        self.words = iter(words)
        self.actions = iter(row["actions"])
        self.steps = iter(steps)
        n = self.n
        stride = self.config["stride"]

        def order(i):
            return self.events[i].eid

        for (tick, held), incoming in sorted(self.batches[self.requests].items()):
            before = n["admissions"]
            for i in sorted(incoming, key=order):
                deadline = self._deadline()
                if deadline is not None and deadline <= tick:
                    self._flush("expiry", deadline)
                if self.policy == "D" and len(self.pending) >= self.config["capacity"]:
                    self._flush("overflow", tick)
                if self.policy == "B":
                    self._apply([i])
                else:
                    self.pending.append(i)
                    if self.policy == "D":
                        n["buffer_peak"] = max(n["buffer_peak"], len(self.pending))
            n["admissions"] += len(incoming)
            if (
                self.policy == "B"
                and n["admissions"] - before >= stride - before % stride
            ):
                self._archive(tick, held)
        deadline = self._deadline()
        if deadline is not None and deadline <= group.tick:
            self._flush("expiry", deadline)
        held = sorted(self.held[self.requests], key=order)
        self._inspect(row["prepared"]["policy"], held)
        self.requests += 1
        if self.policy == "D" and self.pending:
            self._flush(
                "terminal" if self.requests == len(self.ticks) else "request",
                group.tick,
            )
        if self.policy in ("A", "C"):
            n["query_repairs"] += int(self.policy == "C" and bool(self.pending))
            self._apply(self.pending)
            self.pending = []
        require(
            next(self.actions, None) is None
            and next(self.steps, None) is None
            and next(self.words, None) is None,
            "unaccounted action or application",
        )
        n["groups"] += 1
        n["queries"] += len(group.queries)
        n["candidates"] += sum(len(q.input.candidates) for q in group.queries)
        n["eligible"] += eligible
        self._inspect(row["post"], held)

    def finish(self, measured):
        terminal = measured["terminal"]
        held = self.held[len(self.ticks) - 1]
        require(
            self.requests == len(self.ticks)
            and not self.pending
            and terminal["delayed"] == self.delayed
            and sorted(self.committed + held + self.delayed)
            == list(range(len(self.events)))
            and len(self.applied) == self.n["admissions"] == len(self.committed),
            "independent terminal obligations",
        )
        self._counts(measured["counts"])
        if self.policy == "B":
            return dict(
                self.exposure,
                retained=self.n["checkpoints"] - self.n["oversize"],
                terminal_retained=len(self.archives),
                restore_opportunities=self.n["repairs"],
                invalidation_opportunities=self.n["checkpoint_reads"],
                creation_ceiling=sum(e.tick < self.ticks[-1] for e in self.events)
                // self.config["stride"],
                stride=self.config["stride"],
                slots=self.config["slots"],
            )
