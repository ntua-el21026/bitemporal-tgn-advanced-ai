"""Private canonical replay for N03, following Peppas, Part A v1.3.

An owner is scoped to one admitted predictor, assignment, predecessor, phase
and role. No state or answer is shared between CP and CA. An isolated
arm keeps one head and at most one earlier stable prefix. Continuous arms
may also retain the next invalidation point when several gaps overlap.
"""

from collections import Counter
from dataclasses import dataclass

from .design import require
from .lineage import digest

# Pre and post CP, CA, CH, and a separate original-continuation audit.
ARMS = frozenset(
    (phase, arm) for phase in ("pre", "post") for arm in ("CP", "CA", "CH")
) | {("audit", "CA")}


@dataclass(frozen=True)
class Point:
    owner: object
    inputs: tuple
    reads: Counter
    writes: Counter
    seal: str

    def check(self, scope):
        require(
            digest((scope, self.inputs, self.reads, self.writes, self.owner.identity()))
            == self.seal,
            "changed canonical prefix or live owner",
        )


def _save(scope, owner, inputs, reads, writes, pin=None):
    return Point(
        owner,
        inputs,
        reads,
        writes,
        digest((scope, inputs, reads, writes, pin or owner.identity())),
    )


class Prefixes:
    """Bounded, process-local capability. No persistent hit or saved answer."""

    def __init__(self, case, frame, binding, metrics):
        self.case = case
        self.frame = frame
        self.initial = case.op.identity()
        self.context = digest(
            [
                "diagnostic-canonical-v1",
                case.key,
                self.initial,
                frame.unit.key,
                frame.mapping(len(frame.groups) - 1),
                binding,
                "point-strict/inclusive-availability; hindsight at event tick",
            ]
        )
        self.metrics = metrics
        self.arms = {}
        self.keys = {}

    def _key(self, e):
        # The projection and feature tuples are immutable within the batch.
        # Reject a changed source, transform or stream even if its ID matches.
        raw = self.frame.by_id[e.eid]
        if e is not raw:
            require(
                type(e) is type(raw)
                and e.src == raw.src
                and e.dst == raw.dst
                and e.source == raw.source
                and e.destination == raw.destination
                and e.tick == raw.tick
                and e.feature is raw.feature
                and e.available == raw.tick,
                "substituted effective input",
            )
        key = e.eid, e.available
        if key not in self.keys:
            self.keys[key] = digest(
                [
                    e.eid,
                    e.source,
                    e.destination,
                    e.src,
                    e.dst,
                    e.tick,
                    e.available,
                    e.feature,
                ]
            )
        return self.keys[key]

    def _boundaries(self, name, phase, tick, events):
        # No ever-visible earlier event can become hidden on a later
        # point decision. Stop the safe prefix at the first actual hole.
        # A CP pre-probe uses the fixed parent history for the whole batch.
        boundary = len(events)
        if phase != "audit" and not (phase == "pre" and name == "CP"):
            for i, e in enumerate(self.frame.ordered):
                if i >= len(events) or e.tick >= tick:
                    break
                if e.available > tick:
                    boundary = i
                    break
        return (boundary,) if boundary < len(events) else ()

    def prepare(self, name, events, *, phase, tick):
        from .acquire import _update

        arm = (phase, name)
        require(arm in ARMS, "unknown canonical role")
        role = phase + "_" + name
        m = self.metrics
        m[role + "_calls"] += 1
        scope = (self.context, phase, name)
        inputs = tuple(self._key(e) for e in events)
        # Compare actual effective content, including a formerly hidden H
        # row's changing availability. Never use a length or endpoint alone.
        old = self.arms.pop(arm, ())
        selected = None
        for saved in old:
            saved.check(scope)
            size = len(saved.inputs)
            if size <= len(inputs) and inputs[:size] == saved.inputs:
                if selected is None or size > len(selected.inputs):
                    selected = saved
            else:
                m[role + "_incompatible"] += 1
        if selected is None:
            owner, initial = self.case.op.fork_with_identity()
            require(initial == self.initial, "changed S0")
            reads, writes = Counter(), Counter()
            restored = 0
        else:
            owner, reads, writes = selected.owner, selected.reads, selected.writes
            restored = len(selected.inputs)
            m[role + "_hits"] += 1
        m[role + "_reused"] += restored
        m[role + "_steps"] += len(events) - restored
        m["prefix_restore_distance"] += len(events) - restored

        boundaries = self._boundaries(name, phase, tick, events)
        retained = []
        for boundary in boundaries:
            if boundary < restored:
                # The head still matches. Retain the earlier independent
                # checkpoint in case the hole opens at a later decision.
                retained.extend(
                    s
                    for s in old
                    if len(s.inputs) == boundary and s.inputs == inputs[:boundary]
                )
            else:
                _update(owner, events[restored:boundary], reads, writes)
                child, pin = owner.fork_with_identity()
                retained.append(
                    _save(scope, owner, inputs[:boundary], reads, writes, pin)
                )
                owner, reads, writes = child, reads.copy(), writes.copy()
                restored = boundary
        _update(owner, events[restored:], reads, writes)
        if selected is not None and len(selected.inputs) == len(inputs):
            retained.append(selected)
        else:
            retained.append(_save(scope, owner, inputs, reads, writes))
        require(len(retained) <= 1 + len(boundaries) <= 3, "prefix capacity")
        self.arms[arm] = tuple(retained)
        m["prefix_owners_peak"] = max(
            m["prefix_owners_peak"], sum(map(len, self.arms.values()))
        )
        return owner, reads, writes

    def close(self):
        for (phase, name), slots in self.arms.items():
            for item in slots:
                item.check((self.context, phase, name))
        self.metrics["prefix_owners_released"] += sum(map(len, self.arms.values()))
        self.arms.clear()
        self.keys.clear()
