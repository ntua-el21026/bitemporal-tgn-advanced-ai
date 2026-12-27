"""Authenticated, bounded canonical owners for one ordered N03 trajectory."""

from bisect import bisect_left
from os import getpid
from weakref import WeakKeyDictionary

from .design import require
from .lineage import digest
from .prefixes import Prefixes

# One parked trajectory per admitted process-local capability. The value holds
# no Case, journal, trajectory frame or predictions. Dropping the admission
# therefore releases the detached owners too.
_parked = WeakKeyDictionary()


def discard(case):
    _parked.pop(case, None)


def _manifest(context, predecessor, arms):
    return digest(
        [
            context,
            predecessor,
            sorted((key, [p.seal for p in points]) for key, points in arms.items()),
        ]
    )


class Continuous(Prefixes):
    """Retain the stable prefix and, for overlapping gaps, the next invalidation.

    The availability calendar only determines where to detach. A hit always
    requires the exact effective input words and a live, independent owner.
    """

    def __init__(self, case, frame, binding, metrics, predecessor, *, audit=False):
        super().__init__(case, frame, binding, metrics)
        self.ticks = tuple(frame.tick(g) for g in frame.positions)
        self.context = digest(["continuous-v1", getpid(), self.context, self.ticks])
        self.cuts = {}
        # Original predecessor audits never consume a parked trajectory.
        saved = None if audit else _parked.pop(case, None)
        if saved is not None:
            context, previous, seal, arms = saved
            require(
                seal == _manifest(context, previous, arms), "changed parked prefixes"
            )
            if context == self.context and previous == predecessor:
                # The writer has already authenticated every predecessor. Each
                # candidate will also check its owner and counters before use.
                self.arms = arms
                metrics["continuous_resumes"] += 1
            else:
                metrics["continuous_misses"] += 1

    def _boundaries(self, name, phase, tick, events):
        i = bisect_left(self.ticks, tick)
        require(i < len(self.ticks) and self.ticks[i] == tick, "unregistered cutoff")
        # Pre-CP contains the preceding decision's incorporated membership.
        # It trails pre-CA and pre-CH by one request, including at a tie.
        if (phase, name) == ("pre", "CP"):
            if not i:
                require(not events, "nonempty initial pre-CP")
                return ()
            i -= 1
        key = i, name == "CH"
        if key in self.cuts:
            return self.cuts[key]
        cutoff = self.ticks[i]
        # An absent physical row becomes an insertion in CP/CA. In CH it
        # replaces an existing row whose effective availability was its tick.
        # Keep the first hole and the first row that will change next. If
        # several gaps open together only the earliest one can be decisive.
        position, first, upcoming, opening = 0, None, None, len(self.ticks)
        for row in self.frame.ordered:
            if row.tick >= cutoff or position >= len(events):
                break
            if row.available > cutoff:
                at = bisect_left(self.ticks, row.available, i + 1)
                if at < opening:
                    if first is None:
                        first = position
                    upcoming, opening = position, at
                if opening == i + 1:
                    break
                if name != "CH":
                    continue
            position += 1
        self.cuts[key] = tuple(sorted({p for p in (first, upcoming) if p}))
        return self.cuts[key]

    def park(self, predecessor):
        # Called only after authenticated readback and the last durable group
        # of a partial segment. Transfer ownership, never lend a mutable head.
        _parked[self.case] = (
            self.context,
            predecessor,
            _manifest(self.context, predecessor, self.arms),
            self.arms,
        )
        self.arms = {}
        self.keys.clear()
