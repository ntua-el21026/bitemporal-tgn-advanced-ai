"""Named unit execution and raw, authenticated readback for the same predictor."""

from dataclasses import asdict, dataclass, field
from functools import cached_property
from pathlib import Path
from time import monotonic_ns

from . import acquire
from .admission import verify_case
from .assignment import Cursor, Frame
from .design import require
from .lineage import digest
from .outcomes import Warmup
from .plan import plan


@dataclass
class Series:
    key: str
    namespace: str
    mapping: dict
    pins: dict = field(default_factory=dict)
    boundaries: dict = field(default_factory=dict)
    pre: list = field(default_factory=list)
    post: list = field(default_factory=list)
    exposures: list = field(default_factory=list)
    extra: list = field(default_factory=list)
    available: list = field(default_factory=list)

    @property
    def seal(self):
        return digest(
            [self.key, self.namespace, self.mapping, sorted(self.pins.items())]
        )


def _cursor(boundary):
    c = boundary["cursor"]
    return Cursor(tuple(c["processed"]), tuple(c["pending"]), c["arrived"])


class Worker:
    def __init__(self, study, case, journal, *, readonly=False):
        if readonly:
            from .sealed import verify_sealed

            verify_sealed(case)
        else:
            verify_case(case)
        self.case = case
        require(
            case.role == "diagnosis" and case.namespace == journal.namespace,
            "wrong role or store",
        )
        self.journal = journal
        self.study = study
        self.units = plan(study)
        self.warm = Warmup(case.warmup)

    @cached_property
    def version(self):
        here = Path(__file__).parent
        files = (
            "assignment",
            "acquire",
            "journal",
            "worker",
            "plan",
            "outcomes",
            "exposure",
            "interventions",
        )
        return digest(
            [asdict(self.study), [(f, (here / (f + ".py")).read_text()) for f in files]]
        )

    def frame(self, u):
        require(
            (u.dataset, u.model, u.training_seed)
            == (self.case.dataset, self.case.model, self.case.seed)
            and self.units[u.key] == u,
            "foreign route",
        )
        return Frame(self.study, u, self.case)

    def _prior(self, u, group, parent):
        k = max((i for i in parent.pins if i < group), default=None)
        return k, parent.boundaries[k] if k is not None else None

    def _open(self, u, series, k):
        if k is None:
            return acquire.restore(self.case, None, None)
        rec, blob, pin = self.journal.load(u, k, resume=True)
        require(series.pins[k] == pin, "lost boundary")
        return acquire.restore(self.case, rec, blob)

    def _child(self, u, frame, group, parent):
        original = self.units[u.parents[0]]
        k, _ = self._prior(u, group, parent)
        b = self._open(original, parent, k)
        initial = digest(b.identity())
        child = b.fork()
        record = acquire.request(self.case, frame, group, child, self.warm)
        require(digest(b.identity()) == initial, "discarded branch mutated parent")
        # A detached next transition must reproduce the authentic answer and
        # exact post-score state. A terminal parent receives no artificial drain.
        next_group = min((i for i in parent.pins if k is None or i > k), default=None)
        if next_group is not None:
            ref = parent.boundaries[next_group]
            nxt = b.fork()
            nxt.cursor, q = frame.advance(nxt.cursor, frame.tick(next_group))
            acquire._update(
                nxt.live, [frame.by_id[t] for t in q], nxt.reads, nxt.writes, nxt.twin
            )
            layout = frame.queries(next_group)
            scores, access = acquire._score(nxt.live, layout)
            nxt.reads.update(str(i) for t in access for i in t["reads"])
            expected = self._parent_record(original, parent, next_group)["post"][
                "probe"
            ]["arms"]["D"]
            require(
                digest([scores, access])
                == digest([expected["scores"], expected["access"]])
                and digest(nxt.identity()) == digest(ref),
                "parent continuation after fork",
            )
        require(initial == digest(b.identity()), "changed terminal owner")
        record["isolation"] = {
            "predecessor": k,
            "successor": next_group,
            "unchanged": initial,
            "terminal": parent.pins[max(parent.pins)],
        }
        return record, b""

    def _parent_record(self, u, series, i):
        rec, _, pin = self.journal.load(u, i)
        require(series.pins[i] == pin, "parent substituted")
        return rec

    def _special(self, u, frame, parent, existing=None):
        from .interventions import catalog, check_catalog, check_swaps, swaps

        origin = self.units[u.parents[0]]
        results, rows = [], []
        for i in frame.positions:
            available = frame.history(frame.tick(i), Cursor())["A"]
            if u.family == "catalog":
                if existing is None:
                    d = self._open(origin, parent, i).live
                    ca = acquire.cold(self.case, available)[0]
                    item = catalog(self.case, frame, i, d, ca)
                else:
                    item = existing[len(results)]
                probe = self._parent_record(origin, parent, i)["post"]["probe"]
                rows.extend(check_catalog(item, frame, i, probe))
            else:
                item = (
                    swaps(self.case, frame, i, available)
                    if existing is None
                    else existing[len(results)]
                )
                rows.extend(check_swaps(item, frame, i, available))
            results.append(item)
            if u.family == "intervention" and item is not None:
                break
        require(
            existing is None or len(existing) == len(results), "intervention search"
        )
        return results, rows

    def read(self, u, cache=None, partial=False):
        """Reopen parents from their independently authenticated physical groups."""
        if cache is None:
            cache = {}
        if u.key not in cache:
            parents = [self.read(self.units[k], cache) for k in u.parents]
            result = self._walk(u, parents, partial=partial)
            if not partial:
                cache[u.key] = result
            return result
        return cache[u.key]

    def execute(self, u, groups=None, *, limit=None):
        """One unit only. Previously committed groups must pass normal readback."""
        verify_case(self.case)
        frame = self.frame(u)
        cache = {}
        parents = [self.read(self.units[k], cache) for k in u.parents]
        if u.family == "isolated":
            groups = tuple(groups or ())
            require(
                groups
                and len(set(groups)) == len(groups)
                and set(groups) <= set(frame.positions),
                "explicit unique isolated child positions required",
            )
            # Reuse only the immutable assignment and its descriptive accounting.
            # Each child opens the independently pinned preceding boundary.
            mapping = acquire.describe(frame, self.case)
            for g in groups:
                with self.journal.writer(u, g) as attempt:
                    self._walk(
                        u, parents, attempt=attempt, only=g, prepared=(frame, mapping)
                    )
            return len(groups)
        require(groups is None, "child request on a continuous path")
        with self.journal.writer(u) as attempt:
            return len(
                self._walk(
                    u,
                    parents,
                    attempt=attempt,
                    limit=limit,
                    prepared=(frame, acquire.describe(frame, self.case)),
                ).pins
            )

    def _walk(
        self,
        u,
        parents,
        *,
        attempt=None,
        partial=False,
        only=None,
        limit=None,
        prepared=None,
    ):
        if prepared is None:
            f = self.frame(u)
            mapping = acquire.describe(f, self.case)
        else:
            f, mapping = prepared
        j = self.journal
        series = Series(u.key, j.namespace, mapping)
        parent = parents[0] if parents else None
        if u.family in ("isolated", "dense", "catalog", "intervention"):
            require(parent.mapping["prefix"] == f.prefix, "common physical mapping")
        binding = digest(
            [self.case.key, self.version, series.mapping, [p.seal for p in parents]]
        )
        isolated = u.family == "isolated"
        special = u.family in ("catalog", "intervention")
        ids = (only,) if only is not None else ((-1,) if special else f.positions)
        b, previous = None, None
        for g in ids:
            start = monotonic_ns()
            if limit is not None and len(series.pins) >= limit:
                break
            if isolated:
                _, prior = self._prior(u, g, parent)
            else:
                prior = series.boundaries.get(previous)
            cursor = _cursor(prior) if prior else Cursor()
            last = series.pins.get(previous) if not isolated else None
            checked = None
            if j.path(u, g).is_file():
                rec, _, pin = j.load(u, g)
                require(
                    rec["binding"] == binding and rec["previous"] == last,
                    "incompatible attempt or prefix",
                )
                if special:
                    _, series.extra = self._special(u, f, parent, rec["special"])
                b = None
            elif attempt:
                if j.namespace == "production":
                    from .campaign import require_clock

                    require_clock(j.base.parents[1])
                if isolated:
                    rec, blob = self._child(u, f, g, parent)
                elif special:
                    items, series.extra = self._special(u, f, parent)
                    rec, blob = {"special": items}, b""
                else:
                    if b is None:
                        b = self._open(u, series, previous)
                    rec = acquire.request(self.case, f, g, b, self.warm)
                    blob = b.live.dump()
                rec.update(
                    group=g,
                    binding=binding,
                    previous=last,
                    attempt=attempt,
                    unit=u.key,
                    namespace=j.namespace,
                )
                if j.namespace == "production":
                    require(
                        require_clock(j.base.parents[1]) == self.case.decision["clock"],
                        "expired group",
                    )
                if not special:
                    # Do not publish a cursor until the independent readback has passed.
                    checked = acquire.read_request(
                        self.case,
                        f,
                        g,
                        cursor,
                        rec,
                        self.warm,
                        prior["reference"] if prior else (),
                    )
                pin = j.save(u, g, rec, blob, start)
            elif partial:
                if isolated:
                    continue
                break
            else:
                raise FileNotFoundError(f"Missing {u.key} at {g}")
            if not special:
                if isolated:
                    iso = rec["isolation"]
                    require(
                        iso["predecessor"] == self._prior(u, g, parent)[0]
                        and iso["terminal"] == parent.pins[max(parent.pins)],
                        "isolated parent",
                    )
                (pre, post), _ = checked or acquire.read_request(
                    self.case,
                    f,
                    g,
                    cursor,
                    rec,
                    self.warm,
                    prior["reference"] if prior else (),
                )
                if u.family == "original":
                    # A common physical position has the same bit on both axes.
                    r = f.tick(g)
                    membership = bytes(
                        e.available <= r for e in f.ordered if e.tick < r
                    )
                    series.available.append(int.from_bytes(membership, "little"))
                series.pre.append(pre)
                series.post.append(post)
                series.exposures.append(rec["exposure"])
                series.boundaries[g] = rec["boundary"]
            series.pins[g] = pin
            previous = g
        return series
