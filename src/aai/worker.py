"""Named unit execution and raw, authenticated readback for the same predictor."""

from collections import Counter
from dataclasses import asdict, dataclass, field
from functools import cached_property, lru_cache
from itertools import groupby
from pathlib import Path
from time import monotonic_ns

from . import acquire, restart
from .admission import verify_case
from .assignment import Cursor, Frame
from .canonical import Continuous, discard
from .design import require
from .lineage import digest
from .outcomes import Warmup
from .plan import plan
from .prefixes import Prefixes
from .progress import guard


@dataclass
class Series:
    key: str
    namespace: str
    mapping: dict
    pins: dict = field(default_factory=dict)
    attempts: dict = field(default_factory=dict)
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


class _Layouts:
    """One bounded set of immutable physical layouts. No cached predictions."""

    def __init__(self, frame):
        self.frame = frame
        self.queries = lru_cache(maxsize=12)(frame.queries)

    def __getattr__(self, key):
        return getattr(self.frame, key)


@dataclass
class _Batch:
    predecessor: int | None
    original: object
    canonical: object
    owner: object = None
    base: tuple | None = None
    successor: dict | None = None
    witness: str | None = None


class Worker:
    def __init__(
        self,
        study,
        case,
        journal,
        *,
        readonly=False,
        simple=False,
        batch=True,
        prefixes=True,
        layouts=True,
        warm_words=True,
        fast_fork=True,
    ):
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
        require(
            not simple or journal.namespace == "development", "simple benchmark only"
        )
        self.simple = simple
        self.batch = batch and not simple
        self.prefixes = prefixes and not simple
        self.layouts = layouts and not simple
        self.warm_words = warm_words and not simple
        self.fast_fork = fast_fork and not simple
        self.metrics = Counter()
        self.depths = []
        self.journal = journal
        journal.attach(case)
        self.study = study
        self.units = plan(study)
        self.warm = Warmup(case.warmup)

    @cached_property
    def version(self):
        here = Path(__file__).parent
        files = (
            "assignment",
            "acquire",
            "canonical",
            "prefixes",
            "journal",
            "restart",
            "deltas",
            "worker",
            "plan",
            "progress",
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

    def _open(self, u, series, k, *, resident=None, canonical=None):
        if k is None:
            return acquire.restore(self.case, None, None)
        if canonical is not None:
            frame = canonical.frame
        else:
            frame = resident.original if resident else self.frame(u)
        pos = frame.positions.index(k)
        depth = 0 if self.simple else pos % restart.PERIOD
        base = frame.positions[pos - depth]
        rec, blob, pin = self.journal.load(u, base, resume=True)
        require(series.pins[base] == pin, "lost boundary")
        self.depths.append(depth)
        if self.simple:
            return acquire.restore(self.case, rec, blob)
        live = restart.reopen(self.case, frame, rec, blob)
        b = acquire.restore(self.case, rec, None, live=live)
        # A detached child's CA owner is scoped to the extension frame.
        # Replay of a long original restart needs a distinct physical frame,
        # context and access history. A single step has no prefix to reuse.
        audit = None
        if resident is not None and resident.canonical is not None and depth > 1:
            require(
                canonical is None and frame.unit == u and resident.predecessor == k,
                "wrong restart audit",
            )
            scope = ("original-restart", resident.canonical.context, series.seal, k)
            audit = Continuous(self.case, frame, scope, self.metrics, None, audit=True)
        try:
            for group in frame.positions[pos - depth + 1 : pos + 1]:
                rec, _, actual = self.journal.load(u, group, prior=(rec, pin))
                require(
                    actual == series.pins[group] and rec["previous"] == pin,
                    "lost replay prefix",
                )
                acquire.check_successor(
                    self.case, frame, group, b, rec, canonical=audit or canonical
                )
                pin = actual
        finally:
            if audit is not None:
                audit.close()
        if resident is not None:
            resident.base = (rec, pin)
        return b

    def _child(self, u, frame, group, parent, *, batch=None):
        original = self.units[u.parents[0]]
        k, _ = self._prior(u, group, parent)
        if batch is not None and batch.original is not None:
            require(batch.predecessor == k, "crossed original boundary")
            if batch.owner is None:
                batch.owner = self._open(original, parent, k, resident=batch)
                batch.witness = digest(batch.owner.identity())
            b = batch.owner
        else:
            b = self._open(original, parent, k)
        initial = digest(b.identity())
        if batch and batch.owner:
            require(initial == batch.witness, "resident parent changed")
        if k is not None:
            require(initial == digest(parent.boundaries[k]), "changed original parent")
        child = b.fork()
        canonical = batch.canonical if batch else None
        record = acquire.request(
            self.case, frame, group, child, self.warm, canonical=canonical
        )
        require(digest(b.identity()) == initial, "discarded branch mutated parent")
        # A detached next transition must reproduce the authentic answer and
        # exact post-score state. A terminal parent receives no artificial drain.
        next_group = min((i for i in parent.pins if k is None or i > k), default=None)
        if next_group is not None:
            if batch and batch.owner:
                if batch.successor is None:
                    rec, _, pin = self.journal.load(
                        original, next_group, prior=batch.base
                    )
                    require(pin == parent.pins[next_group], "successor substituted")
                    batch.successor = rec
                expected = batch.successor
            else:
                expected = self._parent_record(original, parent, next_group)
            require(
                digest(expected["boundary"]) == digest(parent.boundaries[next_group]),
                "changed original successor",
            )
            # The verified common physical prefix is identical through every
            # original cutoff. Use that cutoff, never the isolated request.
            acquire.check_successor(
                self.case, frame, next_group, b.fork(), expected, canonical=canonical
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
                # The registered search visits original positions on its sole
                # delayed parent. Only the successful exposure needs a probe.
                probe = None
                if item is not None:
                    probe = self._parent_record(origin, parent, i)["post"]["probe"]
                rows.extend(check_swaps(item, frame, i, available, probe))
            results.append(item)
            if u.family == "intervention" and item is not None:
                break
        require(
            existing is None or len(existing) == len(results), "intervention search"
        )
        return results, rows

    def isolated_reader(self, u, parents, *, prepared=None, snapshot=None):
        """Bind one read-only predecessor per batch or bounded package.

        Only the input to delta decoding is shared. Each invocation verifies
        a separate child file and cursor. Neither a live owner nor a result
        crosses calls. Recreate this reader for every transfer or reduction.
        """
        require(
            u.family == "isolated"
            and len(parents) == 1
            and u.parents == (parents[0].key,),
            "foreign isolated parent",
        )
        if prepared is None:
            frame = self.frame(u)
            prepared = frame, acquire.describe(frame, self.case)
        batch, remaining = None, 0
        if snapshot is not None:
            # One immutable package, with identities supplied by the receiver.
            # No reader cache outlives this call chain or spans generations.
            reservation, predecessor, positions = snapshot
            require(
                len(reservation) == 64
                and 0 < len(positions) <= 32
                and len(set(positions)) == len(positions)
                and all(
                    self._prior(u, g, parents[0])[0] == predecessor for g in positions
                ),
                "invalid reader snapshot",
            )
            pending = set(positions)
            pins = parents[0].seal

        def read(group):
            nonlocal batch, remaining
            require(group in prepared[0].positions, "unregistered child")
            if snapshot is not None:
                require(
                    group in pending and parents[0].seal == pins,
                    "changed reader snapshot",
                )
                pending.remove(group)
            if self.batch:
                k, _ = self._prior(u, group, parents[0])
                if not remaining or batch.predecessor != k:
                    batch = _Batch(k, None, None)
                    remaining = len(positions) if snapshot is not None else 8
                remaining -= 1
            return self._walk(
                u, parents, partial=True, only=group, prepared=prepared, batch=batch
            )

        return read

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
        from .recovery.host import shared

        with shared(self.journal.base.parents[1]):
            if u.family not in ("catalog", "intervention") and (
                self.warm_words or self.fast_fork
            ):
                from .operators.live import session

                with session(
                    self.case.op.op,
                    self.metrics,
                    warm=self.warm_words,
                    fork=self.fast_fork,
                    # The larger warm-word allowance also covers MOOC S0.
                    recovery=u.dataset == "mooc",
                ):
                    return self._execute(u, groups, limit=limit)
            return self._execute(u, groups, limit=limit)

    def _execute(self, u, groups, *, limit):
        verify_case(self.case)
        if not self.prefixes or u.family in ("isolated", "catalog", "intervention"):
            discard(self.case)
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
            mapping = acquire.describe(frame, self.case)
            if self.layouts:
                frame = _Layouts(frame)
            parent = parents[0]
            original = self.frame(self.units[u.parents[0]]) if self.batch else None

            def predecessor(group):
                return self._prior(u, group, parent)[0]

            # One bound on both sibling lifetime and retained restart state.
            # Samples supplied in different orders still have identical parents.
            for k, sequence in groupby(sorted(groups), key=predecessor):
                positions = tuple(sequence)
                for start in range(0, len(positions), 8):
                    canonical = None
                    if self.prefixes:
                        binding = (self.version, parent.seal, k, self.journal.namespace)
                        canonical = Prefixes(self.case, frame, binding, self.metrics)
                    batch = _Batch(k, original, canonical)
                    self.metrics["batches"] += 1
                    if self.batch:
                        self.journal.seed(self.case)
                    try:
                        for g in positions[start : start + 8]:
                            with self.journal.writer(u, g) as attempt:
                                self._walk(
                                    u,
                                    parents,
                                    attempt=attempt,
                                    only=g,
                                    prepared=(frame, mapping),
                                    batch=batch,
                                )
                    finally:
                        if canonical:
                            canonical.close()
                        if batch.owner:
                            require(
                                batch.witness == digest(batch.owner.identity()),
                                "changed batch owner",
                            )
                        del batch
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
        batch=None,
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
            [
                self.case.key,
                self.version,
                self.simple,
                series.mapping,
                [p.seal for p in parents],
            ]
        )
        isolated = u.family == "isolated"
        special = u.family in ("catalog", "intervention")
        ids = (only,) if only is not None else ((-1,) if special else f.positions)
        checks = guard(j, u, ids) if not partial else None
        b, previous, prior_row = None, None, None
        loaded_base = None
        canonical = None
        existing = any(j.path(u, g).exists() for g in ids)
        if (
            not self.simple
            and (attempt or existing)
            and not (batch and (batch.original or batch.base is not None))
        ):
            j.seed(self.case, create=bool(attempt) and not existing and not parents)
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
                if isolated and self.batch and prior is not None:
                    k = self._prior(u, g, parent)[0]
                    if batch:
                        require(batch.predecessor == k, "wrong readback predecessor")
                        loaded_base = batch.base
                    if loaded_base is None or loaded_base[1] != parent.pins[k]:
                        loaded_base = (
                            self._parent_record(self.units[u.parents[0]], parent, k),
                            parent.pins[k],
                        )
                        if batch:
                            batch.base = loaded_base
                    prior_row = loaded_base
                rec, _, pin = j.load(u, g, prior=prior_row)
                if checks is not None:
                    checks[g](g, rec["attempt"])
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
                base = None
                if isolated:
                    k, _ = self._prior(u, g, parent)
                    if (
                        k is not None
                        and not self.simple
                        and not (batch and batch.original)
                    ):
                        base = (
                            self._parent_record(self.units[u.parents[0]], parent, k),
                            parent.pins[k],
                        )
                    rec, blob = self._child(u, f, g, parent, batch=batch)
                    if batch and batch.original:
                        base = batch.base
                elif special:
                    items, series.extra = self._special(u, f, parent)
                    rec, blob = {"special": items}, b""
                else:
                    if b is None:
                        if self.prefixes:
                            canonical = Continuous(
                                self.case, f, binding, self.metrics, series.seal
                            )
                        b = self._open(u, series, previous, canonical=canonical)
                        if not self.prefixes and not self.simple:
                            canonical = acquire.Canonical(self.case)
                    rec = acquire.request(
                        self.case, f, g, b, self.warm, canonical=canonical
                    )
                    if self.simple:
                        blob = b.live.dump()
                    elif len(series.pins) % restart.PERIOD:
                        blob, base = b"", prior_row
                    else:
                        blob = restart.capture(self.case, b.live)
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
                pin = j.save(u, g, rec, blob, start, base=base, simple=self.simple)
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
                        and iso["terminal"] == parent.pins[max(parent.pins)]
                        and iso["successor"]
                        == min((k for k in parent.pins if k > g), default=None)
                        and (prior is None or iso["unchanged"] == digest(prior)),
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
            series.attempts[g] = rec["attempt"]
            if not isolated:
                prior_row = rec, pin
            previous = g
        if isinstance(canonical, Continuous):
            if len(series.pins) < len(ids):
                canonical.park(series.seal)
            else:
                canonical.close()
        return series
