"""Cross-version N03 dependencies. Original packets retain their original identities."""

from dataclasses import dataclass

from .. import acquire
from ..assignment import Cursor
from ..design import require
from ..journal import Journal
from ..lineage import digest, fields, pins
from ..progress import guard
from ..worker import Series, Worker, _cursor
from . import legacy


@dataclass(frozen=True, eq=False)
class _DecodingInputs:
    """Physical operands for the original codec, never a predictor or admission."""

    key: str
    dataset: str
    model: str
    seed: int
    nodes: int
    catalog: tuple
    warmup: tuple
    events: tuple


class _Journal:
    """All writes go to the fresh journal. Old dependencies remain read-only."""

    def __init__(self, current, previous, manifest, *, staging=False):
        self.current = current
        self.previous = previous
        self.staging = staging
        self.merged = current.base == previous.base
        self.entries = {
            (key, g): (pin, record)
            for key, row in manifest.items()
            for g, pin, record in row["groups"]
        }

    def __getattr__(self, name):
        return getattr(self.current, name)

    def load(self, u, i, *, resume=False, prior=None):
        expected = self.entries.get((u.key, i))
        if expected is None:
            return self.current.load(u, i, resume=resume, prior=prior)
        require(not resume, "old restart archive")
        if not self.merged and self.current.path(u, i).exists():
            from hashlib import sha256
            from hmac import compare_digest

            require(self.staging, "duplicate group")
            raw = self.current.path(u, i).read_bytes()
            require(
                compare_digest(raw[:32], self.current.sign(raw[32:]))
                and sha256(raw[32:]).hexdigest() == expected[0],
                "conflicting staged group",
            )
        row, _, pin = self.previous.load(u, i, prior=prior)
        require((pin, digest(row)) == expected, "changed native operands")
        return row, None, pin

    def seed(self, case, *, create=False):
        # A mailbox relay must replace its HMAC. Bind the authenticated bytes
        # under it, exactly as with a group pin, across the two private stores.
        from hashlib import sha256
        from hmac import compare_digest

        pin = self.current.seed(case, create=create)
        data = (self.current.base / "immutable" / case.key).read_bytes()
        require(
            compare_digest(bytes.fromhex(pin), self.current.sign(data[32:]))
            and data[:32].hex() == pin,
            "seed changed on read",
        )
        return sha256(data[32:]).hexdigest()

    def writer(self, unit, child=None, **options):
        require(
            (unit.key, child) not in self.entries
            and (child is not None or not any(k == unit.key for k, _ in self.entries)),
            "legacy position already owned",
        )
        return self.current.writer(unit, child, **options)


class BridgeWorker(Worker):
    """Use only the original reader's authenticated commitments at the old boundary.

    The caller authenticates the manifest against the frozen predecessor and
    operator statement. New groups are always bound to the new native reader.
    """

    def __init__(
        self,
        study,
        case,
        journal,
        old_root,
        manifest,
        *,
        decision=None,
        readonly=False,
        transition=None,
        previous_clock=None,
    ):
        super().__init__(study, case, journal, readonly=readonly)
        decision = case.decision if decision is None else decision
        require(case.key == digest(decision), "unqualified new admission")
        member = f"{case.dataset}/{case.model}/{case.seed}"
        selected = {k: v for k, v in manifest.items() if v["member"] == member}
        require(selected, "no old operands for this member")
        prior_decision = decision
        if previous_clock is not None:
            require(
                transition is None and readonly and journal.namespace == "production",
                "qualification-only clock",
            )
            fields(
                decision["clock"],
                **{
                    k: previous_clock[k]
                    for k in ("run", "start_ns", "deadline_ns", "design")
                },
            )
            prior_decision = decision | {"clock": previous_clock}
        if transition is not None:
            fields(transition, namespace=journal.namespace)
            require(
                transition["bridge"]["admissions"][member] == case.key
                and transition["bridge"]["versions"][member] == self.version
                and transition["prior"]["comparison"] == manifest,
                "changed continuation reader",
            )
            if journal.namespace == "production":
                # Preserve the signed operating amendment separately from
                # scientific change. Every operand except the implementation
                # and the linked operational clock remains identical.
                old_clock = transition["prior"]["clock"]
                fields(decision, clock=transition["clock"])
                fields(
                    decision["clock"],
                    **{
                        k: old_clock[k]
                        for k in ("run", "start_ns", "deadline_ns", "design")
                    },
                )
                prior_decision = decision | {"clock": old_clock}
        old = Journal(old_root, journal.namespace)
        require(
            (transition is not None and old.base == journal.base)
            or (not old.base.samefile(journal.base) and old.secret != journal.secret),
            "separate producer journals required",
        )
        predecessor = next(iter(selected.values()))
        pins(
            predecessor["admission"],
            predecessor["version"],
            predecessor["implementation"],
        )
        for key, row in selected.items():
            fields(
                row,
                schema="aai-legacy-comparison-v1",
                namespace=journal.namespace,
                member=member,
                key=key,
                inputs=legacy.operands(prior_decision),
                runtime=digest(decision["runtime"]),
                admission=predecessor["admission"],
                implementation=predecessor["implementation"],
                version=predecessor["version"],
            )
        self.projection = _DecodingInputs(
            predecessor["admission"],
            case.dataset,
            case.model,
            case.seed,
            case.nodes,
            case.catalog,
            case.warmup,
            case.events,
        )
        old.attach(self.projection)
        old.seed(self.projection)
        self.journal = _Journal(
            journal, old, selected, staging=previous_clock is not None
        )
        self.transition = transition
        self.original = selected
        self.proofs = {}

    def _open(self, u, series, k, *, resident=None, canonical=None):
        if k is None or u.key not in self.original:
            return super()._open(u, series, k, resident=resident, canonical=canonical)
        require(
            u.key in self.proofs and self.original[u.key]["complete"],
            "incomplete old dependency",
        )
        row, _, pin = self.journal.load(u, k)
        require(pin == series.pins[k], "wrong old predecessor")
        if resident is not None:
            resident.base = row, pin
        return self._restore(u, row)

    def _restore(self, u, row):
        # A v1 restart archive includes its admission key. Never substitute a
        # new key. Reconstruct the exact insertion order from the admitted S0.
        f = self.frame(u)
        events = [f.by_id[i] for i in row["boundary"]["cursor"]["processed"]]
        live, _, _ = acquire.cold(self.case, events)
        require(
            digest(live.live()) == digest(row["post"]["probe"]["arms"]["D"]["state"]),
            "old mutable state mismatch",
        )
        return acquire.restore(self.case, row, None, live=live)

    def _import(self, u, parents):
        saved = self.original[u.key]
        j = self.journal.previous
        frame = self.frame(u)
        result = Series(u.key, j.namespace, acquire.describe(frame, self.case))
        history = j.attempts(u)
        count = saved.get("attempt_count", len(history))
        require(
            type(count) is int and 0 < count <= len(history), "lost historical attempts"
        )
        fields(
            saved,
            mapping=digest(result.mapping),
            parents={p.key: p.seal for p in parents},
            attempts=digest(history[:count]),
        )
        positions = [row[0] for row in saved["groups"]]
        isolated = u.family == "isolated"
        special = u.family in ("catalog", "intervention")
        schedule = (-1,) if special else frame.positions
        require(
            all(
                isolated and entry["child"] not in positions
                for entry in history[count:]
            ),
            "new attempt on a closed old position",
        )
        require(
            positions
            and positions == [i for i in schedule if i in positions]
            and (isolated or positions == list(schedule[: len(positions)]))
            and saved["complete"] is (len(positions) == len(schedule)),
            "legacy group order",
        )
        binding = digest(
            [
                saved["admission"],
                saved["version"],
                False,
                result.mapping,
                [p.seal for p in parents],
            ]
        )
        claims = guard(j, u, tuple(positions))
        previous = None
        for g in positions:
            row, _, pin = self.journal.load(u, g, prior=previous)
            fields(row, binding=binding, previous=previous[1] if previous else None)
            claims[g](g, row["attempt"])
            if special:
                require(
                    g == -1
                    and len(parents) == 1
                    and parents[0].mapping["prefix"] == frame.prefix,
                    "changed special-case anchor",
                )
                _, result.extra = self._special(u, frame, parents[0], row["special"])
                result.attempts[g] = row["attempt"]
                result.pins[g] = pin
                continue
            prior = previous[0]["boundary"] if previous else None
            if isolated:
                (parent,) = parents
                k, prior = self._prior(u, g, parent)
                fields(
                    row["isolation"],
                    predecessor=k,
                    successor=min((i for i in parent.pins if i > g), default=None),
                    terminal=parent.pins[max(parent.pins)],
                )
                if prior:
                    fields(row["isolation"], unchanged=digest(prior))
            before = _cursor(prior) if prior else Cursor()
            (pre, post), _ = acquire.read_request(
                self.case,
                frame,
                g,
                before,
                row,
                self.warm,
                prior["reference"] if prior else (),
            )
            result.pre.append(pre)
            result.post.append(post)
            result.exposures.append(row["exposure"])
            result.boundaries[g] = row["boundary"]
            result.attempts[g] = row["attempt"]
            result.pins[g] = pin
            if u.family == "original":
                tick = frame.tick(g)
                result.available.append(
                    int.from_bytes(
                        bytes(
                            e.available <= tick for e in frame.ordered if e.tick < tick
                        ),
                        "little",
                    )
                )
            if not isolated:
                previous = row, pin
        require(result.seal == saved["seal"], "different original series")
        if "next" in saved:
            require(
                j.namespace == "development"
                and not saved["complete"]
                and u.family == "controls",
                "unexpected transition witness",
            )
            group = frame.positions[len(positions)]
            owner = self._restore(u, previous[0])
            sample = acquire.request(self.case, frame, group, owner, self.warm)
            require(saved["next"] == [group, digest(sample)], "next transition changed")
        self.proofs[u.key] = digest(
            [
                "aai-verified-import-v2",
                digest(saved),
                self.case.key,
                self.version,
                result.seal,
            ]
        )
        if self.transition is not None:
            require(
                self.proofs[u.key] == self.transition["bridge"]["records"][u.key],
                "unattested legacy read",
            )
        return result

    def read(self, u, cache=None, partial=False):
        if u.key not in self.original:
            return super().read(u, cache, partial)
        cache = {} if cache is None else cache
        if u.key in cache:
            return cache[u.key]
        parents = [self.read(self.units[k], cache) for k in u.parents]
        series = self._import(u, parents)
        if not self.original[u.key]["complete"]:
            if u.family != "isolated":
                require(
                    partial, "incomplete trajectory must finish under original owner"
                )
                return series
            # Only disjoint new siblings may supplement an old isolated unit.
            positions = tuple(self.frame(u).positions)
            remaining = [g for g in positions if g not in series.pins]
            checks = guard(self.journal.current, u, remaining)
            child = self.isolated_reader(u, parents)
            items = {
                g: (series.pre[i], series.post[i], series.exposures[i])
                for i, g in enumerate(series.pins)
            }
            for g in remaining:
                record = child(g)
                if g not in record.pins:
                    require(partial, "unfulfilled isolated obligation")
                    continue
                checks[g](g, record.attempts[g])
                series.pins.update(record.pins)
                series.boundaries.update(record.boundaries)
                series.attempts.update(record.attempts)
                items[g] = record.pre[0], record.post[0], record.exposures[0]
            series.pre, series.post, series.exposures = (
                [items[g][k] for g in positions if g in items] for k in range(3)
            )
            series.pins = {g: series.pins[g] for g in positions if g in items}
        if not partial:
            cache[u.key] = series
        return series


def qualify(prior, readers):
    """Match the frozen inventory to independently admitted candidate owners."""
    from ..admission import _implementation
    from . import budget

    manifest = prior["comparison"]
    require(prior["records"] == digest(manifest), "different comparison record")
    checked = {}
    for key, row in manifest.items():
        reader = readers[row["member"]]
        fields(reader.original[key], **row)
        unit = reader.units[key]
        if not row["complete"] and unit.family != "isolated":
            raise ValueError("complete this trajectory with its original producer")
        reader.read(unit, partial=True)
        checked[key] = reader.proofs[key]
    return {
        "schema": "aai-bridged-n03-v2",
        "origin": digest(prior),
        "records": checked,
        "implementation": _implementation(),
        "recovery_producer": budget.producer(),
        "admissions": {k: r.case.key for k, r in readers.items()},
        "versions": {k: r.version for k, r in readers.items()},
    }


def consumption(writer, reader_for, *, primary=None):
    """Prepare native reduction and downstream comparison inputs from a pinned cut.

    The caller holds the writer fence or presents an independently restored
    immutable cut. The result grants no assessment, release or timing authority.
    """
    from array import array
    from collections import defaultdict

    from .. import publication
    from ..admission import _implementation
    from ..outcomes import compact
    from ..recovery import independent, workload
    from . import authority, budget, graph, successor

    statement = successor._signed(writer.folder, *writer.authorization)
    permit = authority.activation(writer.folder)
    namespace = permit["namespace"]
    fields(statement, namespace=namespace, run=permit["run"], code=budget.code())
    development = namespace == "development"
    prior = statement["prior"]
    verified = statement["bridge"]
    jobs = graph.compile_plan(development)
    fields(
        prior,
        activation=digest(permit),
        plan=digest(jobs),
        namespace=namespace,
        records=digest(prior["comparison"]),
    )
    authority.check_clock(prior["clock"], permit)
    fields(
        verified,
        origin=digest(prior),
        implementation=_implementation(),
        recovery_producer=budget.producer(),
        admissions=statement["resources"]["admissions"],
    )
    require(
        writer.identity == digest(statement) and writer.doc == statement,
        "wrong execution identity",
    )
    writer._audit()
    head = writer.log.head()
    require(
        not writer.db.execute(
            "select 1 from grants where terminal is null or status!='accepted'"
        ).fetchone(),
        "unresolved successor work",
    )
    expected = defaultdict(dict)
    for unit, record in prior["comparison"].items():
        expected[unit] = {g: pin for g, pin, _ in record["groups"]}
    completed = defaultdict(dict)
    for row in writer.db.execute("select * from publication"):
        k, g = row["task"], row["position"]
        unit = jobs[k]["unit"]
        require(
            k not in prior["done"]
            and row["unit"] == unit
            and row["generation"] > prior["generations"].get(k, 0)
            and g in jobs[k]["groups"]
            and g not in expected[unit],
            "overlapping publication",
        )
        expected[unit][g] = completed[k][g] = row["pin"]
    members = defaultdict(dict)
    targets = set()
    for key, task in jobs.items():
        if task["exclusive"]:
            continue
        targets.add(key)
        unit = task["unit"]
        groups = members[task["member"]].setdefault(unit, [])
        groups.extend(task["groups"])
        if key not in prior["done"]:
            require(
                set(prior["partial"].get(key, task["groups"])) == set(completed[key]),
                "unfulfilled original task",
            )
    require(
        set(prior["done"]) | completed.keys() == targets
        and set(verified["admissions"]) == set(verified["versions"]) == set(members)
        and (
            development
            or (len(targets) == 5522 and len(members) == 50 and len(expected) == 1342)
        ),
        "incomplete mixed study",
    )
    review = publication._Review()
    proofs = {}
    controls = {}
    restored = None
    for member, owned in members.items():
        reader = reader_for(member)
        require(
            reader.case.key == verified["admissions"][member]
            and reader.version == verified["versions"][member]
            and reader.journal.namespace == namespace,
            "wrong reader",
        )
        cache = {}
        orders = {}
        review.admitted.add(member)
        for key, groups in owned.items():
            u = reader.units[key]
            require(
                set(u.parents) <= review.verified and sorted(expected[key]) == groups,
                "incomplete position set or dependency",
            )
            # The generated graph samples two children; its full parent and both
            # controls remain mandatory. Production always requires every group.
            partial = development and u.family == "isolated"
            result = reader.read(u, cache, partial=partial)
            require(
                result.pins == expected[key]
                and result.namespace == namespace
                and review.mapping.setdefault(u.assignment, result.mapping["prefix"])
                == result.mapping["prefix"],
                "different observations or mapping",
            )
            if key in prior["comparison"]:
                proofs[key] = reader.proofs[key]
            if partial:
                checks = guard(reader.journal, u, groups)
                for g in groups:
                    checks[g](g, result.attempts[g])
            review.verified.add(key)
            review.finished.update((key, g) for g in groups)
            review.status[key] = {
                "acquired": len(groups),
                "verified": len(groups),
                "disposition": "absent"
                if u.family == "intervention" and not result.extra
                else "undefined"
                if result.post and not sum(g["weight"] for g in result.post)
                else "valid",
            }
            table = review.tables[key] = publication._record(
                result, reader.study, u, cache, partial=partial
            )
            if u.family == "controls":
                controls[key] = result.seal
            if u.family == "isolated":
                orders[u.parents[0]] = {
                    g: array("q", b["cursor"]["processed"])
                    for g, b in result.boundaries.items()
                }
            if u.family == "dense":
                publication._compare_orders(
                    table, result, cache[u.parents[0]], orders.pop(u.parents[0])
                )
            if u.family in ("original", "isolated", "dense"):
                review.post[u] = [compact(g) for g in result.post]
            if u.family not in ("original", "controls"):
                cache.pop(key, None)
        if not development and workload.exercise()[0] in owned:
            restored = independent._diagnosis(reader)
    require(
        proofs == verified["records"]
        and writer.log.head() == head
        and (development or restored is not None),
        "changed readback",
    )
    record = {
        "transition": writer.identity,
        "history": [head[0], head[1].hex()],
        "clock": prior["clock"],
        "admissions": verified["admissions"],
        "positions": digest(expected),
        "tasks": digest([prior["done"], completed]),
        "verified": len(review.tables),
        "withheld": 0,
        "controls": controls,
        "diagnosis": restored,
        "namespace": namespace,
    }
    if primary is not None:
        require(
            not development
            and primary.namespace == "production"
            and primary.branch == "primary",
            "invalid recovery source",
        )
        assessment = primary.get("assessment")
        fields(assessment, clock=prior["clock"], controls=controls, continuation=record)
        fields(assessment["status"], admitted=50, verified=1342, withheld=0)
    return review, record
