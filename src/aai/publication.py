"""Public diagnostic derivatives. Only the controlled reader can reduce raw groups."""

import csv
import fcntl
import io
import json
import struct
import zlib
from array import array
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field, replace
from hashlib import sha256
from itertools import islice
from pathlib import Path

from . import analysis
from .design import require
from .journal import atomic
from .lineage import digest, fields, pins
from .plan import plan, positions, ready
from .progress import attempts, claims


def _csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue().encode()


def history_files(root=None, *, snapshot=None):
    """Read one coherent predecessor. A private refresh never replaces a Git table."""
    source = Path("results") if snapshot is None else snapshot
    n02 = source / "n02"
    if root is not None and (root / "evidence/n02").is_dir():
        n02 = root / "evidence/n02"
    files = {}
    for folder, names in (
        (
            source / "n01",
            "calibration illustration labels lineage panels schedules sources splits ties",
        ),
        (n02, "components epochs heuristics native pairs recipes targets"),
    ):
        for name in names.split():
            path = folder / (name + ".csv")
            files[folder.name + "/" + path.name] = path.read_bytes()
    if root is not None:
        from .design import read_design
        from .evidence import METRICS, pair_table, read, source_editions, table

        directory = root / "evidence"
        require(
            not (directory / "pending-import.json").exists()
            and not (directory / "pending-refresh.json").exists(),
            "unfinished historical assessment",
        )
        inventory = read(directory / "inventory.json")
        observed = [r["observation"] for r in inventory["targets"].values()]
        actual = table(
            "targets",
            sorted(observed, key=lambda r: (r["dataset"], r["model"], r["seed"])),
        )
        require(actual == files["n02/targets.csv"], "stale controlled target inventory")
        study = read_design()
        issued = {
            name: history_rows(files, f"n01/{name}.csv")
            for name in ("sources", "splits")
        }
        index = analysis.targets(
            study, history_rows(files, "n02/targets.csv"), issued["sources"]
        )
        current, _ = source_editions(
            root / "sources",
            {k[0] for k in index},
            issued,
            legacy="source_summaries" not in inventory,
        )
        # A recovered source can remain withheld until its members are reassessed.
        editions = inventory.get("source_summaries", current)
        require(
            all(ds in current and current[ds] == pin for ds, pin in editions.items()),
            "changed N01 edition",
        )
        for (ds, _, _), r in index.items():
            if ds not in editions:
                require(
                    r["metric_status"] == r["input_status"] in {"missing", "invalid"}
                    and not r["source_local"]
                    and not r["selected_epoch"]
                    and not r["validation_mrr"]
                    and not r["validation_denominator"]
                    and not any(r[k] for k in METRICS.split()),
                    "stale controlled source",
                )
        require(
            all(
                r["dataset"] in editions
                for r in history_rows(files, "n02/heuristics.csv")
            )
            and table("pairs", pair_table(study, observed)) == files["n02/pairs.csv"],
            "stale historical comparison",
        )
        analysis.selection_checks(
            history_rows(files, "n02/epochs.csv"),
            index,
            splits=issued["splits"],
            recipes=history_rows(files, "n02/recipes.csv"),
        )
    return files


def fingerprints(files):
    return {k: sha256(v).hexdigest() for k, v in files.items()}


def history_rows(files, name):
    return list(csv.DictReader(io.StringIO(files[name].decode())))


def _members(study, admitted, files):
    history = analysis.targets(
        study,
        history_rows(files, "n02/targets.csv"),
        history_rows(files, "n01/sources.csv"),
    )
    for d, m, s in study.roster("diagnosis"):
        row = history[d, m, s]
        yield {
            "dataset": d,
            "model": m,
            "training_seed": s,
            "complete": row["complete"],
            "supported": int(row["metric_status"] == "supported"),
            "accessible": row["accessible"],
            "admitted": int(f"{d}/{m}/{s}" in admitted),
        }


def _unit(u, study):
    s = study.spec["streams"][u.dataset]
    offered = s["offered_queries"] if u.family == "original" else 0
    return {
        "unit": u.key,
        "family": u.family,
        "member": u.member,
        "assignment": u.assignment,
        "parents": " ".join(u.parents),
        "positions": len(positions(study, u)),
        "primary_offered": offered,
    }


def _check_progress(study, unit, row, progress, groups, development):
    """Check surviving attempts and isolated failures separately from outcomes."""
    disposition = row.get("disposition", "missing")
    if disposition == "unverified":
        require(isinstance(progress, dict), "missing unverified attempt evidence")
        starts = progress["starts"]
        require(
            not row["verified"]
            and set(progress) == {"starts", "failures", "lost", "ledger"}
            and (
                starts is None
                and progress["ledger"] in ("missing", "invalid")
                and progress["failures"] is None
                and progress["lost"] is None
                and (row["acquired"] or progress["ledger"] == "invalid")
                or type(starts) is int
                and starts > 0
                and progress["ledger"] == "authenticated"
                and type(progress["failures"]) is int
                and 0 <= progress["failures"] <= starts
                and type(progress["lost"]) is int
                and progress["lost"] >= 0
            ),
            "unverified attempt evidence",
        )
    elif progress is not None:
        bad = progress["failed_children"]
        require(
            set(progress) == {"failed_children"}
            and unit.family == "isolated"
            and disposition == "partial"
            and bad
            and sorted(set(bad)) == bad
            and all(type(g) is int for g in bad)
            and set(bad) <= set(positions(study, unit, development))
            and not set(bad).intersection(g["group"] for g in groups),
            "invalid child failure scope",
        )


def _controls(study, units, status, tables, fragments, evidence, development):
    """Derive the two checks per member and calendar from reviewed units only."""
    result = {}
    observed = tables | fragments
    require(set(evidence) <= units.keys(), "foreign progress record")
    for key, unit in units.items():
        row = status.get(key, {})
        disposition = row.get("disposition", "missing")
        progress = evidence.get(key, {})
        _check_progress(
            study,
            unit,
            row,
            evidence.get(key),
            observed.get(key, {}).get("groups", ()),
            development,
        )
        if unit.family == "dense" and key in observed:
            (parent,) = unit.parents
            other = replace(unit, family="isolated").key
            common = {
                g["group"]
                for k in (parent, other)
                for g in observed.get(k, {}).get("groups", ())
            }
            for g in observed[key]["groups"]:
                change = g["insertion_changed"]
                require(
                    type(change) is bool if g["group"] in common else change is None,
                    "insertion comparison support",
                )
        if unit.regime not in study.spec["diagnosis"]["baseline_controls"]:
            continue
        scope = result.setdefault(unit.member, {}).setdefault(unit.schedule, {})
        unresolved = "failed" if disposition in ("failed", "unverified") else "pending"
        if unit.schedule == "isolated":
            verified = {g["group"] for g in observed.get(key, {}).get("groups", ())}
            failed = set(progress.get("failed_children", ()))
            for i in positions(study, unit, development):
                scope.setdefault(i, {})[unit.regime] = (
                    "verified"
                    if i in verified
                    else "failed"
                    if i in failed
                    else unresolved
                )
        else:
            scope[unit.regime] = "verified" if key in tables else unresolved
    return result


def execution(root):
    """Report the oversight model without exposing operational identities."""
    from .fleet.authority import provenance

    record = provenance(root)
    if not record:
        return {}
    return {
        "profile": record["profile"],
        "policy": record["policy"],
        "attestation": record["attestation"],
        "binding": digest(record),
    }


def _oversight(manifest):
    if "execution" not in manifest:
        return {}
    from .fleet.authority import POLICY, PROFILE

    label = manifest["execution"]
    require(
        manifest["namespace"] == "production"
        and set(label) == {"profile", "policy", "attestation", "binding"},
        "execution provenance",
    )
    fields(label, profile=PROFILE, policy=POLICY, attestation="operator")
    pins(label["binding"])
    return label


def _write(
    study,
    units,
    folder,
    admitted,
    status,
    tables,
    intervals,
    namespace,
    *,
    root=None,
    fragments=None,
    evidence=None,
):
    evidence = evidence or {}
    controls = _controls(
        study,
        units,
        status,
        tables,
        fragments or {},
        evidence,
        namespace == "development",
    )
    prior = history_files(root if namespace == "production" else None)
    if namespace == "production":
        from .statistics import reconcile

        reconcile(
            study,
            units,
            tables,
            fragments or {},
            intervals,
            history_rows(prior, "n01/sources.csv"),
            controls=controls,
        )
    elif namespace == "development":
        from .derivatives import check_displays

        check_displays(tables, fragments or {})
    if namespace != "design":
        for name, value in prior.items():
            atomic(folder / "history" / name, value)
    files = {
        "members.csv": _csv(list(_members(study, admitted, prior))),
        "plan.csv": _csv(
            [
                _unit(u, study)
                | status.get(
                    u.key, {"disposition": "missing", "acquired": 0, "verified": 0}
                )
                for u in units.values()
            ]
        ),
    }

    def packed(obj):
        return (
            json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":"))
            + "\n"
        ).encode()

    estimates = {"tables": tables, "grids": intervals}
    if fragments:
        estimates["fragments"] = fragments
    if evidence:
        estimates["progress"] = evidence
    files["estimates.json"] = packed(estimates)
    manifest = {
        "schema": "aai-edition-v1",
        "history": fingerprints(prior),
        "design": digest(asdict(study)),
        "namespace": namespace,
        "inputs": {name: sha256(data).hexdigest() for name, data in files.items()},
    }
    if namespace == "production" and (label := execution(root)):
        manifest["execution"] = label
    for name, data in files.items():
        atomic(folder / name, data)
    atomic(folder / "edition.json", packed(manifest))


def design_edition(study, units, folder, root):
    """Issue a coverage-only edition only before any controlled activity."""
    require(
        root is not None
        and (root / "evidence/index.json").is_file()
        and not (root / "admissions").exists()
        and not (root / "n03/production").exists(),
        "need the private pre-acquisition inventory",
    )
    require(
        not (folder / "edition.json").exists()
        or json.loads((folder / "edition.json").read_text())["namespace"] == "design",
        "existing observations",
    )
    _write(study, units, folder, set(), {}, {}, [], "design")


class Edition:
    """Bind the offline view to the immutable, reviewed release and its source tables."""

    def __init__(self):
        raise TypeError("Use open_edition")

    def validate(self):
        require(
            self._seal
            == (
                id(self),
                digest(
                    [
                        self.namespace,
                        self.execution,
                        self.members,
                        self.plan,
                        self.tables,
                        self.fragments,
                        self.grids,
                        self.progress,
                        self.controls,
                    ]
                ),
            ),
            "changed edition",
        )
        return self


def open_edition(
    study, folder=Path("results/n03"), *, development=False, expected=None
):
    """The reviewed edition manifest is a Git input. Never trust a loose result CSV."""
    manifest = json.loads((folder / "edition.json").read_text())
    e = object.__new__(Edition)
    e.namespace = manifest["namespace"]
    e.execution = _oversight(manifest)
    require(
        e.namespace in (("development",) if development else ("design", "production"))
        and digest(asdict(study)) == manifest["design"],
        "edition lineage",
    )
    public = folder.resolve() == Path("results/n03").resolve()
    if not public:
        require(
            not folder.resolve().is_relative_to(Path.cwd())
            and (development or e.namespace == "production" and expected == manifest),
            "unreviewed or unrelated diagnostic predecessor",
        )
    else:
        require(not development, "generated public predecessor")
    prior = history_files(snapshot=None if public else folder / "history")
    require(
        manifest["schema"] == "aai-edition-v1"
        and manifest["history"] == fingerprints(prior),
        "stale historical edition",
    )
    e.history = prior
    e.identity = digest(manifest)

    def read(name):
        data = (folder / name).read_bytes()
        require(
            sha256(data).hexdigest() == manifest["inputs"][name], "stale table " + name
        )
        return data.decode()

    e.members = list(csv.DictReader(io.StringIO(read("members.csv"))))
    e.plan = list(csv.DictReader(io.StringIO(read("plan.csv"))))

    def unique(pairs):
        data = dict(pairs)
        require(len(data) == len(pairs), "duplicate derivative key")
        return data

    tables = json.loads(read("estimates.json"), object_pairs_hook=unique)
    e.fragments = tables.get("fragments", {})
    e.progress = tables.get("progress", {})
    require(
        set(tables) <= {"tables", "grids", "fragments", "progress"}, "extra derivatives"
    )
    e.tables, e.grids = tables["tables"], tables["grids"]
    units = plan(study)
    approved = set()
    for r in e.members:
        for name in (
            "training_seed",
            "complete",
            "supported",
            "accessible",
            "admitted",
        ):
            r[name] = int(r[name])
        if r["admitted"]:
            approved.add(f"{r['dataset']}/{r['model']}/{r['training_seed']}")
    require(
        e.members == list(_members(study, approved, prior))
        and len(e.plan) == len(units),
        "refresh diagnostic coverage",
    )
    for row, u in zip(e.plan, units.values(), strict=True):
        for name in ("positions", "acquired", "verified", "primary_offered"):
            row[name] = int(row[name])
        require(all(row[k] == v for k, v in _unit(u, study).items()), "unit scope")
        require(
            0 <= row["verified"] <= row["acquired"]
            and (not row["verified"] or u.member in approved),
            "verification coverage",
        )
        require(
            row["disposition"]
            in {
                "valid",
                "absent",
                "undefined",
                "missing",
                "partial",
                "failed",
                "unverified",
            }
            and (row["disposition"] != "unverified" or u.member not in approved)
            and (row["verified"] == 0)
            == (u.key not in e.tables and u.key not in e.fragments)
            and (row["disposition"] != "missing" or row["acquired"] == 0),
            "unaccounted observations",
        )
        partial = u.key in e.fragments
        if row["unit"] in e.tables or partial:
            t = e.fragments[u.key] if partial else e.tables[u.key]
            expected = positions(study, u, development)
            special = u.family in ("catalog", "intervention")
            if partial:
                indices = tuple(g["group"] for g in t["groups"])
                observed = set(indices)
                require(
                    not special
                    and not t["trace"]
                    and not t["strata"]
                    and 0 < row["verified"] == len(indices) < len(expected)
                    and (
                        indices == tuple(i for i in expected if i in observed)
                        if u.family == "isolated"
                        else indices == expected[: len(indices)]
                        and row["verified"] == row["acquired"]
                    ),
                    "invalid partial evidence",
                )
            else:
                require(
                    row["acquired"]
                    == row["verified"]
                    == (1 if special else len(expected))
                    and (special or tuple(g["group"] for g in t["groups"]) == expected),
                    "incomplete exhibit",
                )
                disposition = (
                    "absent"
                    if u.family == "intervention" and not t["extra"]
                    else "undefined"
                    if not special and not any(g["weight"] for g in t["groups"])
                    else "valid"
                )
                require(row["disposition"] == disposition, "contradictory support")
            if u.regime == "no_delay" and u.family in ("controls", "dense"):
                common = positions(study, replace(u, family="controls"), development)
                for g in t["groups"]:
                    if g["group"] in common:
                        require(
                            g["historical_queries"] == g["offered"]
                            and g["historical_terminal"] is (g["group"] == common[-1]),
                            "incomplete historical comparison",
                        )
                    else:
                        require(
                            "historical_queries" not in g
                            and "historical_terminal" not in g,
                            "unregistered historical comparison",
                        )
            require(
                t["parents"] == list(u.parents)
                and all(
                    t[k] == getattr(u, k)
                    for k in (
                        "dataset",
                        "model",
                        "regime",
                        "family",
                        "variant",
                        "training_seed",
                        "arrival_seed",
                    )
                ),
                "exhibit condition",
            )
    known = {
        r["unit"]
        for r in e.plan
        if r["disposition"] in ("valid", "undefined", "absent")
    }
    require(
        set(e.tables) == known
        and set(e.fragments)
        == {
            r["unit"] for r in e.plan if r["disposition"] == "partial" and r["verified"]
        }
        and all(set(units[k].parents) <= known for k in known | e.fragments.keys()),
        "unverified or orphan outcomes",
    )
    require(
        e.namespace != "design"
        or (
            not e.grids
            and not approved
            and not known
            and all(
                r["disposition"] == "missing" and r["acquired"] == 0 for r in e.plan
            )
        ),
        "observations in design",
    )
    e.controls = _controls(
        study,
        units,
        {r["unit"]: r for r in e.plan},
        e.tables,
        e.fragments,
        e.progress,
        development,
    )
    if e.namespace == "production":
        from .statistics import reconcile

        reconcile(
            study,
            units,
            e.tables,
            e.fragments,
            e.grids,
            history_rows(prior, "n01/sources.csv"),
            controls=e.controls,
        )
    else:
        from .derivatives import check_displays

        require(e.grids == [], "empirical grid outside production")
        check_displays(e.tables, e.fragments)
    e._seal = (
        id(e),
        digest(
            [
                e.namespace,
                e.execution,
                e.members,
                e.plan,
                e.tables,
                e.fragments,
                e.grids,
                e.progress,
                e.controls,
            ]
        ),
    )
    return e


def _record(result, study, unit, parents, *, partial=False):
    from .descriptive import describe
    from .exposure import controls

    controls()
    row = {
        "dataset": unit.dataset,
        "model": unit.model,
        "regime": unit.regime,
        "training_seed": unit.training_seed,
        "arrival_seed": unit.arrival_seed,
        "variant": unit.variant,
        "family": unit.family,
        "parents": list(unit.parents),
        "seal": result.seal,
        "extra": result.extra,
        "nominal": result.mapping["nominal"],
        "disorder": result.mapping["disorder"],
    }
    if (
        not partial
        and unit.family == "original"
        and unit.regime.startswith("node-correlated/")
    ):
        independent = unit.key.replace("node-correlated/", "independent/")
        if independent in parents:
            ref = parents[independent]
            row["membership"] = [
                {
                    "group": g["group"],
                    "common": (x & y).bit_count(),
                    "correlated_only": (x & ~y).bit_count(),
                    "independent_only": (y & ~x).bit_count(),
                }
                for g, x, y in zip(
                    result.post, result.available, ref.available, strict=True
                )
            ]
    if result.post:
        scale = study.spec["streams"][unit.dataset]["ticks_per_second"]
        parent = parents[unit.parents[0]] if unit.family == "isolated" else None
        row.update(describe(result, scale, parent=parent, partial=partial))
        for g, exposure in zip(row["groups"], result.exposures, strict=True):
            g["exposure"] = exposure
        row["ticks_per_second"] = scale
    return row


_INVALID = (
    OSError,
    ValueError,
    RuntimeError,
    KeyError,
    TypeError,
    IndexError,
    struct.error,
    zlib.error,
)


@dataclass
class _Review:
    """One readback. A queue suggestion is never authority to run or publish."""

    admitted: set = field(default_factory=set)
    verified: set = field(default_factory=set)
    finished: set = field(default_factory=set)
    withheld: set = field(default_factory=set)
    errors: dict = field(default_factory=dict)
    mapping: dict = field(default_factory=dict)
    status: dict = field(default_factory=dict)
    tables: dict = field(default_factory=dict)
    fragments: dict = field(default_factory=dict)
    post: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)
    observations: dict = field(default_factory=dict)
    imports: dict = field(default_factory=dict)
    admissions: dict = field(default_factory=dict)
    diagnosis: str | None = None
    bindings: dict | None = None

    def reject(self, u, error, child=None):
        self.withheld.add(u.key if child is None else (u.key, child))
        self.errors[u.key if child is None else f"{u.key}/{child}"] = str(error)

    def queue(self, study, development, batch=8, selected=None):
        return ready(
            study,
            self.admitted,
            self.verified,
            self.finished,
            batch,
            development=development,
            withheld=self.withheld,
            selected=selected,
        )


def _reconcile(journal, unit, history, series, complete, child=None):
    """Only certified observations can discharge a task, even after an interrupted close."""
    check = claims(history, set(series.pins))
    for group, token in series.attempts.items():
        check(group, token)
    if not complete:
        lock = journal.folder(unit) / f"{child}.lock"
        if lock.exists():
            with lock.open("rb") as f:
                # A dead writer releases its lock even if no terminal log was possible.
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)


def _isolated(worker, u, cache, review, history, files, orders):
    """Each child has its own predecessor, attempt history and failure scope."""
    from . import acquire
    from .worker import Series

    frame = worker.frame(u)
    mapping = acquire.describe(frame, worker.case)
    journal = worker.journal
    parents = [cache[k] for k in u.parents]
    require(set(history) <= set(frame.positions), "foreign child attempt")
    result = Series(u.key, journal.namespace, mapping)
    read = worker.isolated_reader(u, parents, prepared=(frame, mapping))
    for g in frame.positions:
        if g not in history and g not in files:
            continue
        try:
            child = read(g)
            _reconcile(journal, u, history[g], child, g in child.pins, g)
            require((g in files) == (g in child.pins), "missing child commit")
        except _INVALID as exc:
            review.reject(u, exc, g)
            review.evidence.setdefault(u.key, {"failed_children": []})[
                "failed_children"
            ].append(g)
            continue
        if orders is not None and g in child.pins:
            orders[g] = array("q", child.boundaries[g]["cursor"]["processed"])
        result.pre.extend(child.pre)
        result.post.extend(child.post)
        result.exposures.extend(child.exposures)
        result.pins.update(child.pins)
        result.attempts.update(child.attempts)
    return result


def _compare_orders(record, series, parent, orders):
    """Compare verified physical ID sequences at the same post-ingestion cut."""
    for g in record["groups"]:
        i = g["group"]
        actual = array("q", series.boundaries[i]["cursor"]["processed"])
        if i in parent.boundaries:
            changed = actual != array("q", parent.boundaries[i]["cursor"]["processed"])
        else:
            changed = actual != orders[i] if i in orders else None
        g["insertion_changed"] = changed


def _review_member(worker, owned, review, *, dispatch=False):
    """Use one admitted member and authenticated parent chain for this bounded read."""
    from .outcomes import compact

    study, j = worker.study, worker.journal
    development = j.namespace == "development"
    if owned:
        review.admissions[owned[0].member] = worker.case.key
    cache = {}
    # Plan order visits the isolated children immediately before their dense sibling.
    orders = {}
    for u in owned:
        folder = j.folder(u)
        if not folder.exists():
            continue
        paths = list(folder.glob("*.group"))
        row = review.status[u.key] = {
            "disposition": "failed",
            "acquired": len(paths),
            "verified": 0,
        }
        try:
            require(set(u.parents) <= review.verified, "parent withheld")
            special = u.family in ("catalog", "intervention")
            expected = (-1,) if special else positions(study, u, development)
            files = {int(p.stem) for p in paths}
            require(
                files <= set(expected) and set(paths) == {j.path(u, g) for g in files},
                "foreign group",
            )
            histories = attempts(j, u)
            if u.family == "isolated":
                orders = {u.parents[0]: {}}
                if u.key in getattr(worker, "original", {}):
                    # An isolated unit can contain disjoint producers. The
                    # native binding and attempt chain of each child still apply.
                    series = worker.read(u, cache, partial=True)
                    require(files == set(series.pins), "missing mixed child")
                    if not dispatch:
                        orders[u.parents[0]] = {
                            g: array("q", v["cursor"]["processed"])
                            for g, v in series.boundaries.items()
                        }
                else:
                    series = _isolated(
                        worker,
                        u,
                        cache,
                        review,
                        histories,
                        files,
                        None if dispatch else orders[u.parents[0]],
                    )
            else:
                require(set(histories) <= {None}, "unexpected child history")
                series = worker.read(u, cache, partial=True)
                require(files == set(series.pins), "gap in committed prefix")
                _reconcile(j, u, histories[None], series, len(files) == len(expected))
            require(series.namespace == j.namespace, "wrong acquisition namespace")
            require(
                review.mapping.setdefault(u.assignment, series.mapping["prefix"])
                == series.mapping["prefix"],
                "shared assignment",
            )
            complete = len(series.pins) == len(expected)
            if not dispatch:
                if complete:
                    review.tables[u.key] = _record(series, study, u, cache)
                elif series.post:
                    review.fragments[u.key] = _record(
                        series, study, u, cache, partial=True
                    )
                if series.post and u.family == "dense":
                    _compare_orders(
                        (review.tables if complete else review.fragments)[u.key],
                        series,
                        cache[u.parents[0]],
                        orders.pop(u.parents[0], {}),
                    )
                if series.post and u.family in ("original", "isolated", "dense"):
                    review.post[u] = [compact(g) for g in series.post]
            row["verified"] = len(series.pins)
            review.finished.update((u.key, i) for i in series.pins)
            if not complete:
                row["disposition"] = "partial"
                continue
            review.verified.add(u.key)
            review.observations[u.key] = series.pins
            if review.bindings is not None:
                review.bindings[u.key] = series.mapping
            if u.key in getattr(worker, "proofs", {}):
                review.imports[u.key] = worker.proofs[u.key]
            if (
                not development
                and u.member == "mooc/M1/27611"
                and u.family == "original"
            ):
                from .recovery import independent, workload

                if u.key == workload.exercise(study)[0]:
                    review.diagnosis = independent.diagnosis_pin(series)
            if u.family in ("controls", "original"):
                cache[u.key] = series
            row["disposition"] = (
                "absent"
                if u.family == "intervention" and not series.extra
                else "undefined"
                if series.post and not sum(g["weight"] for g in series.post)
                else "valid"
            )
        except _INVALID as exc:
            review.reject(u, exc)
            review.tables.pop(u.key, None)
            review.fragments.pop(u.key, None)
            review.post.pop(u, None)
            review.evidence.pop(u.key, None)
            if u.family == "isolated":
                orders.clear()
            cache.pop(u.key, None)


def frontier(worker, keys=None, *, batch=8, limit=32):
    """Return bounded dispatch suggestions for one already opened member.

    With keys, inspect only their prerequisite closure. A caller can issue a
    batch and recheck just the affected subgraph without reopening the model
    or processing unrelated journals. Execution authenticates parents again.
    """
    case = worker.case
    member = f"{case.dataset}/{case.model}/{case.seed}"
    units = worker.units
    scope = {u.key for u in units.values() if u.member == member}
    selected = scope if keys is None else set(keys)
    require(
        selected and selected <= scope and type(limit) is int and limit > 0,
        "member frontier",
    )
    closure = set(selected)
    for u in reversed(units.values()):
        if u.key in closure:
            closure.update(u.parents)
    review = _Review(admitted={member})
    _review_member(
        worker, [u for u in units.values() if u.key in closure], review, dispatch=True
    )
    queue = review.queue(worker.study, case.namespace == "development", batch, closure)
    return {
        "ready": list(islice(queue, limit)),
        "status": review.status,
        "withheld": review.errors,
    }


def _unadmitted(journal, owned, review, cause):
    """Count surviving evidence without opening, authenticating or scoring a group."""
    for u in owned:
        folder = journal.folder(u)
        if not folder.exists():
            continue
        paths = {p for p in folder.iterdir() if p.suffix == ".group"}
        ledger = folder / "attempts.jsonl"
        if not paths and not ledger.exists():
            continue
        entry = {"ledger": "missing", "starts": None, "failures": None, "lost": None}
        if ledger.exists():
            try:
                rows = [r for h in attempts(journal, u).values() for r in h.values()]
                require(rows, "empty attempt ledger")
                committed = {journal.path(u, i) for r in rows for i in r["committed"]}
                entry.update(
                    ledger="authenticated",
                    starts=len(rows),
                    failures=sum(r["stage"] == "failed" for r in rows),
                    lost=len(committed - paths),
                )
            except _INVALID:
                entry["ledger"] = "invalid"
        review.reject(u, cause)
        review.status[u.key] = {
            "disposition": "unverified",
            "acquired": len(paths),
            "verified": 0,
        }
        review.evidence[u.key] = entry


def _review_one(study, root, j, owned, transition, review, dispatch):
    from .admission import decision_path
    from .assessment import _projection

    first = owned[0]
    ident = first.dataset, first.model, first.training_seed
    if j.namespace == "production" and not decision_path(root, ident).exists():
        if not dispatch:
            _unadmitted(j, owned, review, "missing admission")
        return
    try:
        w = _projection(study, root, j, first, transition)
    except _INVALID as exc:
        review.errors[first.member] = str(exc)
        if not dispatch:
            _unadmitted(j, owned, review, "unavailable predictor evidence")
        return
    review.admitted.add(first.member)
    _review_member(w, owned, review, dispatch=dispatch)


def reduce_store(
    study,
    units,
    root,
    development,
    output,
    key=None,
    dispatch=False,
    *,
    observed_only=False,
    assessment=None,
    readers=None,
):
    """Revalidate only available members. Missing parents propagate within their own graph."""
    from .journal import Journal
    from .statistics import grids

    ns = "development" if development else "production"
    if key is not None:
        require(
            key in units and (development or dispatch),
            "only dispatch or development can restrict the roster",
        )
    if not dispatch and development:
        require(
            output.resolve().is_relative_to(root.resolve()),
            "development outputs stay private",
        )
    from .fleet import continuation

    j = Journal(root, ns)
    transition = None if development else continuation.load(root)
    roster = defaultdict(list)
    for u in units.values():
        if key is None or u.member == units[key].member:
            roster[u.member].append(u)
    if development and observed_only:
        roster = {
            m: owned
            for m, owned in roster.items()
            if any(
                (j.folder(u) / "attempts.jsonl").exists()
                or any(j.folder(u).glob("*.group"))
                for u in owned
            )
        }
    if readers is None:
        review = _Review()
        for owned in roster.values():
            _review_one(study, root, j, owned, transition, review, dispatch)
    else:
        from . import assessment as parallel

        require(
            not dispatch and key is None and assessment is not None,
            "full independent assessment only",
        )
        if not development:
            require(
                readers == parallel.approved(root, transition["clock"]),
                "unapproved assessment pool",
            )
        review, assessment["readback"] = parallel.reduce_members(
            study,
            root,
            roster,
            j,
            transition,
            readers
            | {
                "transition": digest(transition),
                "clock": transition["clock"] if transition else None,
            },
        )
    if dispatch:
        return list(review.queue(study, development))
    if transition and assessment is not None:
        assessment["continuation"] = continuation.assessment(root, transition, review)
    atomic(root / "n03" / ns / "withheld.json", json.dumps(review.errors).encode())
    estimates = []
    if not development:
        sources = history_rows(history_files(root), "n01/sources.csv")
        controls = _controls(
            study,
            units,
            review.status,
            review.tables,
            review.fragments,
            review.evidence,
            development,
        )
        if readers is None:
            estimates = list(grids(study, review.post, sources, controls=controls))
        else:
            # Each independent reader validated local summary identities before
            # transport. The owner checks them against the returned group rows
            # and retains the private layout and tick checks for the full grid.
            from .statistics import _grids

            estimates = list(
                _grids(study, review.post, sources, resample=True, controls=controls)
            )
    _write(
        study,
        units,
        output,
        review.admitted,
        review.status,
        review.tables,
        estimates,
        ns,
        root=root,
        fragments=review.fragments,
        evidence=review.evidence,
    )
    return {
        "namespace": ns,
        "admitted": len(review.admitted),
        "verified": len(review.tables),
        "dispositions": Counter(r["disposition"] for r in review.status.values()),
        "withheld": len(review.errors),
    }
