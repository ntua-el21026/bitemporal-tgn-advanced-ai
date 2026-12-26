"""Public diagnostic derivatives. Only the controlled reader can reduce raw groups."""

import csv
import io
import json
from collections import Counter, defaultdict
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from . import analysis
from .design import require
from .journal import atomic
from .lineage import digest
from .plan import plan, positions, ready


def _csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue().encode()


def _members(study, admitted):
    def read(name):
        with Path("results", name).open() as f:
            return list(csv.DictReader(f))

    history = analysis.targets(study, read("n02/targets.csv"), read("n01/sources.csv"))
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


def _write(study, units, folder, admitted, status, tables, intervals, namespace):
    files = {
        "members.csv": _csv(list(_members(study, admitted))),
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

    files["estimates.json"] = packed({"tables": tables, "grids": intervals})
    manifest = {
        "design": digest(asdict(study)),
        "namespace": namespace,
        "inputs": {name: sha256(data).hexdigest() for name, data in files.items()},
    }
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
                    [self.namespace, self.members, self.plan, self.tables, self.grids]
                ),
            ),
            "changed edition",
        )
        return self


def open_edition(study, folder=Path("results/n03"), *, development=False):
    """The reviewed edition manifest is a Git input. Never trust a loose result CSV."""
    manifest = json.loads((folder / "edition.json").read_text())
    e = object.__new__(Edition)
    e.namespace = manifest["namespace"]
    require(
        e.namespace in (("development",) if development else ("design", "production"))
        and digest(asdict(study)) == manifest["design"],
        "edition lineage",
    )
    if not development:
        require(
            folder.resolve() == Path("results/n03").resolve(),
            "reviewed course release required",
        )

    def read(name):
        data = (folder / name).read_bytes()
        require(
            sha256(data).hexdigest() == manifest["inputs"][name], "stale table " + name
        )
        return data.decode()

    e.members = list(csv.DictReader(io.StringIO(read("members.csv"))))
    e.plan = list(csv.DictReader(io.StringIO(read("plan.csv"))))
    tables = json.loads(read("estimates.json"))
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
        e.members == list(_members(study, approved)) and len(e.plan) == len(units),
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
        if row["unit"] in e.tables:
            t = e.tables[u.key]
            expected = positions(study, u, development)
            special = u.family in ("catalog", "intervention")
            require(
                row["acquired"] == row["verified"] == (1 if special else len(expected))
                and t["parents"] == list(u.parents)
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
                )
                and (special or tuple(g["group"] for g in t["groups"]) == expected),
                "incomplete exhibit",
            )
    known = {
        r["unit"]
        for r in e.plan
        if r["disposition"] in ("valid", "undefined", "absent")
    }
    require(
        set(e.tables) == known and all(set(units[k].parents) <= known for k in known),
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
    e._seal = (id(e), digest([e.namespace, e.members, e.plan, e.tables, e.grids]))
    return e


def _record(result, study, unit, parents):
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
    if unit.family == "original" and unit.regime.startswith("node-correlated/"):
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
        row.update(describe(result, scale, parent=parent))
        for g, exposure in zip(row["groups"], result.exposures, strict=True):
            g["exposure"] = exposure
        row["ticks_per_second"] = scale
    return row


def reduce_store(study, units, root, development, output, key=None, dispatch=False):
    """Revalidate only available members. Missing parents propagate within their own graph."""
    from .admission import decision_path
    from .campaign import worker
    from .journal import Journal
    from .outcomes import compact
    from .statistics import grids

    ns = "development" if development else "production"
    if key is not None:
        require(
            key in units and development,
            "only development can restrict the reduction roster",
        )
    if not dispatch and development:
        require(
            output.resolve().is_relative_to(root.resolve()),
            "development outputs stay private",
        )
    j = Journal(root, ns)
    roster = defaultdict(list)
    for u in units.values():
        if key is None or u.member == units[key].member:
            roster[u.member].append(u)
    admitted, tables, status, post, children = set(), {}, {}, {}, set()
    mapping = {}
    errors = {}
    for member, owned in roster.items():
        first = owned[0]
        if (
            not development
            and not decision_path(
                root, (first.dataset, first.model, first.training_seed)
            ).exists()
        ):
            continue
        try:
            if development:
                w = worker(study, root, first, True)
            else:
                from .sealed import open_case
                from .worker import Worker

                w = Worker(
                    study,
                    open_case(root, (first.dataset, first.model, first.training_seed)),
                    j,
                    readonly=True,
                )
        except (ValueError, RuntimeError, KeyError, OSError) as exc:
            errors[member] = str(exc)
            continue
        admitted.add(member)
        cache = {}
        for u in owned:
            folder = j.folder(u)
            acquired = sum(1 for _ in folder.glob("*.group"))
            if not acquired and not (folder / "attempts.jsonl").exists():
                continue
            row = status[u.key] = {
                "disposition": "failed",
                "acquired": acquired,
                "verified": 0,
            }
            try:
                require(set(u.parents) <= tables.keys(), "parent withheld")
                child = u.family == "isolated"
                resumable = child or u.family in ("original", "dense")
                series = w.read(u, cache, partial=resumable)
                require(series.namespace == ns, "wrong acquisition namespace")
                row["verified"] = len(series.pins)
                require(row["verified"] == acquired, "unexpected extra boundaries")
                if child:
                    children.update((u.key, i) for i in series.pins)
                if resumable and len(series.pins) != len(w.frame(u).positions):
                    if series.post:
                        post[u] = [compact(g) for g in series.post]
                        row["disposition"] = "partial"
                    continue
                if u.family == "original":
                    cache[u.key] = series
                require(
                    mapping.setdefault(u.assignment, series.mapping["prefix"])
                    == series.mapping["prefix"],
                    "shared assignment",
                )
                tables[u.key] = _record(series, study, u, cache)
                if series.post and u.family in ("original", "isolated", "dense"):
                    post[u] = [compact(g) for g in series.post]
                row["disposition"] = (
                    "absent"
                    if u.family == "intervention" and not series.extra
                    else "undefined"
                    if series.post and not sum(g["weight"] for g in series.post)
                    else "valid"
                )
                if u.family not in ("controls", "original"):
                    cache.pop(u.key, None)
            except (
                OSError,
                ValueError,
                RuntimeError,
                KeyError,
                TypeError,
                IndexError,
            ) as exc:
                errors[u.key] = str(exc)
                row["verified"] = 0
                tables.pop(u.key, None)
                cache.pop(u.key, None)
        del cache, w
    atomic(root / "n03" / ns / "withheld.json", json.dumps(errors).encode())
    if dispatch:
        require(not development, "dispatch is for the issued calendar")
        return [
            r
            for r in ready(study, admitted, set(tables), children)
            if r["key"] not in errors
        ]
    estimates = [] if development else list(grids(study, post))
    _write(study, units, output, admitted, status, tables, estimates, ns)
    return {
        "namespace": ns,
        "admitted": len(admitted),
        "verified": len(tables),
        "dispositions": Counter(r["disposition"] for r in status.values()),
        "withheld": len(errors),
    }
