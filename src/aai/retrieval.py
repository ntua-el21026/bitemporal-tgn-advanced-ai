"""Private, read-only dependency planning and optional member-local N02 refresh."""

import argparse
import csv
import json
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from .design import Study, read_design, require
from .evidence import (
    BULK,
    ERRORS,
    KEY,
    LOCAL,
    ROLES,
    STAGES,
    SUSPENSION,
    Stores,
    assessment,
    auxiliary,
    current_summary,
    fields,
    pair_table,
    project,
    read,
    save,
    source,
    source_editions,
    table,
    unique,
    withheld_source,
    write_if_changed,
)
from .lineage import Target
from .sources import FREEZE, _digest

Member = tuple[str, str, int]


def member(text: str) -> Member:
    ds, model, seed = text.split("/")
    return ds, model, int(seed)


def identity(row: dict) -> Member:
    return row["dataset"], row["model"], int(row["seed"])


def csv_rows(path):
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file, strict=True))


@dataclass
class Index:
    root: Path
    study: Study
    inventory: dict
    ids: dict[Member, str]
    roles: dict[str, set]
    sources: dict

    @classmethod
    def open(cls, private: Path, design: Path = Path("design")):
        root = private.resolve(strict=True)
        require(
            not root.is_relative_to(Path.cwd()) and root.stat().st_mode & 0o077 == 0,
            "owner-only course storage",
        )
        study = read_design(design)
        directory = root / "evidence"
        headers = read(directory / "index.json")
        sources = read(root / "sources/index.json")
        inv = read(directory / "inventory.json")
        fields(sources, design=study.spec["id"], freeze_sha256=FREEZE)
        fields(
            headers,
            design=study.spec["id"],
            inventory="inventory.json",
            recovery_arrival_seed=study.spec["recovery"]["arrival_seed"],
        )
        fields(inv, design=study.spec["id"], freeze=FREEZE, custody=SUSPENSION)
        ids = unique(
            (identity(r["observation"]), key) for key, r in inv["targets"].items()
        )
        require(set(ids) == set(study.roster("eligible")), "inventory population")
        roles = {r: set(study.roster(r)) for r in ROLES}
        for role, keys in roles.items():
            require(
                Counter(headers[role]) == Counter(ids[k] for k in keys),
                "member references",
            )
        require(
            len(set(sources["sources"])) == len(sources["sources"]), "duplicate source"
        )
        return cls(root, study, inv, ids, roles, sources)

    def dependencies(self, key: Member):
        return [r for r in ROLES if key in self.roles[r]]

    def row(self, key: Member):
        return self.inventory["targets"][self.ids[key]]


def plan(index: Index, missing: list[dict]):
    """Deduplicate by immutable object key before counting bytes or adding F04."""
    obligations = Counter(
        (key, *failure) for key in index.ids for failure in index.row(key)["failures"]
    )
    submitted = Counter(
        (identity(row), row["stage"], row["item"], row["reason"]) for row in missing
    )
    require(
        submitted == obligations and all(n == 1 for n in submitted.values()),
        "stale or duplicate missing references",
    )
    objects = {}
    dependencies, invalid, missing_keys, excluded = [], [], [], []
    for row in missing:
        ident = identity(row)
        target = index.row(ident)
        stage, item, reason = row["stage"], row["item"], row["reason"]
        roles = index.dependencies(ident)
        ref = target["files"].get(stage, {}).get(item, {})
        key = row["expected_key"]
        edge = {
            "member": list(ident),
            "target": index.ids[ident],
            "roles": roles,
            "stage": stage,
            "item": item,
            "reason": reason,
        }
        if reason == "not_completed":
            dependencies.append(edge)
            continue
        if reason != "missing" or ref.get("paths"):
            invalid.append(edge)
            continue
        if not key or not ref.get("key"):
            missing_keys.append(edge)
            continue
        if (
            key != ref["key"]
            or len(key) != 64
            or any(c not in "0123456789abcdef" for c in key)
        ):
            invalid.append(edge)
            continue
        raw_size = row["bytes"]
        if raw_size and not raw_size.isdigit():
            invalid.append(edge)
            continue
        size = int(raw_size) if raw_size else None
        if size != ref.get("bytes") or (size is not None and size <= 0):
            invalid.append(edge)
            continue
        requested = [r for r in ("recovery", "diagnosis") if r in roles]
        if "baseline" in roles and item not in BULK:
            requested.append("F04")
        if not requested:
            excluded.append(edge)
            continue
        edge["objectives"] = requested
        category = BULK.get(item, "compact")
        obj = objects.setdefault(
            key, {"key": key, "kind": category, "bytes": size, "dependencies": []}
        )
        fields(obj, kind=category, bytes=size)
        require(edge not in obj["dependencies"], "duplicate missing obligation")
        obj["dependencies"].append(edge)
    for record in objects.values():
        record["objectives"] = sorted(
            {r for edge in record["dependencies"] for r in edge["objectives"]}
        )
        record["priority"] = next(
            i
            for i, r in enumerate(("recovery", "diagnosis", "F04"))
            if r in record["objectives"]
        )
    ordered = sorted(
        objects.values(),
        key=lambda x: (x["priority"], x["kind"] != "compact", x["key"]),
    )

    def counts(rows):
        return {
            "objects": len(rows),
            "known_bytes": sum(x["bytes"] or 0 for x in rows),
            "unknown_sizes": sum(x["bytes"] is None for x in rows),
            "members": len(
                {edge["target"] for x in rows for edge in x["dependencies"]}
            ),
            "kinds": dict(Counter(x["kind"] for x in rows)),
        }

    summary = {
        r: counts([x for x in ordered if r in x["objectives"]])
        for r in ("recovery", "diagnosis", "F04")
    }
    summary.update(
        F04_only=counts([x for x in ordered if x["priority"] == 2]),
        combined=counts(ordered),
    )
    return {
        "schema": "course-retrieval-v1",
        "design": index.study.spec["id"],
        "scope": "catalog estimate only",
        "summary": summary,
        "objects": ordered,
        "invalid": invalid,
        "missing_keys": missing_keys,
        "unknown_sizes": [x["key"] for x in ordered if x["bytes"] is None],
        "unfinished_dependencies": dependencies,
        "outside_objectives": excluded,
    }


class Controlled:
    """Authenticate the original task graph only for selected members and their parents."""

    def __init__(self, index: Index, extra_stores=()):
        self.index = index
        inv = index.inventory
        self.freeze = read(Path(inv["freeze_directory"]) / "freeze.json", FREEZE)
        self.custody = Path(inv["registry"])
        receipt = read(self.custody / "receipt.json", SUSPENSION)
        catalog = read(self.custody / "catalog.json", receipt["catalog_sha256"])
        self.catalog = unique((r["id"], r) for r in catalog["tasks"])
        self.inputs = catalog["inputs"]
        archive = read(
            self.custody / "ARCHIVE.json", receipt["guest_readback"]["archive"]
        )
        stores = dict.fromkeys(
            Path(p).resolve() for p in (*inv["stores"], *extra_stores)
        )
        self.stores = Stores(tuple(stores), archive["objects"])
        self.campaign = archive["campaign"]
        self.streams = {}
        self.heuristics = {}

    def task(self, stage, key, route, parents):
        name = stage + "/" + key
        t = self.catalog[name].copy()
        fields(t, id=name, target=key, route=route, stage=stage, state="completed")
        path = (self.custody / "registry.sqlite").resolve(strict=True)
        for suffix in ("-wal", "-journal"):
            journal = path.with_name(path.name + suffix)
            require(
                not journal.exists() or journal.stat().st_size == 0, "unsealed registry"
            )
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
        ) as db:
            require(
                db.execute("SELECT paused,manifest FROM config").fetchall()
                == [(1, self.campaign)],
                "wrong campaign",
            )
            row = db.execute(
                """SELECT t.spec,t.result,t.generation,a.disposition FROM tasks t
                   JOIN attempts a ON a.task=t.id AND a.generation=t.generation
                   WHERE t.id=? AND t.state='completed'""",
                (name,),
            ).fetchone()
            require(
                row and row[1:] == (t["result"], t["generation"], "completed"),
                "accepted stage",
            )
            links = sorted(
                r[0]
                for r in db.execute("SELECT parent FROM deps WHERE task=?", (name,))
            )
        spec = json.loads(row[0], object_pairs_hook=unique)
        fields(spec, task=name, stage=stage, route=route, target=key)
        fields(spec["input"], route=route, freeze_sha256=FREEZE)
        require(
            all(self.inputs[k] == v for k, v in spec["input"]["objects"].items()),
            "input projection",
        )
        require(links == sorted(spec["parents"]) == sorted(parents), "task parents")
        require(
            all(self.catalog[p]["result"] for p in parents), "missing parent receipt"
        )
        t["inputs"] = spec["input"]
        t["parents"] = {p: self.catalog[p]["result"] for p in parents}
        return t

    def stream(self, dataset):
        if dataset not in self.streams:
            root = self.index.root / "sources"
            src = source(None, root, dataset, self.freeze["datasets"][dataset])
            task = self.task("heuristics", dataset, dataset, [])
            references, _, rows, _ = auxiliary(
                {task["id"]: task}, self.stores, {dataset: src}
            )
            self.heuristics[dataset] = rows
            self.streams[dataset] = (*src, references.get(dataset))
        else:
            require(
                self.streams[dataset][0].source
                == current_summary(self.index.root / "sources", dataset),
                "source changed during member inspection",
            )
        return self.streams[dataset]

    def inspect(self, ident: Member, *, inventory_only=False):
        from .evidence import FILES

        ds, model, seed = ident
        index = self.index
        require(ident in index.roles["baseline"], "not in the baseline")
        key = index.ids[ident]
        entry = self.freeze["selected_checkpoint_targets"][key]
        fields(entry, route=model + "/" + ds, training_seed=seed)
        (initial,) = (
            k
            for k, s in self.freeze["s0_targets"].items()
            if s["checkpoint_target"] == key
        )
        route = self.freeze["routes"][entry["route"]]
        source_problem = None
        try:
            stream, local, ref = self.stream(ds)
        except ERRORS as error:
            if not inventory_only:
                raise
            stream, local, ref = None, False, None
            source_problem = (
                "missing" if isinstance(error, FileNotFoundError) else "invalid"
            )
        tasks = {}
        files, docs, failures = {}, {}, []
        flags = {r: int(ident in keys) for r, keys in index.roles.items()}
        flags.update(source_local=int(local))
        if source_problem:
            failures.append(("source", "current_summary", source_problem))
        elif not local:
            failures.append(("source", "prepared_projection", "missing"))
        for stage in STAGES:
            task = self.task(stage, key, entry["route"], [s + "/" + key for s in tasks])
            tasks[stage] = task
            flags["trained" if stage == "training" else stage] = int(
                task["state"] == "completed"
            )
            items, records, issues = self.stores.inspect(task)
            files[stage] = items
            docs.update(records)
            failures.extend((stage, k, v) for k, v in issues)
            flags[stage + "_local"] = int(not any(k not in BULK for k, _ in issues))
            for item, field in BULK.items():
                if item in FILES[stage]:
                    flags[field + "_local"] = int(
                        item in items and not any(k == item for k, _ in issues)
                    )
        flags["complete"] = flags["trained"] * flags["s0"] * flags["pcore"]
        sources = {s: t["inputs"]["scientific_source_sha256"] for s, t in tasks.items()}
        target = Target(
            key,
            entry,
            route,
            FREEZE,
            stream,
            initial,
            sources,
            {s: t["result_artifacts"] for s, t in tasks.items()},
            self.stores.sizes,
        )
        if source_problem:
            row, epochs = withheld_source(flags, source_problem), []
        else:
            row, epochs = assessment(target, docs, flags, failures, ref)
        names = dict(zip(KEY.split(), ident, strict=True))
        item = {
            "observation": {**names, **row},
            "files": files,
            "sources": sources,
            "s0_target": initial,
            "parents": {s: t["parents"] for s, t in tasks.items()},
            "failures": [list(f) for f in failures],
        }
        return target, item, docs, [{**names, **e} for e in epochs]


def refresh(index: Index, requested: list[Member], stores: list[Path], output: Path):
    """Refresh only named cohorts. Keep historical admission distinct from new decisions."""
    require(
        requested and len(set(requested)) == len(requested),
        "empty or duplicate members",
    )
    require(output.resolve() == index.root / "evidence/n02", "controlled tables only")
    output.mkdir(mode=0o700, exist_ok=True)
    directory = index.root / "evidence"
    public = Path("results/n02")
    reader = Controlled(index, stores)
    updated = set(requested)
    epochs = []
    for ident in requested:
        target, item, _, history = reader.inspect(ident, inventory_only=True)
        index.inventory["targets"][target.identity] = item
        epochs.extend(history)

    # A member refresh reissues a whole table. Check every source once, even
    # when none of its members required payload inspection during this refresh.
    issued = {
        name: csv_rows(Path("results/n01") / f"{name}.csv")
        for name in ("sources", "splits")
    }
    editions, problems = source_editions(
        index.root / "sources",
        {k[0] for k in index.ids},
        issued,
        datasets=reader.freeze["datasets"],
    )
    for ds, (stream, _, _) in reader.streams.items():
        require(
            ds not in editions or editions[ds] == _digest(stream.source),
            "source changed during refresh",
        )
    previous = index.inventory.get("source_summaries", editions)
    changed = {ds for ds in editions if previous.get(ds) != editions[ds]}
    missing = []
    for ident in sorted(index.ids):
        ds = ident[0]
        item = index.row(ident)
        if ds in problems or (ds in changed and ident not in updated):
            problem = problems.get(ds, "invalid")
            flags = project(
                item["observation"],
                f"{KEY} baseline diagnosis recovery trained s0 pcore complete {LOCAL}",
            )
            item["observation"] = withheld_source(flags, problem)
            item["failures"] = [f for f in item["failures"] if f[0] != "source"] + [
                ["source", "current_summary", problem]
            ]
            updated.add(ident)
        for stage, name, reason in item["failures"]:
            loc = item["files"].get(stage, {}).get(name, {})
            missing.append(
                {
                    **project(item["observation"], KEY),
                    "role": (index.dependencies(ident) or ["inventory"])[-1],
                    "stage": stage,
                    "item": name,
                    "reason": reason,
                    "expected_key": loc.get("key"),
                    "bytes": loc.get("bytes"),
                }
            )

    def prior(name):
        path = output / name
        return csv_rows(path if path.is_file() else public / name)

    epochs = [r for r in epochs if r["dataset"] in editions]
    epochs.extend(r for r in prior("epochs.csv") if identity(r) not in updated)
    heuristics = [
        r
        for r in prior("heuristics.csv")
        if r["dataset"] in editions
        and r["dataset"] not in changed
        and r["dataset"] not in reader.heuristics
    ]
    for ds, fresh in reader.heuristics.items():
        if ds in editions:
            heuristics.extend(fresh)
    index.inventory["source_summaries"] = editions
    index.inventory["stores"] = list(map(str, reader.stores.roots))
    write_if_changed(
        directory / "missing.csv", table("missing", sorted(missing, key=identity)), True
    )
    for name in ("components.csv", "recipes.csv", "native.csv"):
        if not (output / name).exists():
            write_if_changed(output / name, (public / name).read_bytes(), True)
    write_if_changed(
        output / "heuristics.csv",
        table(
            "heuristics", sorted(heuristics, key=lambda r: (r["dataset"], r["method"]))
        ),
    )
    rows = [index.row(k)["observation"] for k in sorted(index.ids)]
    write_if_changed(
        output / "epochs.csv",
        table("epochs", sorted(epochs, key=lambda r: (identity(r), int(r["epoch"])))),
    )
    write_if_changed(output / "targets.csv", table("targets", rows))
    write_if_changed(
        output / "pairs.csv", table("pairs", pair_table(index.study, rows))
    )
    save(directory / "inventory.json", index.inventory)


def _refresh_members(root, members, stores):
    """Match the selective import's lock and preserve unfinished refresh intent."""
    import fcntl

    from .journal import Journal, atomic, encode

    directory = root / "evidence"
    with (directory / "import.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(
            not (directory / "pending-import.json").exists(), "finish selective import"
        )
        require(
            not (root / "n04/production/primary/history").exists(),
            "historical edition fixed",
        )
        intent = directory / "pending-refresh.json"
        body = encode([members, [str(p.resolve(strict=True)) for p in stores]])
        signed = Journal(root, "production").sign(body) + body
        if intent.exists():
            require(intent.read_bytes() == signed, "different pending refresh")
        else:
            atomic(intent, signed, new=True)
        index = Index.open(root)
        refresh(index, members, stores, directory / "n02")
        report = plan(index, csv_rows(directory / "missing.csv"))
        save(directory / "retrieval-plan.json", report)
        intent.unlink()
        return report["summary"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--member", action="append", type=member, default=[])
    parser.add_argument("--store", action="append", type=Path, default=[])
    args = parser.parse_args()
    require(not args.store or args.member, "specify members to refresh")
    if args.member:
        from .fleet.deadline import guarded, preparation
        from .journal import private_dir

        root = private_dir(args.private)
        summary = guarded(
            lambda: _refresh_members(root, args.member, args.store), *preparation(root)
        )
        print(json.dumps(summary, indent=2))
        return
    index = Index.open(args.private)
    directory = index.root / "evidence"
    report = plan(index, csv_rows(directory / "missing.csv"))
    save(directory / "retrieval-plan.json", report)
    print(json.dumps(report["summary"], indent=2))


if __name__ == "__main__":
    main()
