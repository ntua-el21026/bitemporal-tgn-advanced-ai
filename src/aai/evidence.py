"""Read the suspended N02 records in place. No producer, staging or model calls.

The authenticated catalog binds task receipts to accepted artifact keys, even
when a local object is absent. Binary access is tested separately from the
scientific checks on compact observations in aai.lineage.
"""

import argparse
import csv
import hashlib
import io
import json
import math
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

from .analysis import coverage, seed_summaries
from .design import Study, read_design, require
from .lineage import Stream, Target, digest, fields, pins, result
from .sources import FREEZE, _digest, _identity, _sealed, source_design

# SHA-256 of the retained suspension receipt, not a local object locator.
SUSPENSION = "f21189ce3073ddb454b14ac703e95b47bc28970dfaf37579312c9d6162832156"
ROLES = ("baseline", "diagnosis", "recovery")
STAGES = ("training", "s0", "pcore")
FILES = {
    "training": (
        "training",
        "population",
        "selection",
        "supervisor",
        "selection_candidate",
        "selected_marker",
        "selected_weights",
    ),
    "s0": ("s0", "environment.json", "snapshot"),
    "pcore": ("pcore", "environment.json", "rows"),
    "heuristics": ("heuristics", "rows"),
    "native": ("native", "measurements.json", "selection_receipt", "split_record"),
}
BULK = {"selected_weights": "weights", "snapshot": "snapshot", "rows": "rows"}
KEY = "dataset model seed"
METRICS = "weighted_sum denominator mrr queries eligible no_valid_negatives"
LOCAL = "source_local training_local weights_local s0_local snapshot_local pcore_local rows_local"
COLUMNS = {
    "targets": f"{KEY} baseline diagnosis recovery trained s0 pcore complete accessible admitted "
    f"selected_epoch validation_mrr validation_denominator {METRICS} metric_status input_status {LOCAL}",
    "pairs": "dataset model baseline_status eligible trained complete supported accessible admitted mean_mrr mean_status",
    "epochs": f"{KEY} epoch step weighted_sum denominator mrr selected",
    "heuristics": f"dataset method {METRICS}",
    "native": "track status seed queries metric value best_epoch pending_epoch",
    "recipes": "dataset model training validation s0 replay learning_rate weight_decay optimizer transform pca_groups pca_events post_pca_events",
    "missing": f"{KEY} role stage item reason expected_key bytes",
}
ERRORS = (ValueError, KeyError, TypeError, IndexError, OSError, StopIteration)


def unique(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out, "duplicate key")
        out[key] = value
    return out


def read(path: Path, pin: str | None = None):
    payload = path.read_bytes()
    if pin:
        require(
            hashlib.sha256(payload).hexdigest() == pin,
            f"changed compact record {path.name}",
        )
    return json.loads(payload, object_pairs_hook=unique)


def probe(path: Path, size: int):
    """Bounded access check, not full byte authentication or restoration."""
    require(
        path.is_file() and not path.is_symlink() and path.stat().st_size == size > 0,
        "object length or type",
    )
    with path.open("rb") as handle:
        n = min(size, 64)
        require(len(handle.read(n)) == n, "unreadable header")
        handle.seek(size - n)
        require(len(handle.read(n)) == n, "unreadable tail")


def registry(custody: Path):
    receipt = read(custody / "receipt.json", SUSPENSION)
    catalog = read(custody / "catalog.json", receipt["catalog_sha256"])
    witness = receipt["guest_readback"]
    archive = read(custody / "ARCHIVE.json", witness["archive"])
    fields(archive, database_sha256=witness["database"], states=receipt["counts"])
    require(len(archive["objects"]) == witness["objects"], "archive inventory")
    path = custody / "registry.sqlite"
    for suffix in ("-wal", "-journal"):
        journal = path.with_name(path.name + suffix)
        require(
            not journal.exists() or journal.stat().st_size == 0,
            "unsealed journal requires a consistent snapshot",
        )
    with path.open("rb") as file:
        require(
            hashlib.file_digest(file, "sha256").hexdigest() == witness["database"],
            "suspension database",
        )
    # The sealed witness has no pending journal. Immutable avoids creating a shared-memory file.
    tasks = unique((r["id"], r) for r in catalog["tasks"])
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        require(
            db.execute("SELECT paused, manifest FROM config").fetchall()
            == [(1, archive["campaign"])],
            "campaign",
        )
        links = defaultdict(list)
        for task, parent in db.execute("SELECT task, parent FROM deps"):
            links[task].append(parent)
        rows = db.execute("""SELECT t.id, t.spec, t.state, t.generation, t.result, a.disposition
            FROM tasks t LEFT JOIN attempts a ON a.task=t.id AND a.generation=t.generation""").fetchall()
    require(Counter(row[0] for row in rows) == Counter(tasks.keys()), "registry tasks")
    require(Counter(row[2] for row in rows) == receipt["counts"], "suspension totals")
    for key, raw, state, generation, accepted, outcome in rows:
        rec, spec = tasks[key], json.loads(raw, object_pairs_hook=unique)
        stage, target = key.split("/", 1)
        fields(
            rec,
            stage=stage,
            target=target,
            route=spec["route"],
            state=state,
            generation=generation,
            result=accepted,
        )
        fields(spec, task=key, stage=stage, target=target)
        inputs = spec["input"]
        fields(inputs, freeze_sha256=FREEZE, route=spec["route"])
        require(
            all(catalog["inputs"][k] == v for k, v in inputs["objects"].items()),
            "input projection",
        )
        parents = sorted(links[key])
        require(sorted(spec["parents"]) == parents, "registry edges")
        if stage != "reconcile":
            expected = (
                [s + "/" + target for s in STAGES[: STAGES.index(stage)]]
                if stage in STAGES
                else []
            )
            require(sorted(expected) == parents, "stage dependency")
        if state == "completed":
            require(
                outcome == "completed" and all(tasks[p]["result"] for p in parents),
                "accepted parents",
            )
            for pin in (accepted, *rec["result_artifacts"].values()):
                require(archive["objects"][pin] > 0, "unarchived record")
        else:
            require(state == "pending" and accepted is None, "unfinished stage")
        rec["parents"] = {p: tasks[p]["result"] for p in parents}
        rec["inputs"] = inputs
    return tasks, archive["objects"]


def targets(freeze: dict, study: Study, tasks: dict):
    """Map by frozen route and seed, never by folder order or completion dates."""
    entries = freeze["selected_checkpoint_targets"]
    states = unique(
        (s["checkpoint_target"], key) for key, s in freeze["s0_targets"].items()
    )
    require(set(states) == set(entries), "S0 population")
    for stage in STAGES:
        require(
            {t["target"] for t in tasks.values() if t["stage"] == stage}
            == set(entries),
            "task population",
        )
    for cell in study.cells:
        if cell["baseline_status"].startswith("excluded"):
            why = {"E-R": "excluded_roles", "E-C": "excluded_capacity"}
            require(
                cell["model"] == "M2"
                and why[freeze["jodie_exclusions"][cell["dataset"]][0]]
                == cell["baseline_status"],
                "exclusion",
            )
    found = {}
    for key, entry in entries.items():
        route = freeze["routes"][entry["route"]]
        identity = route["dataset"], route["model"], entry["training_seed"]
        require(
            entry["route"] == identity[1] + "/" + identity[0] and digest(entry) == key,
            "target registration",
        )
        require(identity not in found, "ambiguous target")
        require(
            all(
                tasks[stage + "/" + key]["route"] == entry["route"] for stage in STAGES
            ),
            "crossed route",
        )
        found[identity] = key, states[key]
    require(set(found) == set(study.roster("eligible")), "eligible population")
    return found


def current_summary(sources: Path, name: str, design=Path("design")):
    """Only the current successful N01 membership can authorize a cached scan."""
    index = read(sources / "index.json")
    register = source_design(design)
    fields(index, design=register["spec"]["id"], freeze_sha256=FREEZE)
    return _summary(sources, name, index, _digest(register))


def _summary(sources, name, index, design_pin):
    leaf = name + ".json"
    require(
        isinstance(index["sources"], list)
        and index["sources"].count(leaf) == 1
        and isinstance(index["missing_or_invalid"], dict)
        and name not in index["missing_or_invalid"],
        f"no current N01 success for {name}",
    )
    previous = read(sources / leaf)
    fields(previous["identity"], freeze_sha256=FREEZE, design=design_pin)
    tables = previous["tables"]
    require(
        previous["summary_sha256"] == _digest(tables)
        and [row["dataset"] for row in tables["sources"]] == [name],
        "source table",
    )
    # The initial index records successful names. New editions additionally bind
    # the complete summary, including order and first-group witnesses.
    require(index.get("version", 1) in (1, 2), "unknown N01 edition")
    if index.get("version") == 2 or "summaries" in index:
        require(
            isinstance(index.get("summaries"), dict)
            and index["summaries"].get(name) == _digest(previous),
            "source edition",
        )
    return previous


def source_editions(sources, names, issued, *, datasets=None, legacy=False):
    """Check all reused streams against one N01 edition without opening payloads."""
    index = read(sources / "index.json")
    require(
        not legacy or (index.get("version", 1) == 1 and "summaries" not in index),
        "unbound inventory requires its original N01 index",
    )
    register = source_design()
    fields(index, design=register["spec"]["id"], freeze_sha256=FREEZE)
    design_pin = _digest(register)
    editions, problems = {}, {}
    for name in sorted(names):
        try:
            scan = _summary(sources, name, index, design_pin)
            # A legacy inventory need not have stored per-stream commitments.
            # In either case reconcile the actual N01 rows used in this edition.
            for table_name in ("sources", "splits"):
                rows = [
                    {k: str(v) for k, v in row.items()}
                    for row in scan["tables"][table_name]
                ]
                require(
                    rows == [r for r in issued[table_name] if r["dataset"] == name],
                    "inconsistent N01 tables",
                )
            if datasets is not None:
                fields(scan["identity"], manifest=datasets[name]["manifest_sha256"])
                Stream(name, datasets[name], scan).check_population()
            editions[name] = _digest(scan)
        except ERRORS as error:
            problems[name] = (
                "missing" if isinstance(error, FileNotFoundError) else "invalid"
            )
    require(index == read(sources / "index.json"), "N01 changed during assessment")
    return editions, problems


def source(
    storage: Path | None, sources: Path, name: str, data: dict, design=Path("design")
):
    """Reuse the N01 split and order scan for this exact prepared file."""
    previous = current_summary(sources, name, design)
    fields(previous["identity"], manifest=data["manifest_sha256"])
    if storage is None:
        storage = Path(previous["identity"]["database"][0]).parents[2]
    stream = Stream(name, data, previous)
    stream.check_population()
    folder = storage / "processed" / data["dataset_variant_id"]
    path = folder / (data["processed_sha256"] + ".sqlite")
    try:
        # A missing manifest cannot conceal a contradictory file or sidecar.
        _sealed(path)
        try:
            physical = _identity(path)
        except (FileNotFoundError, PermissionError):
            physical = None
        require(
            physical is None or physical == previous["identity"]["database"],
            "stale N01 database",
        )
        manifest = read(folder / "manifest.json", data["manifest_sha256"])
        if physical is None:
            return stream, False
        probe(path, manifest["bytes"])
        require(_identity(path) == physical, "projection changed during access")
        _sealed(path)
        local = True
    except (FileNotFoundError, PermissionError):
        local = False
    return stream, local


@dataclass(frozen=True)
class Stores:
    roots: tuple[Path, ...]
    sizes: dict

    def lookup(self, key: str):
        pins(key)
        paths = [root / key[:2] / key for root in self.roots]
        return [p for p in paths if p.is_file()]

    def inspect(self, task: dict):
        """Resolve only accepted references. Conflicts invalidate the affected stage."""
        stage = task["stage"]
        refs = task.get("result_artifacts", {})
        details, docs, failures = {}, {}, []
        if task["state"] != "completed":
            return {}, {}, [(stage, "not_completed")]
        for item in (*FILES[stage], "receipt"):
            key = task["result"] if item == "receipt" else refs[item]
            paths = self.lookup(key)
            details[item] = {
                "key": key,
                "bytes": self.sizes[key],
                "paths": list(map(str, paths)),
            }
            # The sealed catalog records the accepted receipt and exact artifact map.
            # A local duplicate is optional but must agree if present.
            if not paths:
                if item != "receipt":
                    failures.append((item, "missing"))
                continue
            try:
                for path in paths:
                    probe(path, self.sizes[key])
                    if item in BULK:
                        continue
                    data = read(path, key)
                    if item == "receipt":
                        fields(
                            data,
                            schema="n02-node-result-v1",
                            outcome="passed",
                            task=task["id"],
                            stage=stage,
                            target=task["target"],
                            dependencies=task["parents"],
                            input_sha256=digest(task["inputs"]),
                            artifacts=refs,
                        )
                    else:
                        docs[
                            stage + "_environment"
                            if item == "environment.json"
                            else item
                        ] = data
            except ERRORS:
                failures.append((item, "invalid"))
        return details, docs, failures


def project(row, columns):
    return {k: row[k] for k in columns.split()}


def auxiliary(tasks, stores, streams):
    """Keep distinct protocols, with a shared test-layout witness for P-core."""
    references, details, heuristics, native = {}, {}, [], []
    for key, task in tasks.items():
        stage, name = task["stage"], task["target"]
        if stage not in ("heuristics", "native"):
            continue
        locators, docs, failures = stores.inspect(task)
        details[key] = {"files": locators, "failures": failures}
        status = "pending" if task["state"] != "completed" else "missing"
        if any(reason == "invalid" for _, reason in failures):
            status = "invalid"
        if any(k not in BULK for k, _ in failures):
            if stage == "native":
                native.append({"track": name, "status": status})
            continue
        record, refs = docs[stage], task["result_artifacts"]
        inputs = task["inputs"]
        binding = {
            "plan_sha256": FREEZE,
            "source_sha256": inputs["scientific_source_sha256"],
        }
        try:
            if stage == "heuristics":
                stream = streams[name][0]
                result(
                    record,
                    "n02-13-heuristics-v1",
                    dataset=name,
                    test=stream.test,
                    dataset_sha256=stream.data["processed_sha256"],
                    **binding,
                )
                fields(
                    record["rows"],
                    sha256=refs["rows"],
                    bytes=stores.sizes[refs["rows"]],
                )
                metrics = record["metrics"]
                first = metrics["edgebank-unlimited"]
                require(
                    set(metrics)
                    == {"edgebank-unlimited", "destination-frequency-then-recency"},
                    "heuristic methods",
                )
                for metric in metrics.values():
                    stream.check_test(metric, first)
                references[name] = first
                heuristics.extend(
                    dict(dataset=name, method=k, **project(m, METRICS))
                    for k, m in metrics.items()
                )
            else:
                result(
                    record,
                    "n02-13-native-v2",
                    track=name,
                    split="test",
                    scope="complete-native-protocol",
                    measurements_sha256=refs["measurements.json"],
                    **binding,
                )
                require(
                    record["release_sha256"] in inputs["objects"].values(),
                    "native release",
                )
                for k in (
                    "native_checkpoint",
                    "split_record",
                    "selection_receipt",
                    "evaluation_rows",
                ):
                    fields(record[k], sha256=refs[k], bytes=stores.sizes[refs[k]])
                n = docs["split_record"]["splits"]["test"]["rows"]
                require(
                    n > 0
                    and n == record["test_queries"] == record["expected_test_queries"],
                    "native coverage",
                )
                m, selected = docs["measurements.json"], docs["selection_receipt"]
                fields(
                    m,
                    test_queries=n,
                    expected_test_queries=n,
                    metrics=record["metrics"],
                    seed=record["seed"],
                    worker_pid=record["worker_pid"],
                )
                fields(record, environment_sha256=digest(m["environment"]))
                fields(selected, seed=record["seed"])
                best = selected["best_epoch_native_index"]
                require(
                    selected["epochs"] > 0 and 0 <= best <= selected["epochs"],
                    "native selection",
                )
                if name.startswith("benchtemp-"):
                    fields(record, native_environment="benchtemp-py310-cpu-v1", seed=0)
                    fields(
                        selected,
                        stop_epoch_native_index=selected["epochs"] - 1,
                        actual_tested_epoch_native_index=best
                        if selected["reloaded_best"]
                        else selected["epochs"] - 1,
                        criterion="native EarlyStopMonitor validation AP",
                        pending_messages_epoch_native_index=selected[
                            "stop_epoch_native_index"
                        ],
                        temporal_buffers_epoch_native_index=selected[
                            "actual_tested_epoch_native_index"
                        ],
                        complete_pretest_archive_sha256=refs["native_checkpoint"],
                        tested_weights_checkpoint_sha256=refs[
                            "tested_native_checkpoint"
                        ],
                    )
                    require(
                        len(selected["validation_ap"]) == selected["epochs"],
                        "BenchTemp stopping",
                    )
                    expected = {
                        "benchtemp-batch-mean-ap",
                        "benchtemp-batch-mean-roc-auc",
                    }
                    tolerance = 1e-14
                else:
                    fields(record, native_environment="wiki-py312-cpu-v1", seed=1)
                    fields(
                        selected,
                        criterion="native early stopper on official validation MRR",
                    )
                    require(
                        len(selected["validation_mrr"]) == selected["epochs"],
                        "Wiki-v2 stopping",
                    )
                    require(
                        name == "wiki-v2-tgn"
                        and record["frozen_operands"]["sha256"]
                        == refs["frozen_operands"],
                        "native operands",
                    )
                    expected = {"tgb-evaluator-mrr"}
                    tolerance = 1e-6
                # Producer limits compare two retained aggregates only. The reported
                # values remain the native reductions, including their FP32 rounding.
                require(
                    set(m["metrics"]) == expected == set(m["portable_metrics"])
                    and all(
                        math.isfinite(v)
                        and 0 <= v <= 1
                        and abs(m["portable_metrics"][k] - v) <= tolerance
                        for k, v in m["metrics"].items()
                    ),
                    "native metrics",
                )
                native.extend(
                    {
                        "track": name,
                        "status": "completed",
                        "seed": m["seed"],
                        "queries": n,
                        "metric": k,
                        "value": v,
                        "best_epoch": best,
                        "pending_epoch": selected.get(
                            "pending_messages_epoch_native_index"
                        ),
                    }
                    for k, v in m["metrics"].items()
                )
        except ERRORS as error:
            details[key]["failures"].append((stage, str(error)))
            if stage == "native":
                native.append({"track": name, "status": "invalid"})
    return references, details, heuristics, native


def assessment(
    target: Target, docs: dict, flags: dict, missing: list, reference: dict | None
):
    """Report a scalar only after all compact evidence for its claim passes."""
    row = {**flags, "admitted": 0}
    reason = {"not_completed": 1, "missing": 2, "invalid": 3}
    epochs = []
    for stage in STAGES:
        bad = [code for s, name, code in missing if s == stage and name not in BULK]
        if bad:
            row["metric_status"] = max(bad, key=reason.get)
            break
        try:
            if stage == "training":
                num = target.selection(docs)
                selected = docs["training"]["selected_replay"]
                row.update(
                    selected_epoch=num,
                    validation_mrr=selected["mrr"],
                    validation_denominator=selected["denominator"],
                )
                epochs = [
                    dict(
                        epoch=i,
                        selected=int(i == num),
                        **project(r, "step weighted_sum denominator mrr"),
                    )
                    for i, r in enumerate(docs["training"]["validation"], 1)
                ]
            elif stage == "s0":
                target.warm_state(docs)
            elif reference is None:
                missing.append(("pcore", "layout_reference", "missing"))
                row["metric_status"] = "missing"
            else:
                target.prediction(docs, reference)
                metrics = docs["pcore"]["metrics"]
                if not flags["baseline"]:
                    row["metric_status"] = "inventory_only"
                elif metrics["mrr"] is None:
                    row["metric_status"] = "undefined"
                else:
                    row.update(metric_status="supported", **project(metrics, METRICS))
        except ERRORS as error:
            missing.append((stage, str(error), "invalid"))
            row["metric_status"] = "invalid"
            break
    row["accessible"] = int(not missing and all(row[name] for name in LOCAL.split()))
    row["input_status"] = max(
        (code for _, _, code in missing), key=reason.get, default="live_checks_pending"
    )
    return row, epochs


def write_if_changed(path, data, private=False):
    if path.exists() and path.read_bytes() == data:
        return
    path.parent.mkdir(mode=0o700 if private else 0o755, parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data)
    tmp = Path(f.name)
    if not private:
        tmp.chmod(0o644)
    from .fleet.deadline import check_write

    try:
        check_write()
        tmp.replace(path)
    except TimeoutError:
        tmp.unlink(missing_ok=True)
        raise


def table(name, rows):
    data = io.StringIO(newline="")
    writer = csv.DictWriter(data, fieldnames=COLUMNS[name].split(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return data.getvalue().encode()


def save(path, data):
    write_if_changed(
        path,
        (json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n").encode(),
        True,
    )


def recipe(route):
    fit = route.get("calibration") if route["mapping"] == "pca-18" else None
    return dict(
        pca_groups=fit["group_count"] if fit else 0,
        pca_events=fit["event_count"] if fit else 0,
        post_pca_events=route["optimization_events_per_epoch"]
        if fit
        else "inapplicable",
        **project(route, "model dataset"),
        **project(route["phase_devices"], "training validation s0 replay"),
        **project(route["model_configuration"], "learning_rate weight_decay optimizer"),
        transform=route["feature_policy"]["transform"],
    )


def withheld_source(flags, problem):
    """Preserve file counts while excluding metrics from an obsolete stream."""
    return dict(
        flags,
        admitted=0,
        accessible=0,
        source_local=0,
        metric_status=problem,
        input_status=problem,
    )


def inspect_target(
    target,
    stage_tasks,
    stores,
    flags,
    local,
    reference,
    cache=None,
    source_problem=None,
):
    """Per-target restart. Refresh locations on each pass, even for cached observations."""
    docs, failures, items = {}, [], {}
    flags = {**flags, "source_local": int(local)}
    if source_problem:
        failures.append(("source", "current_summary", source_problem))
    elif not local:
        failures.append(("source", "prepared_projection", "missing"))
    for stage, task in stage_tasks.items():
        files, records, problems = stores.inspect(task)
        docs.update(records)
        failures.extend((stage, item, code) for item, code in problems)
        items[stage] = files
        flags[stage + "_local"] = int(not any(item not in BULK for item, _ in problems))
        for item, field in BULK.items():
            if item in FILES[stage]:
                flags[field + "_local"] = int(
                    item in files and not any(k == item for k, _ in problems)
                )
    if source_problem:
        # Keep coverage and file availability visible, but do not evaluate the
        # target or consult any cached metrics from an earlier source edition.
        row = withheld_source(flags, source_problem)
        return {"observation": row, "epochs": [], "failures": failures}, items
    context = {
        "version": 1,
        "target": target.identity,
        "suspension": SUSPENSION,
        "flags": flags,
        "sources": target.sources,
        "order": target.stream.source["warmup_sha256"],
        "first": target.stream.source["first_test_group_events"],
        "splits": target.stream.source["tables"]["splits"],
        "reference": reference,
        "issues": list(failures),
    }
    fingerprint = digest(context)
    if cache and cache.is_file():
        prior = read(cache)
        if prior["key"] == fingerprint:
            require(digest(prior["value"]) == prior["checksum"], "damaged target cache")
            return prior["value"], items
    row, epochs = assessment(target, docs, flags, failures, reference)
    value = {"observation": row, "epochs": epochs, "failures": failures}
    if cache:
        save(cache, {"key": fingerprint, "value": value, "checksum": digest(value)})
    return value, items


def pair_table(study, observations):
    """Report each of the 36 cells, distinguishing zero intersections from exclusions."""
    index = unique(
        ((r["dataset"], r["model"], int(r["seed"])), r) for r in observations
    )
    require(set(index) == set(study.roster("eligible")), "partial inventory")
    means = {
        (r["dataset"], r["model"]): r["mean"] for r in seed_summaries(study, index)
    }
    for cell in study.cells:
        ds, model = cell["dataset"], cell["model"]
        group = [r for (d, m, _), r in index.items() if (d, m) == (ds, model)]
        n, complete, supported, accessible, admitted = coverage(group)
        mean = means.get((ds, model))
        status = cell["baseline_status"]
        if status == "included":
            status = "supported" if mean is not None else "insufficient_support"
        yield {
            **project(cell, "dataset model baseline_status"),
            "eligible": n,
            "trained": sum(r["trained"] for r in group),
            "complete": complete,
            "supported": supported,
            "accessible": accessible,
            "admitted": admitted,
            "mean_mrr": mean,
            "mean_status": status,
        }


def select(inventory: dict, study: Study, role: str, requested=None):
    """Fail closed on any missing or unqualified request, including the default full role."""
    require(role in ROLES, "study role")
    roster = set(study.roster(role))
    keys = list(sorted(roster) if requested is None else requested)
    require(
        keys and set(keys) <= roster and len(set(keys)) == len(keys),
        "unauthorized or duplicate request",
    )
    obs = unique(
        (tuple(v["observation"][k] for k in KEY.split()), v)
        for v in inventory["targets"].values()
    )
    require(all(key in obs for key in keys), "incomplete requested population")
    for key in keys:
        record = obs[key]
        row = record["observation"]
        require(
            row.get(role) == 1
            and row.get("admitted") == 1
            and row.get("input_status") == "admitted"
            and row.get("metric_status") == "supported"
            and all(
                row.get(k) == 1
                for k in (
                    "trained",
                    "s0",
                    "pcore",
                    "complete",
                    "accessible",
                    *LOCAL.split(),
                )
            )
            and inventory.get("design") == study.spec["id"]
            and inventory.get("freeze") == FREEZE
            and inventory.get("custody") == SUSPENSION
            and not record["failures"]
            and all(
                record.get("files", {}).get(stage, {}).get(item, {}).get("paths")
                for stage in STAGES
                for item in FILES[stage]
            ),
            f"unqualified member {key}",
        )
    return tuple(obs[k] for k in keys)


def report(
    storage: Path,
    custody: Path,
    freeze: Path,
    sources: Path,
    design: Path = Path("design"),
    private: Path | None = None,
    output: Path | None = None,
    extra_stores=(),
):
    """Read-only by default. Explicit output directories enable retrospective export."""
    study = read_design(design)
    if private or output:
        require(private and output, "both output roots required")
        p, o = private.resolve(), output.resolve()
        protected = (storage, custody, freeze, sources, *extra_stores)
        require(
            not p.is_relative_to(Path.cwd())
            and not p.is_relative_to(o)
            and not o.is_relative_to(p)
            and all(
                not root.is_relative_to(base.resolve())
                for root in (p, o)
                for base in protected
            ),
            "unsafe export paths",
        )
        private.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(private.stat().st_mode & 0o077 == 0, "private directory permissions")
    tasks, sizes = registry(custody.resolve())
    data = read(freeze / "freeze.json", FREEZE)
    found = targets(data, study, tasks)
    production = storage / "n02-production-v1"
    roots = [
        *sorted(production.glob("work/*/cache/objects")),
        *sorted(production.glob("controller*/artifacts/objects")),
        storage / "n02-cloud-deployment-cache-v1" / "objects",
        *extra_stores,
    ]
    stores = Stores(tuple(root.resolve() for root in roots), sizes)
    streams, problems = {}, {}
    for name, binding in data["datasets"].items():
        try:
            streams[name] = source(storage.resolve(), sources, name, binding, design)
        except ERRORS as error:
            problems[name] = (
                "missing" if isinstance(error, FileNotFoundError) else "invalid"
            )
    reference, aux, heuristics, native = auxiliary(tasks, stores, streams)
    members = {role: set(study.roster(role)) for role in ROLES}
    cells = {(c["dataset"], c["model"]): c for c in study.cells}
    tables = {
        "heuristics": heuristics,
        "native": native,
        "epochs": [],
        "targets": [],
        "recipes": [recipe(r) for r in data["routes"].values()],
    }
    inventory = {
        "design": study.spec["id"],
        "freeze": FREEZE,
        "custody": SUSPENSION,
        "stores": list(map(str, stores.roots)),
        "source_indexes": str(sources.resolve()),
        "source_summaries": {d: _digest(st.source) for d, (st, _) in streams.items()},
        "registry": str(custody.resolve()),
        "freeze_directory": str(freeze.resolve()),
        "counts": dict(Counter(t["state"] for t in tasks.values())),
        "targets": {},
        "auxiliary": aux,
    }
    missing = []
    for identity, (key, initial) in sorted(found.items()):
        dataset, model, seed = identity
        entry = data["selected_checkpoint_targets"][key]
        route = data["routes"][entry["route"]]
        stream, local = streams.get(dataset, (None, False))
        stages = {s: tasks[s + "/" + key] for s in STAGES}
        target = Target(
            key,
            entry,
            route,
            FREEZE,
            stream,
            initial,
            {s: t["inputs"]["scientific_source_sha256"] for s, t in stages.items()},
            {s: t.get("result_artifacts", {}) for s, t in stages.items()},
            sizes,
        )
        flags = {r: int(identity in members[r]) for r in ROLES}
        if flags["diagnosis"]:
            fields(route["phase_devices"], replay="cpu")
        flags.update(
            {
                k: int(t["state"] == "completed")
                for k, t in zip(
                    ("trained", "s0", "pcore"), stages.values(), strict=True
                )
            }
        )
        flags["complete"] = flags["trained"] * flags["s0"] * flags["pcore"]
        cell = cells[dataset, model]
        require(
            flags["trained"] == (seed in cell["trained_seeds"])
            and flags["complete"] == (seed in cell["complete_seeds"]),
            f"record/design discrepancy {identity}",
        )
        cache = private / "targets" / (key + ".json") if private else None
        value, files = inspect_target(
            target,
            stages,
            stores,
            flags,
            local,
            reference.get(dataset),
            cache,
            problems.get(dataset),
        )
        names = {"dataset": dataset, "model": model, "seed": seed}
        row = dict(**names, **value["observation"])
        tables["targets"].append(row)
        tables["epochs"].extend(dict(**names, **r) for r in value["epochs"])
        inventory["targets"][key] = {
            "observation": row,
            "s0_target": initial,
            "files": files,
            "failures": value["failures"],
            "sources": target.sources,
            "parents": {s: t["parents"] for s, t in stages.items()},
        }
        for stage, item, reason in value["failures"]:
            loc = files.get(stage, {}).get(item, {})
            missing.append(
                dict(
                    **names,
                    role=next((r for r in reversed(ROLES) if flags[r]), "inventory"),
                    stage=stage,
                    item=item,
                    reason=reason,
                    expected_key=loc.get("key"),
                    bytes=loc.get("bytes"),
                )
            )
    if private:
        index = {r: [found[k][0] for k in sorted(members[r])] for r in ROLES}
        index.update(
            inventory="inventory.json",
            design=study.spec["id"],
            recovery_arrival_seed=study.spec["recovery"]["arrival_seed"],
            pending=[
                "payload_authentication",
                "live_state_and_random_generators",
                "detached_score_and_continuation",
                "current_numerical_path",
                "ordered_prediction_readback",
            ],
        )
        tables["pairs"] = list(pair_table(study, tables["targets"]))
        save(private / "inventory.json", inventory)
        save(private / "index.json", index)
        write_if_changed(private / "missing.csv", table("missing", missing), True)
        for name, rows in tables.items():
            write_if_changed(output / (name + ".csv"), table(name, rows))
    return inventory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("storage", "custody", "freeze", "sources"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument(
        "--store", dest="extra_stores", type=Path, action="append", default=[]
    )
    parser.add_argument("--design", type=Path, default=Path("design"))
    parser.add_argument("--private", type=Path)
    parser.add_argument("--output", type=Path)
    inventory = report(**vars(parser.parse_args()))
    print("Registry", inventory["counts"])
    for role in ROLES:
        rows = [
            v["observation"]
            for v in inventory["targets"].values()
            if v["observation"][role]
        ]
        print(
            role,
            len(rows),
            "members,",
            sum(r["complete"] for r in rows),
            "complete,",
            sum(r["metric_status"] == "supported" for r in rows),
            "supported,",
            sum(r["accessible"] for r in rows),
            "accessible,",
            sum(r["admitted"] for r in rows),
            "admitted",
        )


if __name__ == "__main__":
    main()
