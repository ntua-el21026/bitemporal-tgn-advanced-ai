"""Public aggregate operands and an offline, recomputed recovery edition."""

import csv
import io
import json
from dataclasses import asdict
from math import fsum, isclose
from pathlib import Path

from .. import analysis
from ..design import read_design, require
from ..journal import atomic
from ..lineage import digest
from ..plan import plan
from ..publication import (
    execution,
    fingerprints,
    history_files,
    history_rows,
    open_edition,
    reduce_store,
)
from ..readback import canonical
from . import acceptance, reduction

FOLDER = Path("results/n04")


def _support(edition, data):
    """Count complete state observations independently of predictive eligibility."""
    primary = [r for r in edition.plan if r["family"] == "original"]
    swaps = [r for r in edition.plan if r["family"] == "intervention"]
    observed = {}
    totals = dict.fromkeys(
        (
            "nodes",
            "affected",
            "incidence_only",
            "other",
            "eligible",
            "gains",
            "losses",
            "unchanged",
            "tied_changed",
        ),
        0,
    )
    predictive = 0
    for row in primary:
        key = row["unit"]
        if key not in edition.tables:
            continue
        table = edition.tables[key]
        trace, groups = table["trace"], table["groups"]
        require(
            row["verified"] == len(groups) > 0
            and all(0 <= g["affected"] <= g["nodes"] and g["nodes"] > 0 for g in groups)
            and trace["incidence_only"] + trace["other"] == trace["affected"]
            and trace["state"] == trace["affected"] / trace["nodes"]
            and all(trace[k] == sum(g[k] for g in groups) for k in totals),
            "equal-history state and query denominators",
        )
        observed[key] = [(g["group"], g["nodes"]) for g in groups]
        for k in totals:
            totals[k] += trace[k]
        weight = trace["weight"]
        require(
            trace["eligible"] == trace["gains"] + trace["losses"] + trace["unchanged"]
            and 0 <= trace["tied_changed"] <= trace["eligible"]
            and isclose(weight, fsum(g["weight"] for g in groups))
            and (weight > 0) == (trace["eligible"] > 0),
            "matched ranking support",
        )
        if weight:
            require(
                row["disposition"] == "valid"
                and isclose(trace["delta"], trace["D"] - trace["CA"], abs_tol=1e-12)
                and isclose(
                    trace["delta"],
                    fsum(g["delta_sum"] for g in groups) / weight,
                    abs_tol=1e-12,
                )
                and isclose(
                    trace["delta"], trace["gain"] + trace["loss"], abs_tol=1e-12
                ),
                "signed MRR effect",
            )
            predictive += 1
        else:
            require(
                row["disposition"] == "undefined" and trace["delta"] is None,
                "empty ranking denominator",
            )

    pairs = 0
    for key, layout in observed.items():
        independent = key.replace("node-correlated/", "independent/")
        if independent != key and independent in observed:
            require(layout == observed[independent], "matched assignment scope")
            pairs += 1

    searches = {}
    for row in swaps:
        key = row["unit"]
        status = row["disposition"]
        if key in edition.tables:
            extra = edition.tables[key]["extra"]
            decisions = [x["shared"] for x in extra if x["checkpoint"] == "decision"]
            require(
                (status == "absent" and not extra)
                or (status == "valid" and sorted(decisions) == [False, True]),
                "controlled swap searches",
            )
        searches[row["member"].split("/")[0]] = status

    def cells(endpoint):
        return sum(
            r["schedule"] == "original"
            and r["endpoint"] == endpoint
            and r["point"] is not None
            for r in edition.grids
        )

    return {
        "rq1": {
            "planned": len(primary),
            "observed": len(observed),
            "cells": cells("state"),
            "nodes": totals.pop("nodes"),
            "affected": totals.pop("affected"),
            "incidence_only": totals.pop("incidence_only"),
            "other": totals.pop("other"),
        },
        "rq2": {
            "planned": sum("node-correlated/" in r["unit"] for r in primary),
            "matched": pairs,
            "cells": cells("paired_state"),
            "searches": searches,
        },
        "rq3": {
            "observed": predictive,
            "undefined": len(observed) - predictive,
            "cells": cells("delta"),
            **totals,
        },
        "rq4": {
            "planned": len(data["pairs"]),
            "matched": sum(r["eligible"] for r in data["pairs"]),
            "supported": sum(bool(r["support"]) for r in data["summary"]),
            "ratios": sum(r["speedup"] is not None for r in data["summary"]),
        },
    }


def synthesis(study, edition, data):
    """Keep the original denominators, even when all delayed traces are missing."""

    def rows(name):
        return history_rows(edition.history, name)

    index = analysis.targets(study, rows("n02/targets.csv"), rows("n01/sources.csv"))
    baseline = [index[k] for k in study.roster("baseline")]
    seeds = list(analysis.seed_summaries(study, index))
    support = _support(edition, data)
    require(
        support["rq1"]["planned"] == 1000
        and support["rq2"]["planned"] == 500
        and len(support["rq2"]["searches"]) == 2,
        "diagnostic trace inventory",
    )
    return {
        **support,
        "baselines": len(baseline),
        "supported": sum(x["metric_status"] == "supported" for x in baseline),
        "pairs": len(seeds),
        "means": sum(x["mean"] is not None for x in seeds),
        "diagnosis": len(edition.members),
        "accessible": sum(x["accessible"] for x in edition.members),
        "admitted": sum(x["admitted"] for x in edition.members),
        "recovery": [
            r
            for r in edition.members
            if (r["dataset"], r["model"], r["training_seed"])
            in study.roster("recovery")
        ],
        "assessment": edition.namespace == "production"
        and len(edition.tables) == len(edition.plan),
    }


def _project(rows):
    # Drop raw answers, execution identifiers, host details and environment data.
    tokens = {}

    def alias(field, value):
        if value is None:
            return None
        values = tokens.setdefault(field, {})
        return values.setdefault(value, field[0].upper() + str(len(values) + 1))

    for raw in rows:
        row = {
            k: v
            for k, v in raw.items()
            if k
            in (
                "slot",
                "attempt",
                "block_attempt",
                "block_id",
                "stratum",
                "workload",
                "actual_position",
                "attempted_position",
                "service_ns",
                "pool_bytes",
                "profile_of",
                "ticks_per_second",
                "status",
                "reason",
                "eligible",
                "audit",
                "audit_attempted",
                "publication",
                "disposition",
                "started",
                "audit_served",
                "served_exact",
                "verified_exact",
                "checkpoint",
                "block_valid",
                "disturbed",
                "offered",
                "served",
                "verified",
                "counts",
                "installation_ns",
                "audit_ns",
                "profile",
                "semantic",
                "gaps",
                "calendar",
            )
        }
        for field in (
            "stratum",
            "workload",
            "attempt",
            "profile_of",
            "block_id",
            "semantic",
        ):
            if field in row:
                row[field] = alias(
                    "attempt" if field == "profile_of" else field, row[field]
                )
        row["launch"] = {"elapsed_ns": (raw.get("launch") or {}).get("elapsed_ns")}
        if not raw["eligible"]:
            for key in ("counts", "profile", "service_ns", "checkpoint"):
                row.pop(key, None)
        else:
            row["timing"] = {
                k: v
                for k, v in raw.get("timing", {}).items()
                if k.endswith(("_ns", "_bytes"))
            }
        yield row


def _csv(rows):
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(
            {
                k: json.dumps(v, sort_keys=True, separators=(",", ":"))
                if isinstance(v, (dict, list))
                else v
                for k, v in row.items()
            }
        )
    return stream.getvalue().encode()


def _tables(study, rows, edition):
    if edition.namespace == "production":
        require(
            all(not r["eligible"] or r.get("publication") == "accepted" for r in rows),
            "uncommitted production evidence",
        )
    data = reduction.reduce_attempts(rows, study)
    data["context"] = synthesis(study, edition, data)
    files = {
        "schedules.csv": _csv(study.recovery),
        "coverage.csv": _csv(
            [{"role": role, **r} for role, r in data["coverage"].items()]
        ),
        "slots.csv": _csv(data["slots"]),
        "summary.csv": _csv(data["summary"]),
        "F22.csv": _csv(data["pairs"]),
        "F24.csv": _csv(data["schedules"]),
    }
    for key, name in (
        ("resources", "F23"),
        ("checkpoints", "checkpoints"),
        ("profiles", "profiles"),
        ("attempts", "attempts"),
    ):
        if data[key]:
            files[name + ".csv"] = _csv(data[key])
    return data, files


def _write(folder, rows, edition, producer, assessment=None, publication=None):
    study = read_design()
    data, files = _tables(study, rows, edition)
    files["operands.json"] = canonical(rows) + b"\n"
    manifest = {
        "schema": "aai-edition-v1",
        "namespace": edition.namespace,
        "predecessor": edition.identity,
        "assessment": assessment,
        "producer": producer,
        "design": digest(asdict(study)),
        "context": data["context"],
        "inputs": fingerprints(files),
    }
    if edition.execution:
        manifest["execution"] = edition.execution
    if publication is not None:
        manifest["publication"] = publication
    for name, value in files.items():
        atomic(folder / name, value)
    for name in ("F23", "profiles", "attempts", "checkpoints"):
        require(
            name + ".csv" in files or not (folder / (name + ".csv")).exists(),
            "use a fresh edition directory",
        )
    atomic(folder / "edition.json", canonical(manifest) + b"\n")
    return data["coverage"], manifest


def design_edition(folder=FOLDER):
    require(not (folder / "edition.json").exists(), "preserve prior edition")
    edition = open_edition(read_design())
    require(edition.namespace == "design", "pre-observation edition")
    return _write(folder, [], edition, None)[0]


def issue(store, folder):
    from .commands import verify

    require(
        store.branch == "primary" and folder.resolve().is_relative_to(store.root),
        "private primary edition",
    )
    require(not (folder / "edition.json").exists(), "preserve prior edition")
    with store.writer("report"), store.cost("reduction"):
        study = read_design()
        predecessor = folder / "n03"
        seal = None
        if store.namespace == "production":
            assessment = store.get("assessment")
            source = store.base / "assessment-tables"
            expected = assessment["edition"]
            require(
                assessment["status"]["withheld"] == 0
                and assessment["status"]["verified"] == len(plan(study))
                and expected["history"] == fingerprints(history_files(store.root)),
                "stale or incomplete assessment",
            )
            edition = open_edition(study, source, expected=expected)
            require(
                edition.execution == execution(store.root)
                and len(edition.plan) == len(edition.tables)
                and assessment["controls"]
                == {
                    k: t["seal"]
                    for k, t in edition.tables.items()
                    if t["family"] == "controls"
                },
                "assessment lineage",
            )
            for name in ("edition.json", "members.csv", "plan.csv", "estimates.json"):
                atomic(predecessor / name, (source / name).read_bytes())
            for name, value in edition.history.items():
                atomic(predecessor / "history" / name, value)
            del edition
            edition = open_edition(study, predecessor, expected=expected)
            seal = digest(assessment)
        else:
            reduce_store(
                study, plan(study), store.root, True, predecessor, observed_only=True
            )
            edition = open_edition(study, predecessor, development=True)
        bound = (
            store.namespace == "production"
            or (store.root / "fleet/control.sqlite").is_file()
        )
        cut = acceptance.report_cut(store) if bound else None
        rows = list(_project(verify(store)))
        require(
            cut is None or cut == acceptance.report_cut(store),
            "concurrent recovery publication",
        )
        coverage, manifest = _write(folder, rows, edition, store.version, seal, cut)
        require(
            store.once("reports/" + digest(manifest), lambda: manifest) == manifest,
            "signed report generation",
        )
        return coverage


def open_report(folder=FOLDER, *, development=False, store=None):
    """Recompute all denominators and effects from one immutable edition."""
    study = read_design()
    manifest = json.loads((folder / "edition.json").read_bytes())
    namespace = manifest["namespace"]
    public = folder.resolve() == FOLDER.resolve()
    if public:
        require(
            not development and namespace in ("design", "production") and store is None,
            "report namespace",
        )
        edition = open_edition(study)
    else:
        require(not folder.resolve().is_relative_to(Path.cwd()), "private report")
        expected = None
        require(
            namespace == ("development" if development else "production"),
            "report namespace",
        )
        if not development or "publication" in manifest:
            require(
                store is not None
                and store.branch == "primary"
                and namespace == store.namespace
                and folder.resolve().is_relative_to(store.root)
                and store.version == manifest["producer"]
                and store.get("reports/" + digest(manifest)) == manifest
                and acceptance.report_cut(store) == manifest["publication"],
                "private report authority",
            )
        if not development:
            assessment = store.get("assessment")
            require(digest(assessment) == manifest["assessment"], "assessment changed")
            expected = assessment["edition"]
        edition = open_edition(
            study, folder / "n03", development=development, expected=expected
        )
    require(
        manifest["schema"] == "aai-edition-v1"
        and manifest["predecessor"] == edition.identity
        and manifest.get("execution") == (edition.execution or None)
        and namespace == edition.namespace
        and (namespace == "production") == bool(manifest["assessment"]),
        "stale or unrelated diagnostic predecessor",
    )
    raw = (folder / "operands.json").read_bytes()
    rows = json.loads(raw)
    if namespace == "production":
        require(manifest.get("publication"), "missing publication ledger commitment")
        if not public:
            require(edition.execution == execution(store.root), "execution provenance")
    require(
        manifest["design"] == digest(asdict(study))
        and (namespace != "design" or not rows and manifest["producer"] is None),
        "design binding",
    )
    data, files = _tables(study, rows, edition)
    files["operands.json"] = raw
    require(
        manifest["context"] == data["context"]
        and manifest["inputs"] == fingerprints(files)
        and all((folder / k).read_bytes() == v for k, v in files.items()),
        "stale recovery edition",
    )
    if edition.execution:
        data["execution"] = edition.execution
    data.update(namespace=namespace, folder=str(folder))
    data["seal"] = digest(data)
    return data


def render(view, number=None):
    """Render only panels with eligible evidence and their exact source operands."""
    from ..report import execution_note, exhibit, withdraw
    from .figures import panels

    require(
        view["seal"] == digest({k: v for k, v in view.items() if k != "seal"}),
        "changed result table",
    )
    if number in (None, "F22") and view.get("execution"):
        execution_note()
    folder = Path(view["folder"])
    for identifier in [number] if number else ("F22", "F23", "F24"):
        current = set()
        for name, fig, caption in panels(view, identifier):
            exhibit(fig, folder, name, caption)
            current.add(name)
        previous = {identifier} | {
            p.stem
            for p in folder.glob(identifier + "-*.svg")
            if p.stem.removeprefix(identifier + "-").isdigit()
        }
        for name in previous - current:
            withdraw(folder, name)
