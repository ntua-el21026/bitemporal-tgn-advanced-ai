"""Public aggregate operands and an offline, recomputed recovery edition."""

import csv
import io
import json
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from .. import analysis
from ..design import read_design, require
from ..journal import atomic
from ..lineage import digest
from ..publication import open_edition
from ..readback import canonical
from . import reduction

FOLDER = Path("results/n04")


def synthesis(study):
    """Keep the original denominators, even when all delayed traces are missing."""

    def rows(name):
        with Path("results", name).open() as f:
            return list(csv.DictReader(f))

    index = analysis.targets(study, rows("n02/targets.csv"), rows("n01/sources.csv"))
    baseline = [index[k] for k in study.roster("baseline")]
    seeds = list(analysis.seed_summaries(study, index))
    edition = open_edition(study)
    primary = [r for r in edition.plan if r["family"] == "original"]
    valid = {r["unit"] for r in primary if r["disposition"] == "valid"}
    require(len(primary) == 1000, "diagnostic trace inventory")
    return {
        "baselines": len(baseline),
        "supported": sum(x["metric_status"] == "supported" for x in baseline),
        "pairs": len(seeds),
        "means": sum(x["mean"] is not None for x in seeds),
        "diagnosis": len(edition.members),
        "accessible": sum(x["accessible"] for x in edition.members),
        "admitted": sum(x["admitted"] for x in edition.members),
        "traces": len(primary),
        "valid": len(valid),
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
            k: v for k, v in raw.items() if k not in ("launch", "timing", "audit_id")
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
            for key in ("counts", "profile", "service_ns"):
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


def _tables(study, rows):
    data = reduction.reduce_attempts(rows, study)
    data["context"] = synthesis(study)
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
        ("profiles", "profiles"),
        ("attempts", "attempts"),
    ):
        if data[key]:
            files[name + ".csv"] = _csv(data[key])
    return data, files


def _write(folder, rows, namespace, producer):
    study = read_design()
    data, files = _tables(study, rows)
    files["operands.json"] = canonical(rows) + b"\n"
    manifest = {
        "namespace": namespace,
        "producer": producer,
        "design": digest(asdict(study)),
        "context": data["context"],
        "inputs": {k: sha256(v).hexdigest() for k, v in files.items()},
    }
    for name, value in files.items():
        atomic(folder / name, value)
    for name in ("F23", "profiles", "attempts"):
        require(
            name + ".csv" in files or not (folder / (name + ".csv")).exists(),
            "use a fresh edition directory",
        )
    atomic(folder / "edition.json", canonical(manifest) + b"\n")
    return data["coverage"]


def design_edition(folder=FOLDER):
    require(not (folder / "edition.json").exists(), "preserve prior edition")
    require(not synthesis(read_design())["admitted"], "pre-observation edition")
    return _write(folder, [], "design", None)


def issue(store, folder):
    from .commands import verify

    require(
        store.branch == "primary" and folder.resolve().is_relative_to(store.root),
        "private primary edition",
    )
    with store.cost("reduction"):
        return _write(
            folder, list(_project(verify(store))), store.namespace, store.version
        )


def open_report(folder=FOLDER, *, development=False):
    """Only the Git edition is public. Recompute all denominators and effects."""
    study = read_design()
    manifest = json.loads((folder / "edition.json").read_bytes())
    namespace = manifest["namespace"]
    require(
        (
            namespace == "development"
            and development
            and not folder.resolve().is_relative_to(Path.cwd())
        )
        or (
            not development
            and namespace in ("design", "production")
            and folder.resolve() == FOLDER.resolve()
        ),
        "report namespace",
    )
    raw = (folder / "operands.json").read_bytes()
    rows = json.loads(raw)
    require(
        manifest["design"] == digest(asdict(study))
        and (namespace != "design" or not rows and manifest["producer"] is None),
        "design binding",
    )
    data, files = _tables(study, rows)
    files["operands.json"] = raw
    require(
        manifest["context"] == data["context"]
        and manifest["inputs"] == {k: sha256(v).hexdigest() for k, v in files.items()}
        and all((folder / k).read_bytes() == v for k, v in files.items()),
        "stale recovery edition",
    )
    data.update(namespace=namespace, folder=str(folder))
    data["seal"] = digest(data)
    return data


def render(view, number=None):
    """Render only panels with eligible evidence and their exact source operands."""
    from ..report import exhibit, withdraw
    from .figures import panels

    require(
        view["seal"] == digest({k: v for k, v in view.items() if k != "seal"}),
        "changed result table",
    )
    folder = Path(view["folder"])
    for identifier in [number] if number else ("F22", "F23", "F24"):
        count = 0
        for name, fig, caption in panels(view, identifier):
            exhibit(fig, folder, name, caption)
            count += 1
        if not count:
            withdraw(folder, identifier)
