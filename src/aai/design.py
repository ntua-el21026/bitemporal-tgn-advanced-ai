"""Read the issued AAI-A-1.0 rows without resampling or running a predictor."""

import csv
import json
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction
from itertools import product
from pathlib import Path

NAMES = {
    "collegemsg": "CollegeMsg",
    "mooc": "MOOC",
    "wikipedia": "Wikipedia",
    "googlelocal": "GoogleLocal",
    "highschool2013": "HighSchool2013",
    "email-eu": "Email-EU",
}


def require(condition, detail):
    if not condition:
        raise ValueError(f"Incompatible evidence: {detail}")


def records(path: Path, columns: str) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        require(reader.fieldnames == columns.split(), f"{path.name} columns")
        rows = list(reader)
        require(
            all(None not in row and None not in row.values() for row in rows), path.name
        )
        return rows


@dataclass(frozen=True)
class Study:
    spec: dict
    cells: list[dict]
    primary: list[dict]
    extension: list[dict]
    recovery: list[dict]

    def roster(self, role: str):
        """Return design identities only, never an assertion of access or admission."""
        if role not in ("eligible", "baseline", "diagnosis", "recovery"):
            raise ValueError(role)
        seeds = self.spec["cohort"]["training_seeds"]
        if role == "recovery":
            seeds = [self.spec["recovery"]["training_seed"]]

        def included(cell):
            if role == "eligible":
                return not cell["baseline_status"].startswith("excluded")
            if role == "baseline":
                return cell["baseline_status"] == "included"
            return cell[role]

        return [
            (c["dataset"], c["model"], seed)
            for c in self.cells
            if included(c)
            for seed in seeds
        ]

    def workloads(self):
        plan = self.spec["diagnosis"]
        for ds, stream in self.spec["streams"].items():
            members = [r for r in self.roster("diagnosis") if r[0] == ds]
            groups = [r for r in self.primary if r["dataset"] == ds]
            queries = sum(row["queries"] for row in groups)
            mappings = len(plan["arrival_seeds"]) * len(plan["regimes"])
            yield {
                "dataset": ds,
                "groups": len(groups),
                "queries": queries,
                "cap": stream["primary_cap"],
                "through": groups[-1]["through_event"],
                "histories": groups[-1]["through_event"] - groups[-1]["contacts"],
                "mappings": mappings,
                "cells": len({r[1] for r in members}) * len(plan["regimes"]),
                "predictors": len(members),
                "traces": len(members) * mappings,
                "offered": len(members) * mappings * queries,
            }


def read_design(root: Path = Path("design")) -> Study:
    spec = json.loads((root / "part-a.json").read_text(encoding="utf-8"))
    require(
        spec["id"] == "AAI-A-1.0" and spec["cohort"]["new_training"] is False, "version"
    )
    cells = records(
        root / "cohort.csv",
        "dataset model baseline_status trained_seeds complete_seeds diagnosis recovery",
    )
    primary = records(
        root / "primary.csv",
        "dataset request_index group_index through_event contacts queries",
    )
    extension = records(
        root / "college-extension.csv",
        "group_index stratum role window inclusion_probability queries",
    )
    recovery = records(
        root / "recovery.csv",
        "schedule dataset model intensity spacing quarter_units delay_ticks horizon_events "
        "groups queries positions order_1 order_2 order_3 order_4 order_5",
    )
    for rows, fields in [
        (primary, "request_index group_index through_event contacts queries"),
        (extension, "group_index stratum queries"),
        (recovery, "quarter_units delay_ticks horizon_events groups queries positions"),
    ]:
        for row in rows:
            for field in fields.split():
                row[field] = int(row[field])
    study = Study(spec, cells, primary, extension, recovery)
    _check_cells(study)
    _check_calendars(study)
    return study


def _check_cells(study):
    cohort = study.spec["cohort"]
    seeds = cohort["training_seeds"]
    require(seeds == list(range(27611, 27616)), "training seeds")
    require(list(cohort["models"]) == [f"M{i}" for i in range(6)], "model set")
    expected = Counter(product(NAMES, cohort["models"]))
    require(
        Counter((c["dataset"], c["model"]) for c in study.cells) == expected, "grid"
    )
    for c in study.cells:
        ds, model = c["dataset"], c["model"]
        for flag in ("diagnosis", "recovery"):
            require(c[flag] in {"0", "1"}, flag)
            c[flag] = bool(int(c[flag]))
        for field in ("trained_seeds", "complete_seeds"):
            c[field] = [int(x) for x in c[field].split()]
            require(sorted(set(c[field])) == c[field], field)
        applicable = {
            "collegemsg": {"M1", "M3", "M4", "M5"},
            "mooc": {"M1", "M2", "M3"},
            "wikipedia": {"M1", "M2", "M3"},
        }
        require(
            c["diagnosis"] == (model in applicable.get(ds, set()))
            and c["recovery"]
            == ((ds, model) in {("collegemsg", "M1"), ("mooc", "M2")}),
            (ds, model, "prescribed subcohorts"),
        )
        complete, trained = c["complete_seeds"], c["trained_seeds"]
        require(set(complete) <= set(trained) <= set(seeds), "nested seeds")
        status = "included" if complete == seeds else "incomplete"
        if model == "M2" and ds not in {"mooc", "wikipedia"}:
            status = "excluded_capacity" if ds == "googlelocal" else "excluded_roles"
            require(not trained, "excluded training")
        require(
            c["baseline_status"] == status
            and (
                not c["diagnosis"]
                or status == "included"
                and ds in study.spec["streams"]
            )
            and (not c["recovery"] or c["diagnosis"]),
            (ds, model),
        )
    counts = {
        "model_dataset_cells": len(study.cells),
        "eligible_pairs": len(study.roster("eligible")) // len(seeds),
        "complete_targets": sum(len(c["complete_seeds"]) for c in study.cells),
        "complete_pairs": len(study.roster("baseline")) // len(seeds),
        "baseline_predictors": len(study.roster("baseline")),
        "diagnostic_pairs": len(study.roster("diagnosis")) // len(seeds),
        "diagnostic_predictors": len(study.roster("diagnosis")),
    }
    require(counts == cohort["inventory"], "enrollment totals")


def _check_calendars(study):
    plan = study.spec["diagnosis"]
    require(
        plan["arrival_seeds"] == list(range(7611, 7616))
        and plan["regimes"]
        == [
            a + "/" + b
            for a, b in product(("independent", "node-correlated"), ("lower", "higher"))
        ]
        and plan["baseline_controls"] == ["no_delay", "tie_only"]
        and plan["tie_seed"] == 7611,
        "assignment families and controls",
    )
    streams = study.spec["streams"]
    require(
        {row["dataset"] for row in study.primary} == set(streams), "request streams"
    )
    for ds, stream in streams.items():
        rows = [r for r in study.primary if r["dataset"] == ds]
        previous, through = -1, 0
        for index, row in enumerate(rows):
            require(
                index == row["request_index"]
                and previous < row["group_index"] < stream["test_groups"]
                and row["through_event"] - through
                >= row["contacts"]
                == row["queries"]
                > 0,
                (ds, index),
            )
            previous, through = row["group_index"], row["through_event"]
        require(
            through
            == stream["through_event"]
            <= stream["primary_cap"]
            == (stream["test"] + 1) // 2
            and len(rows) == stream["original_groups"]
            and sum(r["queries"] for r in rows) == stream["offered_queries"],
            (ds, "horizon"),
        )
    totals = Counter()
    for row in study.workloads():
        totals.update({k: row[k] for k in ("mappings", "cells", "traces", "offered")})
    require(
        totals
        == {
            "mappings": plan["unique_primary_mappings"],
            "cells": plan["primary_cells"],
            "traces": plan["primary_conditions"],
            "offered": plan["primary_offered_queries"],
        },
        "primary work",
    )

    ext = plan["extension"]
    original = {
        r["group_index"]: r["queries"]
        for r in study.primary
        if r["dataset"] == ext["dataset"]
    }
    n = ext["frame_groups"]
    certain = set(original) | {n - 1}
    residual = ext["residual_per_stratum"]
    take = ext["draw_per_stratum"]
    require(
        n == streams[ext["dataset"]]["test_groups"]
        and len(certain) == ext["certainty"]
        and residual
        == [
            sum(i not in certain for i in range(h * n // 8, (h + 1) * n // 8))
            for h in range(8)
        ],
        "certainty frame",
    )
    sampled, windows = Counter(), Counter()
    seen, overlap = set(), []
    for row in study.extension:
        i, h = row["group_index"], row["stratum"]
        require(
            0 <= h < 8
            and h * n // 8 <= i < (h + 1) * n // 8
            and i not in seen
            and row["queries"] > 0,
            ("extension", i),
        )
        seen.add(i)
        role, prob = row["role"], row["inclusion_probability"]
        if i in certain:
            require(
                role == ("original" if i in original else "terminal")
                and prob == "1"
                and (i not in original or original[i] == row["queries"]),
                i,
            )
        elif role == "sample":
            require(Fraction(prob) == Fraction(take, residual[h]), ("inclusion", i))
            sampled[h] += 1
            if row["window"]:
                overlap.append(i)
        else:
            require(role == "window_only" and not prob and row["window"], i)
        if row["window"]:
            windows[row["window"]] += 1
    require(
        certain <= seen
        and sorted(seen) == [r["group_index"] for r in study.extension]
        and sampled == dict.fromkeys(range(8), take)
        and overlap == [2211]
        and windows
        == dict.fromkeys(
            ["1_center", "2_center", "1_busy", "2_busy"], ext["window_width"]
        )
        and len(seen) - len(original) == ext["isolated_children_per_parent"]
        and len(seen)
        == ext["union_groups"]
        == len(certain) + sum(sampled.values()) + ext["window_only"]
        and sum(r["queries"] for r in study.extension) == ext["union_queries"],
        "extension union",
    )

    recovery = study.spec["recovery"]
    require(
        recovery["training_seed"] == 27611
        and recovery["arrival_seed"] == 7611
        and recovery["family"] == "node-correlated",
        "recovery assignment",
    )
    expected = Counter(
        product(
            [(d, m) for d, m, _ in study.roster("recovery")],
            ["lower", "higher"],
            recovery["spacing_quarter_units"],
        )
    )
    require(
        Counter(
            ((r["dataset"], r["model"]), r["intensity"], r["quarter_units"])
            for r in study.recovery
        )
        == expected,
        "recovery cases",
    )
    for index, row in enumerate(study.recovery, 1):
        orders = [row[f"order_{i + 1}"] for i in range(recovery["repetitions"])]
        require(
            row["schedule"] == f"R{index:02}"
            and row["delay_ticks"] == streams[row["dataset"]][row["intensity"]]["d"]
            and row["spacing"] == {16: "4d", 4: "d"}[row["quarter_units"]]
            and row["positions"]
            == row["queries"] * (97 if row["dataset"] == "mooc" else 101)
            and all(
                sorted(p) == sorted(recovery["policies"])
                for p in [*orders, *zip(*orders[:4])]
            ),
            row["schedule"],
        )
