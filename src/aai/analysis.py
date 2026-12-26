"""Reconcile released observations against the design and compute display operands."""

import itertools
import math
from collections import Counter
from fractions import Fraction
from statistics import fmean

from .design import NAMES, Study, require


def source_checks(study: Study, sources, splits, ties):
    streams = study.spec["streams"]
    for row in sources:
        name = row["dataset"]
        require(name in NAMES and row["variant"] == f"{name}-pcore-full-v1", name)
        n = int(row["events"])
        require(
            n
            == sum(int(row[k]) for k in ("train", "validation", "test"))
            == int(row["raw"]) - int(row["excluded"])
            and n > 0,
            (name, "partition"),
        )
        require(
            0 <= int(row["repeats"]) < n
            and 0
            < int(row["top_events"])
            <= int(row["source_exposures"])
            == n * (2 if name == "highschool2013" else 1),
            (name, "exposures"),
        )
        if name in streams:
            require(
                all(
                    int(row[k]) == streams[name][k]
                    for k in (
                        "train",
                        "validation",
                        "test",
                        "test_groups",
                        "ticks_per_second",
                    )
                )
                and int(row["destinations"])
                == {"collegemsg": 1899, "mooc": 97, "wikipedia": 1000}[name],
                (name, "registered stream"),
            )
        if splits:
            parts = [s for s in splits if s["dataset"] == name]
            require(
                [s["split"] for s in parts] == ["train", "validation", "test"]
                and all(
                    s["events"] == row[s["split"]]
                    and int(s["start_tick"]) <= int(s["end_tick"])
                    for s in parts
                )
                and all(
                    int(a["end_tick"]) < int(b["start_tick"])
                    for a, b in itertools.pairwise(parts)
                )
                and sum(int(s["groups"]) for s in parts) == int(row["groups"]),
                (name, "split endpoints"),
            )
        if ties:
            sizes = {
                int(t["size"]): int(t["groups"]) for t in ties if t["dataset"] == name
            }
            require(
                sum(sizes.values()) == int(row["groups"])
                and sum(k * v for k, v in sizes.items()) == n
                and n - sizes.get(1, 0) == int(row["tied_events"])
                and max(sizes) == int(row["max_group"]),
                (name, "tie histogram"),
            )


def calibration_checks(study: Study, calibration, panels, schedules):
    for row in calibration:
        stream = study.spec["streams"][row["dataset"]]
        for level in ("lower", "higher"):
            require(
                Fraction(row["p_" + level]) == Fraction(*stream[level]["p"])
                and int(row["d_" + level]) == stream[level]["d"],
                level,
            )
        require(
            int(row["L"]) == stream["L"] and int(row["t0"]) == stream["t0"], "window"
        )
    panels_seen = {}
    for row in panels:
        size, share = int(row["n"]), float(row["max_actor_share"])
        peak = round(size * share)
        panel = row["dataset"], row["panel"]
        identity = row["group_offset"], size, peak
        require(
            0 < peak <= size
            and peak / size == share
            and panels_seen.setdefault(panel, identity) == identity,
            "all-event panel source concentration",
        )
        require(
            row["dataset"] in study.spec["streams"]
            and row["seed"] == "7611"
            and row["family"] + "/" + row["severity"]
            in study.spec["diagnosis"]["regimes"]
            and row["panel"] in ("start", "middle", "end")
            and 0 <= int(row["delayed"]) <= int(row["n"])
            and int(row["inversions"]) >= 0,
            "panel",
        )
    for row in schedules:
        stream = study.spec["streams"][row["dataset"]]
        require(
            all(
                int(row[k]) == stream[k]
                for k in (
                    "primary_cap",
                    "through_event",
                    "original_groups",
                    "offered_queries",
                )
            ),
            "primary calendar",
        )
        if row["dataset"] == "collegemsg":
            ext = study.spec["diagnosis"]["extension"]
            require(
                int(row["extension_groups"]) == ext["union_groups"]
                and int(row["extension_queries"]) == ext["union_queries"],
                "extension",
            )


def verify_mrr(row, expected=None):
    """The producer recorded one weight per eligible query or half per orientation."""
    q, n = int(row["queries"]), int(row["eligible"])
    total, den, x = (float(row[k]) for k in ("weighted_sum", "denominator", "mrr"))
    w = 0.5 if row["dataset"] == "highschool2013" else 1
    require(
        0 < n <= q
        and n + int(row["no_valid_negatives"]) == q
        and (expected is None or q * w == expected)
        and n * w == den
        and 0 < x <= 1
        and total / den == x,
        "P-core weighted support",
    )


def targets(study: Study, rows, sources):
    """A missing file is handled by the caller. A partial roster cannot stand in for the index."""
    by_key = {(r["dataset"], r["model"], int(r["seed"])): r for r in rows}
    require(
        len(by_key) == len(rows) and set(by_key) == set(study.roster("eligible")),
        "eligible roster",
    )
    roles = {
        role: set(study.roster(role)) for role in ("baseline", "diagnosis", "recovery")
    }
    tests = {r["dataset"]: int(r["test"]) for r in sources}
    cells = {(c["dataset"], c["model"]): c for c in study.cells}
    for key, r in by_key.items():
        name, model, seed = key
        cell = cells[name, model]
        local = [k for k in r if k.endswith("_local")]
        require(
            set(local)
            == {
                "source_local",
                "training_local",
                "weights_local",
                "s0_local",
                "snapshot_local",
                "pcore_local",
                "rows_local",
            },
            "access columns",
        )
        for flag in [
            *roles,
            "complete",
            "trained",
            "s0",
            "pcore",
            "accessible",
            "admitted",
            *local,
        ]:
            require(r[flag] in ("0", "1"), (key, flag))
            r[flag] = int(r[flag])
        require(
            all(r[k] == (key in group) for k, group in roles.items())
            and r["trained"] == (seed in cell["trained_seeds"])
            and r["complete"] == (seed in cell["complete_seeds"])
            and r["complete"] == min(r[k] for k in ("trained", "s0", "pcore")),
            (key, "intersection"),
        )
        status = r["metric_status"]
        if r["selected_epoch"]:
            require(
                r["trained"]
                and 1 <= int(r["selected_epoch"]) <= 10
                and 0 < float(r["validation_mrr"]) <= 1
                and 0 < float(r["validation_denominator"]) < math.inf,
                (key, "selected epoch"),
            )
        if status == "supported":
            require(
                r["baseline"] and r["complete"] and r["selected_epoch"],
                (key, "metric linkage"),
            )
            verify_mrr(r, tests.get(name))
        else:
            require(
                status
                in (
                    "inventory_only",
                    "not_completed",
                    "missing",
                    "invalid",
                    "undefined",
                )
                and not r["mrr"],
                (key, "unsupported scalar"),
            )
        require(
            r["input_status"]
            in {"live_checks_pending", "missing", "invalid", "not_completed"}
            and r["accessible"] == (r["input_status"] == "live_checks_pending")
            and (not r["accessible"] or (r["complete"] and all(r[k] for k in local))),
            (key, "file set"),
        )
        require(not r["admitted"], "retrospective record cannot admit a predictor")
    return by_key


def seed_summaries(study: Study, index):
    """Equal seed weights. Never take a mean over a surviving subset."""
    for cell in study.cells:
        if cell["baseline_status"] != "included":
            continue
        d, m = cell["dataset"], cell["model"]
        group = [index[d, m, s] for s in study.spec["cohort"]["training_seeds"]]
        values = [
            float(r["mrr"]) if r["metric_status"] == "supported" else None
            for r in group
        ]
        n = sum(x is not None for x in values)
        if n == len(values):
            require(
                len({(r["queries"], r["eligible"], r["denominator"]) for r in group})
                == 1,
                (d, m, "incompatible seed support"),
            )
        yield {
            "dataset": d,
            "model": m,
            "n": n,
            "seeds": values,
            "mean": fmean(values) if n == len(values) else None,
        }


def selection_checks(rows, index, *, splits=None, recipes=None):
    """Check all published histories. The split and recipe fix the absolute step scale."""
    require((splits is None) == (recipes is None), "incomplete step evidence")
    if splits is not None:
        parts = {(r["dataset"], r["split"]): r for r in splits}
        routes = {(r["dataset"], r["model"]): r for r in recipes}
        require(
            len(parts) == len(splits) and len(routes) == len(recipes),
            "selection metadata",
        )

    by_key = {}
    for row in rows:
        key = row["dataset"], row["model"], int(row["seed"])
        den = float(row["denominator"])
        require(
            key in index
            and 0 < den < math.inf
            and (den * (2 if key[0] == "highschool2013" else 1)).is_integer()
            and 0 < float(row["mrr"]) <= 1
            and math.isclose(
                float(row["weighted_sum"]) / den, float(row["mrr"]), rel_tol=1e-14
            )
            and str(row["selected"]) in ("0", "1"),
            (key, "validation MRR"),
        )
        by_key.setdefault(key, []).append(row)
    require(
        set(by_key) == {k for k, r in index.items() if r.get("selected_epoch")},
        "recorded checkpoint histories",
    )
    strides = {}
    for key, epochs in by_key.items():
        d, m, _ = key
        r = index[key]
        steps = strides.setdefault((d, m), int(epochs[0]["step"]))
        if splits is not None:
            prefix = int(routes[d, m]["pca_groups"])
            groups = int(parts[d, "train"]["groups"]) - prefix
            require(
                (prefix > 0 if (d, m) == ("wikipedia", "M0") else prefix == 0)
                and groups > 0
                and steps == (groups + 3) // 4
                and float(r["validation_denominator"])
                <= int(parts[d, "validation"]["events"]),
                (key, "recorded checkpoint support"),
            )
        # Patience one fixes the first stopping epoch, even if a later score
        # would exceed every earlier value. A tie ends the sequence too.
        scores = [float(e["mrr"]) for e in epochs]
        winner = next(
            (i for i, (a, b) in enumerate(itertools.pairwise(scores), 1) if b <= a),
            len(scores),
        )
        require(
            1 <= winner <= 10
            and len(epochs) == min(winner + 1, 10)
            and steps > 0
            and all(
                int(e["epoch"]) == i
                and int(e["step"]) == i * steps
                and int(e["selected"]) == (i == winner)
                and float(e["denominator"]) == float(r["validation_denominator"])
                for i, e in enumerate(epochs, 1)
            )
            and winner == int(r["selected_epoch"])
            and scores[winner - 1] == float(r["validation_mrr"]),
            (key, "recorded checkpoint"),
        )
    return by_key


def coverage(group):
    counts = Counter(r["metric_status"] for r in group)
    return (
        len(group),
        sum(r["complete"] for r in group),
        counts["supported"],
        sum(r["accessible"] for r in group),
        sum(r["admitted"] for r in group),
    )


def check_native(rows):
    """Check that the offline edition preserves separate native protocol units."""
    bench = {"benchtemp-batch-mean-ap", "benchtemp-batch-mean-roc-auc"}
    expected = {
        "benchtemp-tgn-mooc": bench,
        "benchtemp-tgn-wikipedia": bench,
        "wiki-v2-tgn": {"tgb-evaluator-mrr"},
        "wiki-v2-dygformer": set(),
    }
    for track in {r["track"] for r in rows}:
        group = [r for r in rows if r["track"] == track]
        require(
            track in expected and len({r["status"] for r in group}) == 1, "native track"
        )
        if group[0]["status"] != "completed":
            require(
                len(group) == 1
                and group[0]["status"] in {"missing", "pending", "invalid"}
                and not group[0]["value"]
                and not group[0]["metric"],
                "unfinished native result",
            )
            continue
        require(
            {r["metric"] for r in group} == expected[track]
            and len(
                {
                    (r["queries"], r["seed"], r["best_epoch"], r["pending_epoch"])
                    for r in group
                }
            )
            == 1
            and all(0 <= float(r["value"]) <= 1 for r in group),
            "native metrics",
        )
        r = group[0]
        require(
            int(r["queries"]) > 0
            and int(r["best_epoch"]) >= 0
            and (
                r["seed"] == "0" and int(r["pending_epoch"]) >= int(r["best_epoch"])
                if track.startswith("benchtemp")
                else r["seed"] == "1" and not r["pending_epoch"]
            ),
            "native support",
        )
