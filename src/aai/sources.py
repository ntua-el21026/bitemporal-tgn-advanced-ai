"""Read-only retrospective projections for N01.

The methods follow M. A. Peppas, Part A v1.3, the production freeze and
the reviewed N01 data contract. The original freeze is the authority for
source receipts and historical validation observations. AAI-A-1.0 specifies
which rows to compare. No assignment, replay or release is performed here.
"""

import argparse
import csv
import io
import json
import sqlite3
from array import array
from bisect import bisect_left, bisect_right
from collections import Counter
from collections.abc import Sequence
from contextlib import closing
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
from itertools import accumulate, pairwise
from pathlib import Path
from statistics import median_low
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

# Part A v1.3 parent and frame commitments. Neither contains a local locator.
FREEZE = "5619c202d0dd6fa4cee2b08c160f2cd4bcffdef7f738b5d146616cd14420bc39"
FRAMES = {
    "collegemsg": "9ce76726f0674f2978549f4bef54b0ac68a49d40fa97ed699bb44071e6f89133",
    "mooc": "b0ded4ed4d1db7d4a388ae8b421493b80d309c8cccf25684e620be8d52d9f541",
    "wikipedia": "6c8b79d9c76ae24e084b19e8c59127e39fd4025b7094ec1caa2b9d25f8fc7c61",
}
SPLITS = ("train", "validation", "test")
SEED = 7611


def _check(valid: bool, message: str) -> None:
    if not valid:
        raise ValueError(message)


def _pinned(path: Path, expected: str) -> dict:
    data = path.read_bytes()
    _check(sha256(data).hexdigest() == expected, f"Changed record: {path.name}")
    return json.loads(data)


def _digest(obj) -> str:
    raw = json.dumps(obj, separators=(",", ":"), sort_keys=True, allow_nan=False)
    return sha256(raw.encode()).hexdigest()


def calibration(ticks: Sequence[int], counts: Sequence[int]) -> dict:
    """Derive exact probability fractions and integer tick parameters from training."""
    n = len(ticks)
    _check(n == len(counts) and n >= 33, "Need at least 33 complete training groups")
    _check(
        all(type(t) is int for t in ticks)
        and all(type(m) is int and m > 0 for m in counts)
        and all(a < b for a, b in pairwise(ticks)),
        "Expected integer ticks in strictly increasing order and positive integer counts",
    )
    starts = sorted({i * (n - 33) // 256 for i in range(257)})
    m = median_low(sum(counts[i : i + 16]) for i in starts)
    low, high, width = (
        median_low(ticks[i + offset] - ticks[i] for i in starts)
        for offset in (2, 8, 32)
    )
    return {
        "train_groups": n,
        "starts": len(starts),
        "m": m,
        "p_lower": min(Fraction(2, m), Fraction(1, 4)),
        "p_higher": min(Fraction(5, m), Fraction(1, 2)),
        "d_lower": low,
        "d_higher": high,
        "L": width,
        "t0": ticks[0],
    }


def panel_offsets(groups: int) -> tuple[int, int, int]:
    _check(type(groups) is int and groups >= 48, "Need three disjoint 16-group panels")
    return 0, (groups - 16) // 2, groups - 16


def _panel_actor_share(members):
    """Part A v1.3 counts source occurrences in the entire directed panel."""
    counts = Counter(src for _, src, _, _ in members)
    return max(counts.values()) / len(members)


def _panels(dataset, historical, params, counts, members):
    """Match the four historical observations per panel without regenerating marks."""
    design = historical["training_design"]
    _check(
        (
            design["distinct_ticks"],
            design["sampled_spans"],
            design["median_contacts_per_block"],
        )
        == (params["train_groups"], params["starts"], params["m"])
        and design["median_spans_ticks"]
        == [params["d_lower"], params["d_higher"], params["L"]],
        "Training calibration summary disagrees with prepared groups",
    )
    for level in ("lower", "higher"):
        p = params[f"p_{level}"]
        _check(
            historical["parameters"][level]
            == {
                "p": float(p),
                "exact_p": [p.numerator, p.denominator],
                "d": params[f"d_{level}"],
                "L": params["L"],
                "t0": params["t0"],
            },
            "Frozen delay parameters disagree with training",
        )
    offsets = panel_offsets(len(counts))
    positions = dict(zip(offsets, ("start", "middle", "end"), strict=True))
    pending = {
        (o, f, s)
        for o in offsets
        for f in ("independent", "correlated")
        for s in ("lower", "higher")
    }
    rows = []
    for r in historical["validation_panels"]:
        offset, family, level = r["group_offset"], r["family"], r["severity"]
        key = offset, family, level
        _check(key in pending and r["seed"] == SEED, "Unexpected calibration panel")
        pending.remove(key)
        subset = counts[offset : offset + 16]
        _check(
            r["membership"] == _digest(members[offset])
            and r["n"] == sum(subset)
            and r["max_actor_share"] == _panel_actor_share(members[offset])
            and r["max_tie_group"] == max(subset)
            and r["distinct_timestamps"] == 16,
            "Historical calibration panel membership mismatch",
        )
        q = r["delay_quantiles_ticks"]
        rows.append(
            {
                "dataset": dataset,
                "panel": positions[offset],
                "group_offset": offset,
                "seed": r["seed"],
                "family": "node-correlated" if family == "correlated" else family,
                "severity": level,
                "n": r["n"],
                "delayed": r["delayed"],
                "late_arrivals": r["late_arrivals"],
                "inversions": r["inversions_including_tie_permutations"],
                "mean_displacement": r["mean_absolute_rank_displacement"],
                "max_displacement": r["max_rank_displacement"],
                "q50": q["0.5"],
                "q95": q["0.95"],
                "max_delay": q["1.0"],
                "max_tie_group": r["max_tie_group"],
                "max_actor_share": r["max_actor_share"],
            }
        )
    _check(not pending, "Incomplete calibration annex")
    return rows


def _boundaries(dataset, ticks, counts, n):
    """Return exclusive ends in group units without cutting ties."""
    if dataset == "highschool2013":
        paris = ZoneInfo("Europe/Paris")
        dates = [datetime.fromtimestamp(t, paris).date() for t in ticks]
        days = sorted(set(dates))
        _check(len(days) == 5, "Expected five recording days")
        return bisect_left(dates, days[3]), bisect_left(dates, days[4])
    train = validation = total = 0
    for i, size in enumerate(counts, 1):
        total += size
        if total * 100 <= n * 70:
            train = i
        if total * 100 <= n * 85:
            validation = i
        else:
            break
    return train, validation


def _physical(db, m, watch):
    """Single ordered scan. Retain group sizes, exposure counts and small panel memberships."""
    interval = m["dataset_id"] == "highschool2013"
    catalog = db.execute(
        "SELECT count(*),sum(source_admissible),sum(destination_admissible),min(map_index),"
        "max(map_index) FROM nodes"
    ).fetchone()
    roles = m["catalog"]
    _check(
        catalog
        == (m["n_nodes"], roles["n_sources"], roles["n_destinations"], 1, m["n_nodes"]),
        "Catalog size or index range changed",
    )
    ticks, counts = array("q"), array("q")
    masks = {split: sha256() for split in SPLITS}
    warmup = sha256()
    members = {o: [] for o in watch}
    selected = {i: o for o in watch for i in range(o, o + 16)}
    activity = Counter()
    seen = []
    val_start = None
    rows = db.execute(
        "SELECT event_id,raw_row_id,source,destination,time_tick,interval_start,split "
        "FROM events ORDER BY time_tick,event_id"
    )
    for eid, row, src, dst, t, start, split in rows:
        if row != str(eid) or eid < 1 or start != (t - 20 if interval else None):
            raise ValueError("Invalid physical row identity or interval")
        if not ticks or t != ticks[-1]:
            if not seen or split != seen[-1][0]:
                seen.append((split, len(ticks)))
                if split == "validation":
                    val_start = len(ticks)
            ticks.append(t)
            counts.append(0)
        elif split != seen[-1][0]:
            raise ValueError("A split cuts a tied group")
        counts[-1] += 1
        key = eid.to_bytes(8, "big")
        masks[split].update(key)
        if split != "test":
            warmup.update(key)
        if split == "validation" and watch:
            offset = selected.get(len(ticks) - 1 - val_start)
            if offset is not None:
                members[offset].append((eid, src, dst, t))
        activity[src] += 1
        if interval:
            activity[dst] += 1
    train, validation = _boundaries(m["dataset_id"], ticks, counts, m["n_events"])
    _check(
        seen == [("train", 0), ("validation", train), ("test", validation)],
        "Prepared partitions differ from the complete-group rule",
    )
    for record in m["splits"]:
        _check(
            masks[record["split"]].hexdigest() == record["mask_sha256"],
            "Ordered split membership changed",
        )
    return (
        ticks,
        counts,
        (0, train, validation, len(ticks)),
        activity,
        members,
        warmup.hexdigest(),
    )


def _summaries(m, ticks, counts, ends, activity):
    dataset = m["dataset_id"]
    splits = []
    for split, (lo, hi), frozen in zip(
        SPLITS, pairwise(ends), m["splits"], strict=True
    ):
        sizes = counts[lo:hi]
        n = sum(sizes)
        _check(
            (split, ticks[lo], ticks[hi - 1], n)
            == (frozen["split"], frozen["start_tick"], frozen["end_tick"], frozen["n"]),
            "Frozen split boundary mismatch",
        )
        splits.append(
            {
                "dataset": dataset,
                "split": split,
                "start_tick": ticks[lo],
                "end_tick": ticks[hi - 1],
                "events": n,
                "groups": len(sizes),
                "tied_groups": len(sizes) - sizes.count(1),
                "tied_events": n - sizes.count(1),
            }
        )
    # Nearest-rank quantiles on the distinct-timestamp sequence, including split transitions.
    gaps = sorted(b - a for a, b in pairwise(ticks))
    quantiles = {
        f"gap_p{p}": gaps[(len(gaps) * p - 1) // 100] for p in (10, 50, 90, 99)
    }
    hist = Counter(counts)
    q, cat, acq = m["quality"], m["catalog"], m["acquisition"]
    top = (cat["n_sources"] + 99) // 100
    excluded = q["excluded_highschool_self_contacts"] + q["excluded_outside_prefix"]
    _check(
        sum(counts) == q["retained"] == m["n_events"] == q["raw_event_rows"] - excluded,
        "Unreconciled physical row counts",
    )
    source = dict(
        dataset=dataset,
        variant=m["dataset_variant_id"],
        release=acq["release"],
        member=m["raw_member"],
        terms=acq["access_terms"],
        src_role=cat["src_role"],
        dst_role=cat["dst_role"],
        direction=m["direction"],
        width=m["source_width"],
        time_origin=m["time_origin"],
        ticks_per_second=m["ticks_per_second"],
        sources=cat["n_sources"],
        destinations=cat["n_destinations"],
        raw=q["raw_event_rows"],
        missing=q["missing_required_fields"],
        invalid=q["invalid_endpoints"],
        excluded=excluded,
        duplicates=q["literal_duplicate_excess"],
        repeats=q["repeated_interaction_excess"],
        events=sum(counts),
        **{r["split"]: r["events"] for r in splits},
        test_groups=splits[-1]["groups"],
        groups=len(ticks),
        tied_groups=len(ticks) - hist[1],
        tied_events=sum(counts) - hist[1],
        max_group=max(hist),
        **quantiles,
        top_sources=top,
        top_events=sum(n for _, n in activity.most_common(top)),
        source_exposures=activity.total(),
    )
    return {
        "sources": [source],
        "splits": splits,
        "ties": [
            {"dataset": dataset, "size": k, "groups": v}
            for k, v in sorted(hist.items())
        ],
    }


def _check_extension(rows, counts, prefix):
    """Check selected positions and window labels against the frame, never draw a sample."""
    n = len(counts)
    windows = {}
    for half, (lo, hi) in enumerate(((0, n // 2), (n // 2, n)), 1):
        center = (lo + hi - 8) // 2
        busy = max(
            (i for i in range(lo, hi - 7) if abs(i - center) >= 8),
            key=lambda i: prefix[i + 8] - prefix[i],
        )
        for kind, start in (("center", center), ("busy", busy)):
            windows.update({i: f"{half}_{kind}" for i in range(start, start + 8)})
    sample = []
    observed = {}
    positions = []
    for r in rows:
        i = int(r["group_index"])
        _check(
            0 <= i < n and counts[i] == int(r["queries"]),
            "Wrong extension multiplicity",
        )
        positions.append(i)
        if r["window"]:
            observed[i] = r["window"]
        if r["role"] == "sample":
            sample.append(i)
    _check(observed == windows, "Window labels disagree with time groups")
    for indices, commitment in (
        (sample, "4c98d1947ec2fc699816ac1281df60be6748aa06648f617e7f52a18a79c1538f"),
        (positions, "dd223c231bdf69be3fa22fc1527455b6724e351e79c44d37e383086c9fe2fdc0"),
    ):
        _check(
            sha256(",".join(map(str, indices)).encode()).hexdigest() == commitment,
            "Changed v1.3 calendar membership or order",
        )


def _schedules(source, rows, schedule, ticks, counts):
    name = source["dataset"]
    prefix = list(accumulate(counts, initial=0))
    cap = (prefix[-1] + 1) // 2
    stop = bisect_right(prefix, cap) - 1
    original = [r for r in rows["primary"] if r["dataset"] == name]
    chosen = set()
    for j, (r, g) in enumerate(zip(original, schedule["groups"], strict=True)):
        i = int(r["group_index"])
        _check(
            0 <= i < stop
            and int(r["request_index"]) == j
            and ticks[i] == g["tick"] == g["decision_tick"]
            and prefix[i] == g["lawful_prefix_events"]
            and prefix[i + 1] == int(r["through_event"]) == g["through_event"]
            and counts[i]
            == int(r["contacts"])
            == int(r["queries"])
            == g["physical_events"]
            == g["queries"],
            "Primary group disagrees with source position or frozen schedule",
        )
        chosen.add(i)
    _check(
        schedule["end_phase"] == "post_score"
        and schedule["event_horizon"] == cap
        and stop - 1 in chosen,
        "Unexpected terminal boundary",
    )
    frame = sha256()
    for i, (tick, n) in enumerate(zip(ticks, counts, strict=True)):
        frame.update(f"{i},{tick},{n},{int(i in chosen)}\n".encode("ascii"))
    _check(frame.hexdigest() == FRAMES[name], "Test frame differs from v1.3")
    result = {
        "dataset": name,
        "primary_cap": cap,
        "through_event": prefix[stop],
        "original_groups": len(chosen),
        "offered_queries": sum(counts[i] for i in chosen),
        "extension_groups": "inapplicable",
        "extension_queries": "inapplicable",
    }
    if name == "collegemsg":
        extension = rows["extension"]
        _check_extension(extension, counts, prefix)
        result.update(
            extension_groups=len(extension),
            extension_queries=sum(counts[int(r["group_index"])] for r in extension),
        )
    # Compare planned counts only. There are no timings or policy runs.
    for r in rows["recovery"]:
        if r["dataset"] != name:
            continue
        length = bisect_left(
            prefix, rows["spec"]["recovery"]["horizon_first_complete_at_or_above"]
        )
        spacing = int(r["quarter_units"]) * int(r["delay_ticks"])
        latest = {
            4 * (ticks[length - 1] - ticks[i]) // spacing: i for i in range(length)
        }
        queries = sum(counts[i] for i in latest.values())
        _check(
            (
                prefix[length],
                len(latest),
                queries,
                queries * min(101, source["destinations"]),
            )
            == tuple(
                int(r[k]) for k in ("horizon_events", "groups", "queries", "positions")
            ),
            "Planned recovery count disagrees with test groups",
        )
    return result


def _report(db, m, rows, schedule, historical):
    name = m["dataset_id"]
    watch = (
        {r["group_offset"] for r in historical["validation_panels"]}
        if historical
        else set()
    )
    ticks, counts, ends, activity, members, warmup = _physical(db, m, watch)
    tables = _summaries(m, ticks, counts, ends, activity)
    _, train, test, _ = ends
    if name in FRAMES:
        source = tables["sources"][0]
        planned = rows["spec"]["streams"][name]
        for key in ("train", "validation", "test", "test_groups", "ticks_per_second"):
            _check(
                source[key] == planned[key],
                f"{name}: observed {key} {source[key]} != {planned[key]}",
            )
        params = calibration(ticks[:train], counts[:train])
        for level in ("lower", "higher"):
            _check(
                Fraction(*planned[level]["p"]) == params[f"p_{level}"]
                and planned[level]["d"] == params[f"d_{level}"],
                "Issued parameters changed",
            )
        _check(
            all(planned[k] == params[k] for k in ("L", "t0")),
            "Window or origin mismatch",
        )
        offsets = panel_offsets(test - train)
        if historical:
            tables["panels"] = _panels(
                name, historical, params, counts[train:test], members
            )
        tables["calibration"] = [
            dict(
                dataset=name,
                **{
                    k: str(v) if isinstance(v, Fraction) else v
                    for k, v in params.items()
                },
                seed=SEED,
                panels=len(offsets),
                measured_panels=len(members),
                panel_status="observed" if historical else "missing_calibration_annex",
            )
        ]
        schedules = _schedules(source, rows, schedule, ticks[test:], counts[test:])
        _check(
            all(planned[k] == v for k, v in schedules.items() if k in planned),
            "Schedule counts disagree with issued parameters",
        )
        tables["schedules"] = [schedules]
    if name == "mooc":
        audit = m["excluded_dropout_label_audit"]
        tables["labels"] = [
            dict(dataset=name, **{k: v for k, v in audit.items() if k != "treatment"})
        ]
    return {
        "tables": tables,
        "warmup_sha256": warmup,
        "first_test_group_events": counts[test],
    }


def _write(path: Path, data) -> None:
    """Replace a changed summary atomically, leaving unchanged evidence untouched."""
    if path.suffix == ".csv":
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=data[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)
        content = buffer.getvalue()
    else:
        content = json.dumps(data, indent=2, allow_nan=False) + "\n"
    if path.exists() and path.read_bytes() == content.encode("utf-8"):
        return
    with NamedTemporaryFile(
        "w", dir=path.parent, encoding="utf-8", newline="", delete=False
    ) as f:
        f.write(content)
    Path(f.name).replace(path)


def _identity(path: Path) -> list:
    f = path.stat()
    return [str(path), f.st_size, f.st_mtime_ns, f.st_ctime_ns, f.st_ino]


def _sealed(database: Path) -> None:
    for suffix in ("-wal", "-shm", "-journal"):
        try:
            database.with_name(database.name + suffix).lstat()
        except FileNotFoundError:
            continue
        raise ValueError("Database has journal state")


def _one(name, storage, freeze, register, design, private):
    binding = register["datasets"][name]
    folder = storage / "processed" / f"{name}-pcore-full-v1"
    m = _pinned(folder / "manifest.json", binding["manifest_sha256"])
    _check(
        m["dataset_id"] == name
        and m["complete"] is True
        and m["acquisition"]["complete"] is True
        and binding["extent"] == "full"
        and m["dataset_variant_id"] == folder.name
        and all(
            m[k] == binding[k]
            for k in (
                "processed_sha256",
                "catalog",
                "feature_contract",
                "source_content_id",
                "splits",
                "ticks_per_second",
            )
        ),
        "Unrecognized prepared variant",
    )
    database = folder / (m["processed_sha256"] + ".sqlite")
    _check(
        database.name == m["processed_file"] and database.stat().st_size == m["bytes"],
        "Wrong database identity or size",
    )
    # Frozen projections only. Refuse live or interrupted databases instead of ignoring journals.
    _sealed(database)
    historical = schedule = None
    workload = register["workloads"][name]
    if name in FRAMES:
        for role in ("schedule", "calibration"):
            item = workload["files"][role]
            _check(
                item["path"] == f"workloads/{name}-{role}.json",
                "Unexpected workload path",
            )
            artifact = freeze / item["path"]
            if role == "calibration" and not artifact.exists():
                continue
            record = _pinned(artifact, item["sha256"])
            if role == "schedule":
                schedule = record
            else:
                historical = record
                _check(
                    record["dataset"] == name
                    and record["database"] == m["processed_sha256"]
                    and record["parameters"] == workload["parameters"]
                    and record["ticks_per_second"] == m["ticks_per_second"],
                    "Calibration lineage mismatch",
                )
    identity = {
        "database": _identity(database),
        "freeze": str(freeze),
        "freeze_sha256": FREEZE,
        "design": _digest(design),
        "version": 1,
        "manifest": binding["manifest_sha256"],
        "panel_annex": historical is not None,
    }
    cache = private / f"{name}.json"
    if cache.exists():
        saved = json.loads(cache.read_text())
        if saved["identity"] == identity:
            _check(
                saved["summary_sha256"] == _digest(saved["tables"]),
                "Damaged summary cache",
            )
            return saved
    with closing(
        sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        db.execute("PRAGMA query_only=ON")
        result = _report(db, m, design, schedule, historical)
    _check(
        _identity(database) == identity["database"], "Projection changed during read"
    )
    _sealed(database)
    summary = dict(
        identity=identity, summary_sha256=_digest(result["tables"]), **result
    )
    _write(cache, summary)
    return summary


def source_design(root=Path("design")):
    """The exact specification and raw schedule rows used by the N01 scan."""
    spec = json.loads((root / "part-a.json").read_text())
    _check(spec["id"] == "AAI-A-1.0", "Incompatible design")
    design = {"spec": spec}
    for key in ("original", "extension", "recovery"):
        with (root / spec["files"][key]).open(encoding="utf-8") as f:
            design["primary" if key == "original" else key] = list(csv.DictReader(f))
    return design


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("storage", "freeze", "private", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--design", type=Path, default=Path("design"))
    args = parser.parse_args()
    storage, freeze = args.storage.resolve(), args.freeze.resolve()
    private, output = args.private.resolve(), args.output.resolve()
    for path in (private, output):
        _check(
            not path.is_relative_to(storage) and not path.is_relative_to(freeze),
            "Reporting must not write into inherited storage",
        )
    _check(
        not private.is_relative_to(args.design.resolve().parent),
        "Keep locators outside Git",
    )
    private.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check(private.stat().st_mode & 0o077 == 0, "Private directory must be owner-only")
    output.mkdir(parents=True, exist_ok=True)
    names = (*FRAMES, "email-eu", "googlelocal", "highschool2013")
    commitments = {}
    failures = dict.fromkeys(names, "refresh pending")

    def index():
        # A failed or interrupted scan cannot leave an older success in force.
        _write(
            private / "index.json",
            {
                "version": 2,
                "design": "AAI-A-1.0",
                "freeze_sha256": FREEZE,
                "sources": [name + ".json" for name in commitments],
                "missing_or_invalid": failures,
                "summaries": commitments,
            },
        )

    index()
    register = _pinned(freeze / "freeze.json", FREEZE)
    design = source_design(args.design)
    tables = {}
    for name in names:
        try:
            summary = _one(name, storage, freeze, register, design, private)
        except (
            OSError,
            sqlite3.Error,
            ValueError,
            KeyError,
            TypeError,
            IndexError,
        ) as error:
            failures[name] = str(error)
        else:
            for key, records_for_table in summary["tables"].items():
                tables.setdefault(key, []).extend(records_for_table)
            commitments[name] = _digest(summary)
            del failures[name]
        index()
    if failures:
        raise SystemExit(
            f"Source projections withheld: {failures}. Unaffected summaries retained privately."
        )
    _check(
        "panels" in tables or not (output / "panels.csv").exists(),
        "No qualifying panels. Use a clean output directory to avoid stale observations.",
    )
    for key, rows in tables.items():
        _write(output / f"{key}.csv", rows)
    print({name: len(rows) for name, rows in tables.items()})


if __name__ == "__main__":
    main()
