"""Offline RQ4 analysis of independently checked attempt records.

Each service duration belongs to one policy in one matched block. Verification
and instrumented profiles never add repetitions. The public rows retain support
and reasons for ineligible slots without releasing individual predictions.
"""

from collections import Counter, defaultdict
from statistics import median

from ..design import read_design, require
from ..lineage import digest
from .policies import COUNTS
from .workload import blocks, plan

_NS = 1_000_000_000


def _integer(value):
    return type(value) is int and value >= 0


def _invalid(row, reason):
    row["eligible"] = False
    row["reason"] = row["reason"] or reason


def _progress(row, slot):
    """Combine two views of the same attempt without double counting requests."""
    signed = row["disposition"]
    if not signed:
        return
    n = row["offered"]
    if signed.get("offered") is not None:
        require(n == signed["offered"], "contradictory offer count")
    complete = signed["qualified"] and _integer(n)
    for field in ("served", "verified", "audit_served"):
        if field == "audit_served" and not slot.audit:
            continue
        prior = n if complete else signed.get(field)
        if prior is None:
            continue
        observed = row[field]
        exact = "audit" if field == "audit_served" else field + "_exact"
        prior_exact = complete or signed.get(exact) is True
        require(
            _integer(prior)
            and (n is None or prior <= n)
            and (
                observed is None
                or (
                    (not row[exact] or observed >= prior)
                    and (not prior_exact or observed <= prior)
                )
            ),
            "contradictory recovery progress",
        )
        row[field] = max(observed or 0, prior)
        row[exact] = row[exact] or prior_exact


def _row(slot, raw=None):
    """Retain the upstream verdict as a necessary condition, never a sufficient one."""
    r = raw or {}
    fields = (
        "attempt",
        "started",
        "publication",
        "audit_served",
        "block_attempt",
        "block_id",
        "stratum",
        "workload",
        "actual_position",
        "service_ns",
        "pool_bytes",
        "profile_of",
        "ticks_per_second",
    )
    row = {k: r.get(k) for k in fields}
    row.update(
        slot=slot.key,
        block=slot.block,
        schedule=slot.schedule,
        policy=slot.policy,
        role=slot.role,
        position=slot.position,
        repetition=slot.repetition,
        attempted_position=r.get("attempted_position", r.get("actual_position")),
        status=r.get("status", "missing"),
        reason=r.get("reason"),
        eligible=r.get("eligible") is True,
        audit=r.get("audit") is True,
        audit_attempted=r.get("audit_attempted") is True or r.get("audit") is True,
        block_valid=r.get("block_valid") is True,
        disturbed=r.get("disturbed") is True or r.get("status") == "disturbed",
        offered=r.get("offered", 0),
        served=r.get("served"),
        served_exact=r.get("served_exact", r.get("status") == "complete"),
        verified=r.get("verified"),
        verified_exact=r.get("verified_exact", r.get("status") == "complete"),
        disposition=r.get("disposition") or {},
        checkpoint=r.get("checkpoint") or {},
        counts=r.get("counts") or {},
        process_ns=(r.get("launch") or {}).get("elapsed_ns"),
        installation_ns=r.get("installation_ns"),
        audit_ns=r.get("audit_ns"),
        timing=r.get("timing") or {},
        profile=r.get("profile"),
        semantic=r.get("semantic"),
        gaps=r.get("gaps") or [],
        calendar=r.get("calendar") or {},
    )
    if not raw:
        _invalid(row, "missing")
        return row
    if _lost(row):
        _invalid(row, "evidence_lost")
    if row["publication"] not in (None, "accepted", "standalone"):
        _invalid(row, "controller_disposition")
    if row["status"] != "complete" or not row["eligible"] or row["reason"]:
        _invalid(row, row["status"] if row["status"] != "complete" else "unverified")
    if (
        not row["served_exact"]
        or not row["verified_exact"]
        or not all(_integer(row[k]) for k in ("offered", "served", "verified"))
    ):
        _invalid(row, "invalid_support")
    if slot.audit:
        if not row["audit"]:
            _invalid(row, "missing_or_invalid_audit")
        if not row["stratum"] or not row["workload"] or not _integer(row["pool_bytes"]):
            _invalid(row, "missing_measurement_context")
        n = row["offered"]
        counts = row["counts"]
        if not (
            n
            and n == row["served"] == row["verified"] == counts.get("queries")
            and len(row["gaps"]) + 1 == counts.get("groups")
            and all(
                _integer(v) and v > 0 for v in [row["ticks_per_second"], *row["gaps"]]
            )
        ):
            _invalid(row, "incomplete_answers")
        if (
            not _integer(row["service_ns"])
            or row["timing"].get("service_ns", row["service_ns"]) != row["service_ns"]
        ):
            _invalid(row, "invalid_service_time")
        if any(not _integer(v) for k, v in counts.items() if k in COUNTS):
            _invalid(row, "invalid_work_count")
    elif slot.role == "diagnostic" and row["verified"] != row["served"]:
        _invalid(row, "incomplete_diagnostic")
    # Scientific eligibility has already been decided from today's raw evidence.
    _progress(row, slot)
    return row


def _condition(r):
    """A fixed workload, timing class and checkpoint resource envelope."""
    return r["workload"], r["stratum"], r["pool_bytes"]


def _support(r):
    return (r["offered"], r["ticks_per_second"], tuple(r["gaps"]))


def _choose(slots, all_rows):
    """Select by execution law. No elapsed time enters the replacement decision."""
    executions = defaultdict(lambda: defaultdict(list))
    singles = defaultdict(list)
    for r in all_rows:
        if r["block"]:
            executions[r["block"]][r["block_attempt"]].append(r)
        else:
            singles[r["slot"]].append(r)
    selected = {k: _row(s) for k, s in slots.items()}
    for alternatives in executions.values():
        previous = None
        seen = set()
        for index in sorted(alternatives):
            rows = alternatives[index]
            ids = {r["block_id"] for r in rows}
            context = {_condition(r) for r in rows}
            valid = (
                index == len(seen)
                and index < 3
                and len(ids) == 1
                and None not in ids
                and ids.isdisjoint(seen)
                and len(context) == 1
                and (
                    previous is None
                    or len(previous) == 4
                    and all(
                        p["disturbed"] and _condition(p) in context for p in previous
                    )
                )
            )
            if not valid:
                for j, attempts in alternatives.items():
                    if j >= index:
                        for r in attempts:
                            _invalid(r, "unmatched_or_unauthorized_block")
                # An incompatible replacement cannot supersede a prior outcome.
                if previous is None:
                    for r in rows:
                        selected[r["slot"]] = r
                break
            seen.update(ids)
            previous = rows
            complete = (
                len(rows) == len({r["slot"] for r in rows}) == 4
                and all(
                    r["position"] == r["actual_position"] == r["attempted_position"]
                    and r["block_valid"]
                    and not r["disturbed"]
                    for r in rows
                )
                and len({_support(r) for r in rows if r["eligible"]}) <= 1
            )
            for r in rows:
                if not complete:
                    _invalid(r, "incomplete_or_disturbed_block")
                selected[r["slot"]] = r
    chosen = {r["attempt"]: r for r in selected.values() if r["eligible"]}
    for key, rows in singles.items():
        for r in rows:
            if len(rows) > 1 or r["block_attempt"] != 0:
                _invalid(r, "duplicate_auxiliary_attempt")
            if r["role"] == "profile":
                m = chosen.get(r["profile_of"])
                if not (
                    m
                    and m["schedule"] == r["schedule"]
                    and m["policy"] == r["policy"]
                    and _condition(m) == _condition(r)
                    and _support(m) == _support(r)
                    and m["counts"] == r["counts"]
                    and m["semantic"] == r["semantic"]
                ):
                    _invalid(r, "unmatched_profile")
        selected[key] = rows[-1]
    return selected


def _totals(records, audit=False):
    totals = {}
    for key in ("offered", "served", "verified"):
        field = "audit_served" if audit and key == "served" else key
        values = [r[field] for r in records if _integer(r[field])]
        totals[key + "_queries"] = sum(values) if values or not records else None
        totals[key + "_unknown"] = len(records) - len(values)
        if key != "offered":
            totals[key + "_partial"] = sum(
                _integer(r[field]) and not (r["audit"] if audit else r[key + "_exact"])
                for r in records
            )
    return totals


def _lost(row):
    return row["status"] == "evidence_lost"


def _failed(row, *, audit=False):
    if row["status"] in ("interrupted", "orphan"):
        return False
    if _lost(row):
        # A missing file does not establish a policy or audit failure.
        proof = row["disposition"]
        return (
            proof.get("audit_attempted") is True and proof.get("audit") is False
            if audit
            else proof.get("status") == "failed"
        )
    return (
        not row["audit"] if audit else row["status"] not in ("complete", "unsupported")
    )


def _coverage(rows):
    observed = [r for r in rows if r["attempt"]]
    return {
        "planned": len(rows),
        "attempted": len(observed),
        "started": sum(r["started"] is True for r in observed),
        "start_unknown": sum(r["started"] is None for r in observed),
        "complete": sum(r["status"] == "complete" for r in observed),
        "served": sum(
            bool(r["offered"]) and r["served"] == r["offered"] for r in observed
        ),
        "verified": sum(
            bool(r["offered"]) and r["verified"] == r["offered"] for r in observed
        ),
        "eligible": sum(r["eligible"] for r in observed),
        "failed": sum(_failed(r) for r in observed),
        "missing": len(rows) - len(observed),
        "undefined": sum(not r["eligible"] for r in observed),
        "reasons": dict(Counter(r["reason"] for r in rows if not r["eligible"])),
        **_totals(observed),
    }


def _audits(rows):
    attempts = [r for r in rows if r["audit_attempted"]]
    passed = sum(r["audit"] for r in attempts)
    failed = sum(_failed(r, audit=True) for r in attempts)
    lost = len(attempts) - passed - failed
    absent = len(rows) - len(attempts)
    eligible = sum(r["audit"] and r["eligible"] for r in attempts)
    return {
        "planned": len(rows),
        "attempted": len(attempts),
        "started": sum(r["audit_served"] is not None for r in attempts),
        "start_unknown": sum(r["audit_served"] is None for r in attempts),
        "complete": passed,
        "eligible": eligible,
        "served": sum(
            bool(r["offered"]) and r["audit_served"] == r["offered"] for r in attempts
        ),
        "verified": passed,
        "failed": failed,
        "missing": absent,
        "undefined": len(attempts) - eligible,
        "reasons": {
            "missing": absent,
            "audit_failure": failed,
            **({"evidence_lost": lost} if lost else {}),
            "ineligible_parent": passed - eligible,
        },
        **_totals(attempts, audit=True),
    }


def _public(r):
    row = {
        k: v
        for k, v in r.items()
        if k
        not in (
            "timing",
            "disposition",
            "counts",
            "gaps",
            "calendar",
            "semantic",
            "profile",
            "checkpoint",
        )
    }
    ns = r["service_ns"] if r["eligible"] else None
    row["service_ns"] = ns
    row["service_seconds"] = ns / _NS if ns is not None else None
    row["seconds_per_query"] = (
        ns / (_NS * r["offered"]) if ns is not None and r["offered"] else None
    )
    return row


def _resource(r):
    row = _public(r)
    for name in (
        "creation_ceiling",
        "stride",
        "slots",
        "retained",
        "terminal_retained",
        "creations_with_retained",
        "fifo_opportunities",
        "slot_pressure",
        "byte_pressure",
        "restore_opportunities",
        "repairs_with_checkpoint",
        "invalidation_opportunities",
    ):
        row[name] = r["checkpoint"].get(name)
    for name in COUNTS:
        k = {"pool_bytes": "retained_bytes", "eligible": "ranking_eligible"}.get(
            name, name
        )
        row[k] = r["counts"].get(name)
    for k in (
        "warmup_ns",
        "cpu_ns",
        "peak_rss_bytes",
        "read_bytes",
        "write_bytes",
        "logical_read_bytes",
        "logical_write_bytes",
        "allocator_peak_bytes",
        "network_bytes",
        "journal_bytes",
        "journal_ns",
        "audit_journal_bytes",
        "audit_journal_ns",
        "reference_journal_bytes",
        "reference_journal_ns",
    ):
        row[k] = r["timing"].get(k)
    if r["role"] == "profile":
        for task in ("apply", "score", "write", "read", "reset"):
            row[task + "_ns"] = (r["profile"] or {}).get(task)
    return row


def _pair(actual, reference):
    valid = actual["eligible"] and reference["eligible"]
    p = actual["service_ns"] if valid else None
    a = reference["service_ns"] if valid else None
    return {
        "schedule": actual["schedule"],
        "policy": actual["policy"],
        "repetition": actual["repetition"],
        "stratum": actual["stratum"],
        "position": actual["position"],
        "reference_position": reference["position"],
        "eligible": valid,
        "reason": None if valid else reference["reason"] or actual["reason"],
        "reference_seconds": a / _NS if valid else None,
        "service_seconds": p / _NS if valid else None,
        "delta_seconds": (p - a) / _NS if valid else None,
        "offered": actual["offered"] if valid else None,
    }


def _summaries(rows):
    by_cell = defaultdict(list)
    for pair, a, p in rows:
        by_cell[pair["schedule"], pair["policy"]].append((pair, a, p))
    for (schedule, policy), cell in by_cell.items():
        strata = sorted({pair["stratum"] for pair, _, _ in cell if pair["stratum"]})
        for stratum in strata or [None]:
            common = [
                (pair, a, p)
                for pair, a, p in cell
                if pair["eligible"] and pair["stratum"] == stratum
            ]
            # Sum integer durations on the identical eligible repetitions.
            a_ns = sum(a for _, a, _ in common)
            p_ns = sum(p for _, _, p in common)
            delta = [pair["delta_seconds"] for pair, _, _ in common]
            yield {
                "schedule": schedule,
                "policy": policy,
                "stratum": stratum,
                "support": len(common),
                "repetitions": [pair["repetition"] for pair, _, _ in common],
                "reference_seconds": a_ns / _NS if common else None,
                "service_seconds": p_ns / _NS if common else None,
                "speedup": a_ns / p_ns if p_ns > 0 else None,
                "reason": None
                if p_ns
                else "zero_denominator"
                if common
                else "empty_support",
                "median_seconds": median(delta) if delta else None,
                "min_seconds": min(delta, default=None),
                "max_seconds": max(delta, default=None),
            }


def _schedules(study, selected):
    for planned in study.recovery:
        name = planned["schedule"]
        slots = [
            r
            for r in selected.values()
            if r["schedule"] == name and r["role"] == "minimal"
        ]
        valid = [r for r in slots if r["eligible"]]
        row = valid[0] if valid else None
        calendar = row["calendar"] if row else {}
        stats = _coverage(slots)
        yield {
            "schedule": name,
            "planned_groups": planned["groups"],
            "planned_queries": planned["queries"],
            "groups": row["counts"]["groups"] if row else None,
            "gaps": row["gaps"] if row else [],
            "ticks_per_second": row["ticks_per_second"] if row else None,
            "offered": row["offered"] if row else None,
            **{
                k: stats[k]
                for k in (
                    "served",
                    "verified",
                    "eligible",
                    "attempted",
                    "started",
                    "start_unknown",
                    "served_partial",
                    "served_unknown",
                    "verified_partial",
                    "verified_unknown",
                    "offered_unknown",
                    "failed",
                    "missing",
                    "served_queries",
                    "verified_queries",
                    "offered_queries",
                )
            },
            **{
                k: calendar.get(k)
                for k in (
                    "common_cuts",
                    "empty_buckets",
                    "marked",
                    "delay_ticks",
                    "events",
                    "positions",
                    "delayed_past_terminal",
                )
            },
        }


def reduce_attempts(attempts, study=None):
    """Join verified attempt operands to fixed slots, including absent and failed work."""
    study = study or read_design()
    slots = plan(study)
    records = []
    orphans = []
    tokens = Counter()
    for raw in attempts:
        require(
            raw["slot"] in slots and _integer(raw["block_attempt"]), "unknown position"
        )
        if raw.get("status") == "orphan":
            require(
                raw["attempt"] is None
                and not raw["eligible"]
                and not raw.get("started")
                and not raw.get("audit_attempted")
                and not raw.get("disposition"),
                "contradictory orphan evidence",
            )
            orphans.append(_row(slots[raw["slot"]], raw))
            continue
        require(raw["attempt"], "unknown attempt")
        tokens[raw["attempt"]] += 1
        records.append(_row(slots[raw["slot"]], raw))
    for row in records:
        if tokens[row["attempt"]] != 1:
            _invalid(row, "duplicate_attempt")
    if any(r["publication"] == "accepted" for r in records):
        for row in records:
            if row["eligible"] and row["publication"] != "accepted":
                _invalid(row, "different_publication_scope")
    selected = _choose(slots, records)
    for residue in orphans:
        if selected[residue["slot"]]["attempt"] is None:
            selected[residue["slot"]] = residue
    rows = list(selected.values())
    # One physical assignment per schedule. Different hosts may form separate strata.
    signatures = defaultdict(set)
    for r in rows:
        if r["eligible"] and r["role"] in ("minimal", "profile"):
            signatures[r["schedule"]].add(
                digest([r["workload"], _support(r), r["calendar"], r["pool_bytes"]])
            )
    for r in rows:
        if len(signatures[r["schedule"]]) > 1:
            _invalid(r, "inconsistent_schedule")
    coverage = {"total": _coverage(rows)}
    for role in ("minimal", "profile", "native", "diagnostic"):
        coverage[role] = _coverage([r for r in rows if r["role"] == role])
    coverage["audit"] = _audits(
        [r for r in rows if r["role"] in ("minimal", "profile")]
    )
    for role, metrics in coverage.items():
        attempts = [
            r
            for r in records
            if role in ("total", r["role"]) or role == "audit" and r["audit_attempted"]
        ]
        if orphans:
            metrics["orphan_positions"] = sum(
                role in ("total", r["role"]) for r in orphans
            )
        metrics["attempt_count"] = len(attempts)
        metrics["disturbed_attempts"] = sum(r["disturbed"] for r in attempts)
        metrics["failed_attempts"] = sum(
            _failed(r, audit=role == "audit") for r in attempts
        )
        if any(_lost(r) for r in records):
            metrics["lost_attempts"] = sum(_lost(r) for r in attempts)
            metrics["lost"] = sum(
                _lost(r)
                for r in rows
                if role in ("total", r["role"])
                or role == "audit"
                and r["audit_attempted"]
            )
    pairs = []
    resources = {}
    for group in blocks(study).values():
        matched = {s.policy: selected[s.key] for s in group}
        a = matched["A"]
        for p in "BCD":
            r = matched[p]
            pair = _pair(r, a)
            pairs.append((pair, a["service_ns"], r["service_ns"]))
            if pair["eligible"]:
                for used in (a, r):
                    resources[used["slot"]] = _resource(used)
    return {
        "coverage": coverage,
        "slots": [_public(r) for r in rows],
        "attempts": [_public(r) | {"disposition": r["disposition"]} for r in records],
        "pairs": [pair for pair, _, _ in pairs],
        "summary": list(_summaries(pairs)),
        "resources": list(resources.values()),
        "checkpoints": [
            _resource(r)
            for r in rows
            if r["role"] == "minimal" and r["policy"] == "B" and r["eligible"]
        ],
        "profiles": [
            _resource(r) for r in rows if r["role"] == "profile" and r["eligible"]
        ],
        "schedules": list(_schedules(study, selected)),
    }
