"""Residual makespan and independent clearance. Durations are non-overlapping ns."""

import itertools
import json
import subprocess
from collections import Counter
from datetime import datetime
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from ..campaign import limit as clock_limit
from ..design import require
from ..lineage import digest, fields, pins
from ..recovery.store import producer
from .graph import capacity, compile_plan, reason

COURSE_END = (
    int(datetime(2027, 1, 11, tzinfo=ZoneInfo("Europe/Athens")).timestamp()) * 10**9
)
OVERHEAD = (
    "preparation",
    "qualification",
    "assessment",
    "sizing",
    "reference",
    "protection",
    "independent",
    "reduction",
    "close",
)
PHASES = ("startup", "transfer", "live", "cold", "audit", "journal", "verification")


def sources():
    here = Path(__file__).parent.parent
    return {
        str(p.relative_to(here)): sha256(p.read_bytes()).hexdigest()
        for p in here.rglob("*.py")
    }


def code():
    return digest([producer(), sources()])


def approved(folder, name):
    """The protected public key is provisioned out of band. No signing method here."""
    path = folder / (name + ".json")
    from .authority import verify

    return verify(
        folder, name, path.read_bytes(), path.with_suffix(".sig").read_bytes()
    )


def check_signature(folder, raw, signature):
    verify_bytes((folder / "reviewer.pem").read_bytes(), raw, signature)


@lru_cache(maxsize=12)
def verify_bytes(public, raw, signature):
    """Reuse only an identical public key, byte string and signature."""
    with (
        NamedTemporaryFile() as message,
        NamedTemporaryFile() as sig,
        NamedTemporaryFile() as key,
    ):
        key.write(public)
        key.flush()
        sig.write(signature)
        sig.flush()
        message.write(raw)
        message.flush()
        result = subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-verify",
                "-pubin",
                "-inkey",
                key.name,
                "-rawin",
                "-in",
                message.name,
                "-sigfile",
                sig.name,
            ],
            check=False,
            capture_output=True,
            timeout=10,
        )
    require(result.returncode == 0, "invalid authorization signature")


def natural(x):
    return type(x) is int and x > 0


def duration(t, obs, slow):
    """Charge all pending audits. A partially served timing remains one whole block."""
    phases = obs["ns"]
    require(
        set(phases) == set(PHASES)
        and all(type(n) is int and n >= 0 for n in phases.values())
        and sum(phases.values()) == obs["elapsed_ns"]
        and phases["live"] > 0
        and all(
            phases[k] > 0 for k in ("startup", "transfer", "journal", "verification")
        )
        and natural(obs["bytes"])
        and natural(obs["peak_bytes"])
        and natural(obs["slower_ppm"])
        and obs["slower_ppm"] > 10**6
        and natural(obs["groups"]),
        "missing phase measurement",
    )
    if t.get("audits"):
        require(
            phases["audit"] > 0 and obs["audits"] == len(t["audits"]), "audit coverage"
        )
    if t.get("minimum_a"):
        require(
            natural(obs.get("a_applications"))
            and obs["a_applications"] >= t["minimum_a"],
            "incomplete A replay or audit",
        )
    if t["family"] in ("original", "controls", "one_factor", "dense", "minimal"):
        require(phases["cold"] > 0, "cold coverage")
    require(obs["groups"] == len(t["groups"]), "phase geometry")
    return scale(obs["elapsed_ns"], obs, slow)


def scale(n, record, slow):
    return (n * (record["slower_ppm"] if slow else 1000000) + 999999) // 1000000


def chunk(t, slot, accepted):
    """Stop at a restart anchor within the approved ceiling or finish the suffix."""
    width = slot.get("chunk")
    if (
        not width
        or not slot.get("align_restart")
        or t["exclusive"]
        or t["family"] in ("catalog", "intervention", "isolated")
    ):
        return width
    from ..restart import PERIOD

    require(
        type(accepted) is int and 0 <= accepted < len(t["groups"]),
        "invalid accepted prefix",
    )
    if accepted + width >= len(t["groups"]):
        return len(t["groups"]) - accepted
    # Position zero is a checkpoint. Only shorten a grant if a new
    # checkpoint is reachable, including after an interrupted return.
    aligned = width - (accepted + width - 1) % PERIOD
    return aligned if aligned > 0 else width


def segments(t, slot, remaining):
    """The child batch already is a restart unit. Split only sequential decisions."""
    if t["exclusive"] or t["family"] in ("catalog", "intervention", "isolated"):
        if remaining:
            yield remaining
        return
    accepted = len(t["groups"]) - len(remaining)
    if slot.get("align_restart"):
        require(t["groups"][accepted:] == remaining, "noncontiguous prefix")
    start = 0
    while start < len(remaining):
        width = chunk(t, slot, accepted + start) or len(remaining)
        yield remaining[start : start + width]
        start += width


def route(task, slot, groups):
    obs = slot["profiles"].get(task["profile"])
    if obs and "segments" in obs:
        obs = obs["segments"].get(digest(groups))
        if obs is None and task["exclusive"]:
            obs = slot["profiles"][task["profile"]]["segments"].get("block")
    if not obs or obs["groups"] != len(groups):
        return None
    if (task["family"] == "isolated" or groups != task["groups"]) and obs.get(
        "positions"
    ) != groups:
        return None
    if obs["peak_bytes"] > slot["memory"]:
        return None
    return obs


def forecast(
    graph, cut, slots, overheads, at, *, phase="complete", storage_limits=None
):
    """Schedule each legal grant with one serialized transfer and publication channel."""
    import graphlib
    from bisect import bisect_left, insort

    from . import storage

    capacity(slots)
    require(phase in ("complete", "diagnosis", "recovery"), "unknown forecast")
    done = set(cut["done"])
    active = cut["running"]
    advanced = "reservations" in cut
    require(
        done <= graph.keys()
        and set(active) <= graph.keys() - done
        and all(
            set(graph[k]["parents"]) - {"assessment"} <= done
            for k in done | active.keys()
        ),
        "invalid progress",
    )
    assessed = bool(cut.get("assessment"))
    require(
        (
            all(k in done or t["exclusive"] for k, t in graph.items())
            if assessed
            else not any(graph[k]["exclusive"] for k in done | active.keys())
        ),
        "premature assessment",
    )
    require(
        phase == "complete" or phase == ("recovery" if assessed else "diagnosis"),
        "wrong phase",
    )
    needed = set(OVERHEAD)
    if phase == "diagnosis":
        needed = {"preparation", "qualification", "close"}
    elif phase == "recovery":
        needed = {"qualification", "reference", "sizing", "close"}
    if advanced:
        needed.add("approval")
    for name in needed & overheads.keys():
        item = overheads[name]
        require(
            natural(item["observed_ns"])
            and natural(item["slower_ppm"])
            and item["slower_ppm"] > 10**6
            and type(item["pending"]) is int
            and item["pending"] >= 0,
            "overhead evidence",
        )
    require(overheads["close"]["pending"] >= 1, "no close reserve")
    if not assessed and "assessment" in needed and "assessment" in overheads:
        require(overheads["assessment"]["pending"], "assessment missing")
    jobs = [
        k
        for k, t in graph.items()
        if k not in done and (phase != "diagnosis" or not t["exclusive"])
    ]
    # Minimal executions are the prerequisites for stratum-matched profiles.
    order = sorted(
        jobs,
        key=lambda k: (
            k not in active,
            graph[k]["family"] == "profile",
            -graph[k]["critical"],
            k,
        ),
    )
    topology = graphlib.TopologicalSorter(
        {k: set(graph[k]["parents"]) - done - {"assessment"} for k in order}
    )
    jobs = sorted(
        topology.static_order(),
        key=lambda k: (
            graph[k]["exclusive"],
            k not in active,
            graph[k]["family"] == "profile",
        ),
    )
    partial = cut.get("partial", {})

    def scenario(slow=False, loss=None):
        def cost(name):
            if name not in needed or name not in overheads:
                return 0
            r = overheads[name]
            return scale(r["observed_ns"] * r["pending"], r, slow)

        start = cost("preparation") + cost("qualification")
        free = {k: start for k, s in slots.items() if s["boot"] != loss}
        ends = dict.fromkeys(done, 0)
        reference = {}
        minimal = {}
        for k, stratum in cut.get("strata", {}).items():
            if graph[k]["family"] == "minimal":
                for slot_id in cut.get("eligible_minimal", {}).get(k, []):
                    minimal[k[:3], stratum, slot_id[-1]] = start
                reference[k[:3]] = start
        barrier = None
        missing = Counter()
        reasons = Counter()
        for h in needed - overheads.keys():
            missing["overhead/" + h] += 1
            reasons["unmeasured"] += 1
        for k in cut.get("failed", []):
            missing[graph[k]["profile"]] += 1
            reasons[
                "unknown publication"
                if k in cut.get("unresolved", [])
                else "failed obligation"
            ] += 1
        for k in cut.get("intrinsic", []):
            missing[k] += 1
            reasons["incomplete policy coverage"] += 1
        channel = []
        demands = Counter()
        # The controller must be available to collect each pending result.
        # Reserve its bounded collection tail before filling the remaining gaps.
        for k, r in cut.get("reservations", {}).items():
            if r["boot"] == loss:
                continue
            begin = max(0, r["stop"] - at)
            tail = max(0, r["collect_until"] - at)
            if tail > begin:
                insort(channel, (begin, tail))
        if cut.get("issue_ns"):
            channel.append((0, cut["issue_ns"]))
            channel.sort()
        merged = []
        for a, b in channel:
            if merged and a < merged[-1][1]:
                if advanced:
                    missing["controller"] += 1
                    reasons["collection windows overlap"] += 1
                merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
            else:
                merged.append((a, b))
        channel = merged

        # Insert into gaps, including while a worker is doing neural computation.
        def reserve(bookings, after, ns):
            i = bisect_left(channel, (after, 0))
            if i:
                after = max(after, channel[i - 1][1])
            while i < len(channel) and channel[i][0] < after + ns:
                after = channel[i][1]
                i += 1
            bookings.append((after, after + ns))
            return after + ns

        critical = None
        occupied = Counter(cut.get("retained", {}))
        inventory = cut.get("physical")
        projected = Counter()
        space = Counter()
        lane_peak = {}
        for active_key, r in cut.get("reservations", {}).items():
            for h, amount in r.get("charge", {}).items():
                occupied[h] += amount["retained"]
                lane_peak[active[active_key], h] = amount["temporary"]
                space[h] += amount["temporary"]
        claims = 0
        lost_work = 0
        waits = 0
        for key in jobs:
            t = graph[key]
            if t["exclusive"] and barrier is None:
                barrier = max(free.values(), default=start) + sum(
                    cost(x) for x in ("assessment", "sizing", "reference")
                )
            after = max([ends.get(p, 0) for p in t["parents"]] + [barrier or 0])
            first = key[:3]
            if t.get("audits"):
                after = max(after, reference.get(first, 0))
            if t["exclusive"]:
                t = t | {"prior": cut.get("replacements", {}).get(key)}
                if t["prior"] and not 1 <= cut.get("disturbances", {}).get(key, 0) <= 2:
                    missing[t["profile"]] += 1
                    reasons["ineligible replacement"] += 1
                    continue
            groups = partial.get(key, t["groups"])
            binding = cut.get("reservations", {}).get(key)
            running = active.get(key)
            if running and binding:
                # The active segment is inseparable from its original reservation.
                release = max(0, binding["collect_until"] - at)
                held = [
                    n
                    for n in free
                    if n == running
                    and not binding.get("captured")
                    or t["exclusive"]
                    and slots[n]["boot"] == binding["boot"]
                ]
                if running not in free and not binding.get("captured"):
                    waits = max(waits, release)
                    lost_work += max(0, at - binding["started"])
                    after = max(after, release)
                    if t["exclusive"]:
                        # Contact loss never establishes a disturbance. Only the
                        # disposition transition can create a replacement task.
                        missing[t["profile"]] += 1
                        reasons["unresolved active timing host"] += 1
                        continue
                else:
                    for n in held:
                        free[n] = max(free[n], release)
                    after = max(after, release)
                    groups = groups[binding["count"] :]
                    if not groups:
                        ends[key] = after
                        if t.get("audits"):
                            reference.setdefault(first, after)
                        if t["family"] == "minimal":
                            for position in t["groups"]:
                                minimal[first, binding["stratum"], position[-1]] = after
                        continue
            if key in cut.get("failed", []):
                continue
            best = None
            obstacles = set()
            for name in free:
                s = slots[name]
                if running and not binding and running in free and name != running:
                    continue
                earliest = after
                if t["family"] == "profile":
                    path = (first, s.get("stratum"), key[-1])
                    if path not in minimal:
                        obstacles.add("unmatched stratum")
                        continue
                    earliest = max(earliest, minimal[path])
                why = reason(t, s, at)
                if why:
                    obstacles.add(why)
                    continue
                owners = (
                    [n for n in free if slots[n]["boot"] == s["boot"]]
                    if t["exclusive"]
                    else [name]
                )
                end = max(earliest, max(free[n] for n in owners))
                additions = Counter()
                temp = Counter()
                count = 0
                price = Counter()
                # Share the calendar until a feasible choice is found.
                calendar = []
                for count, piece in enumerate(segments(t, s, groups), 1):
                    obs = route(t, s, piece)
                    if obs is None:
                        obstacles.add("unmeasured")
                        break
                    total = duration(t | {"groups": piece}, obs, slow)
                    transfer = scale(obs["ns"]["transfer"], obs, slow)
                    publish = scale(obs["ns"]["verification"], obs, slow)
                    work = total - transfer - publish
                    review = cost("approval")
                    if review:
                        end = reserve(calendar, end, review)
                    end = reserve(calendar, end, transfer) + work
                    end = reserve(calendar, end, publish)
                    price.update(
                        approval=review,
                        transfer=transfer,
                        publication=publish,
                        worker=work,
                        audit=scale(obs["ns"]["audit"], obs, slow),
                    )
                    if storage_limits:
                        for host, amounts in storage.charge(s, t).items():
                            if inventory is not None:
                                # Use a measured growth screen only on a matching profile.
                                # A grant cap bounds simultaneous writes, never retained
                                # bytes for thousands of unissued segments.
                                growth = (
                                    inventory.get(host, {})
                                    .get("growth", {})
                                    .get(t["profile"])
                                )
                                if type(growth) is not int or growth <= 0:
                                    obstacles.add("unmeasured storage growth")
                                    break
                                additions[host] += growth
                                temp[host] = max(temp[host], sum(amounts.values()))
                            else:
                                additions[host] += amounts["retained"]
                                temp[host] = max(temp[host], amounts["temporary"])
                        else:
                            continue
                        break
                else:
                    if at + end >= s["until_ns"]:
                        obstacles.add("host cutoff")
                        continue
                    if storage_limits and any(
                        occupied[h]
                        + n
                        + space[h]
                        + max(0, temp[h] - lane_peak.get((name, h), 0))
                        + storage_limits[h]["initial"]
                        + storage_limits[h]["protected"]
                        > storage_limits[h]["limit"]
                        for h, n in additions.items()
                    ):
                        obstacles.add("storage")
                        continue
                    if best is None or end < best[0]:
                        best = (
                            end,
                            name,
                            owners,
                            calendar,
                            count,
                            price,
                            additions,
                            temp,
                        )
            if best is None:
                missing[t["profile"]] += 1
                reasons.update(obstacles or {"no surviving placement"})
                continue
            end, name, owners, chosen, count, price, additions, temp = best
            for window in chosen:
                insort(channel, window)
            demands.update(price)
            claims += count
            occupied.update(additions)
            projected.update(additions)
            for h, n in temp.items():
                extra = max(0, n - lane_peak.get((name, h), 0))
                lane_peak[name, h] = max(lane_peak.get((name, h), 0), n)
                space[h] += extra
            if end >= max(free.values()):
                critical = (key, name)
            ends[key] = end
            if t.get("audits"):
                reference.setdefault(first, end)
            if t["family"] == "minimal":
                for position in t["groups"]:
                    minimal.setdefault(
                        (first, slots[name]["stratum"], position[-1]), end
                    )
            for n in owners:
                free[n] = end
        total = max(free.values(), default=start) + sum(
            cost(x) for x in ("protection", "independent", "reduction", "close")
        )
        if barrier is None:
            total += sum(cost(x) for x in ("assessment", "sizing", "reference"))
        status = "scheduled"
        if missing:
            if reasons["failed obligation"] or reasons["incomplete policy coverage"]:
                status = "coverage impossible"
            elif (
                reasons["unresolved active timing host"]
                or reasons["unknown publication"]
            ):
                status = "pending disposition"
            elif reasons["unmeasured"]:
                status = "unmeasured"
            elif not free:
                status = "no surviving capacity"
            else:
                status = "placement not established"
        return {
            "ns": None if missing else total,
            "unplaced": dict(missing),
            "limiting": critical,
            "lost": loss,
            "state": status,
            "causes": dict(reasons),
            "grants": claims,
            "demand_ns": dict(demands),
            "lost_work_ns": lost_work,
            "wait_ns": waits,
            "retained_bytes": dict(occupied)
            if inventory is None
            else dict(cut["retained"]),
            **(
                {
                    "projected_growth_bytes": dict(projected),
                    "peak_writes_bytes": dict(space),
                    "projected_retained_with_open_reservations": dict(occupied),
                }
                if inventory is not None
                else {}
            ),
            "controller_busy_ns": sum(b - a for a, b in channel),
        }

    losses = [scenario(loss=s) for s in sorted({v["boot"] for v in slots.values()})]
    worst = max(
        losses,
        key=lambda r: (r["ns"] is None, sum(r["unplaced"].values()), r["ns"] or 0),
        default={"ns": None},
    )
    return {"expected": scenario(), "slower_host": scenario(True), "lost_worker": worst}


def committed_wave(doc, graph):
    """Price the proposed lanes and cuts as reserved, never as free choices."""
    from . import storage

    original = doc["cut"]
    if not doc.get("wave"):
        return original
    active = dict(original["running"])
    fixed = dict(original["reservations"])
    io = 0
    for name, offer in sorted(doc["wave"].items()):
        key = offer["key"]
        slot = doc["slots"][name]
        task = graph[key]
        groups = next(
            segments(task, slot, original["partial"].get(key, task["groups"]))
        )
        obs = route(task, slot, groups)
        if not obs:
            raise ValueError("unmeasured wave profile " + task["profile"])
        io += scale(obs["ns"]["transfer"], obs, True)
        live = scale(
            obs["elapsed_ns"] - obs["ns"]["transfer"] - obs["ns"]["verification"],
            obs,
            True,
        )
        require(
            io + live + doc["reserve_ns"] <= offer["work_ns"],
            "wave transfer or service exceeds reservation",
        )
        active[key] = name
        fixed[key] = {
            "started": doc["issued_ns"],
            "stop": offer["stop"],
            "count": len(groups),
            "collect_until": offer["stop"] + offer["collection_ns"],
            "stratum": slot.get("stratum"),
            "charge": storage.charge(slot, task),
            "boot": slot["boot"],
        }
    return original | {"running": active, "reservations": fixed, "issue_ns": io}


def assessment(doc, graph):
    result = forecast(
        graph,
        committed_wave(doc, graph),
        doc["slots"],
        doc["overheads"],
        doc["issued_ns"],
        phase=doc.get("horizon", "complete"),
        storage_limits=doc.get("storage"),
    )
    remaining = {k: r["ns"] for k, r in result.items()}
    clock = doc["scope"]["clock"]
    headroom = clock_limit(clock) - doc["issued_ns"]
    return {
        "scenarios": result,
        "remaining_ns": remaining,
        "headroom_ns": headroom,
        "fit": all(natural(n) and n < headroom for n in remaining.values()),
    }


def preview(doc, graph):
    """Planning arithmetic is never an issue permission."""
    try:
        if doc.get("namespace") != "production":
            raise ValueError("no production measurements")
        if "bounded" in doc:
            raise ValueError("bounded observations only")
        # A planning cut may have no new reservations. It cannot authorize issue.
        result = validate(doc, graph, "production", planning=True)
        result["horizon"] = doc.get("horizon", "complete")
        if result["horizon"] != "complete":
            result["phase_fit"] = result["fit"]
            result["fit"] = None
        if any(n is None for n in result["remaining_ns"].values()):
            result["fit"] = None
        return result
    except (ValueError, TypeError, KeyError) as exc:
        return {"fit": None, "remaining_ns": None, "unmeasured": [str(exc)]}


def fresh(doc, at, current):
    require(
        current == doc["cut_id"] and doc["issued_ns"] <= at < doc["expires_ns"],
        "stale progress or decision",
    )
    if "bounded" in doc:
        require(
            at + doc["reserve_ns"] < doc["bounded"]["stop_ns"], "observation cutoff"
        )
    elif doc.get("purpose", "wave") == "wave":
        require(
            all(natural(n) for n in doc["remaining_ns"].values())
            and at + max(doc["remaining_ns"].values())
            < clock_limit(doc["scope"]["clock"]),
            "insufficient residual time",
        )


def evidence(doc, namespace, *, enrolled=None):
    """Resource qualification does not require the future service duration."""
    clock = doc["scope"]["clock"]

    def timed(record):
        return (
            clock["start_ns"]
            <= record["start_ns"]
            < record["end_ns"]
            <= doc["issued_ns"]
        )

    require(
        doc["slots"] and doc["reserve_ns"] >= clock.get("close_ns", 1),
        "empty capacity or insufficient close reserve",
    )
    capacity(doc["slots"])
    for s in doc["slots"].values():
        require(s["boot"] != "controller", "controller cannot be a worker")
        trial = s["trial"]
        fields(trial, boot=s["boot"], namespace=namespace)
        provider = "google" if namespace == "production" else "development"
        if provider == "google" and enrolled and s["provider"] == "slices":
            host = enrolled["hosts"][s["host_id"]]
            fields(host, provider="slices", role="worker", paid=False, protected=True)
            require(s["cpu"] in host["worker_cpus"], "unallocated SLICES processor")
            provider = "slices"
        fields(
            s,
            provider=provider,
            threads=1,
            role="cpu",
            paid=False,
            protected=True,
        )
        require(
            timed(trial)
            and natural(trial["combined_peak_bytes"])
            and trial["combined_peak_bytes"] <= trial["memory"]
            and s["lease_ns"] >= 10**9
            and natural(s.get("chunk", 1)),
            "uncertified combined capacity",
        )
        for envelope in s["envelopes"].values():
            fields(envelope, trial=digest(trial))
        for profile, r in s["profiles"].items():
            for sample in r["segments"].values() if "segments" in r else [r]:
                fields(
                    sample,
                    boot=s["boot"],
                    runtime=s["runtime"],
                    namespace=namespace,
                    profile=profile,
                    trial=digest(trial),
                )
                require(
                    timed(sample)
                    and sample["end_ns"] - sample["start_ns"] == sample["elapsed_ns"],
                    "route interval",
                )
    for name, r in doc["overheads"].items():
        fields(r, namespace=namespace, phase=name)
        require(
            type(r["pending"]) is int
            and r["pending"] >= 0
            and natural(r["observed_ns"])
            and natural(r["slower_ppm"])
            and r["slower_ppm"] > 10**6,
            "invalid overhead",
        )
        if r.get("bound"):
            # A cap must cover a finite, guarded operation. It is not a measurement.
            pins(r["bound"])
            require(
                name not in ("close", "approval")
                and r["pending"] > 0
                and r["limit_ns"] == r["observed_ns"],
                "unbounded phase",
            )
        else:
            require(
                timed(r) and r["observed_ns"] == r["end_ns"] - r["start_ns"],
                "overhead measurement",
            )
        if not r["pending"]:
            require(
                r["completed"]["phase"] == name
                and clock["start_ns"] <= r["completed"]["at"] <= doc["issued_ns"],
                "unpriced overhead",
            )
    close = doc["overheads"]["close"]
    require(
        close["pending"] and doc["reserve_ns"] == close["observed_ns"],
        "measured close reserve",
    )


def validate(doc, graph, namespace, *, draft=False, planning=False, emit=True):
    from . import storage

    fields(
        doc,
        namespace=namespace,
        plan=digest(graph),
        approved=True,
        units="ns",
        cut_id=digest(doc["cut"]),
    )
    clock = doc["scope"]["clock"]
    require(
        clock["deadline_ns"] == clock["start_ns"] + 120 * 3600 * 10**9
        and clock["start_ns"]
        <= doc["issued_ns"]
        < doc["expires_ns"]
        <= clock_limit(clock)
        and natural(doc["reserve_ns"]),
        "decision interval",
    )
    cut = doc["cut"]
    fields(
        cut,
        capacity=digest(
            {"slots": doc["slots"], "code": doc["code"], "namespace": namespace}
        ),
    )
    evidence(doc, namespace)
    require(
        not set(cut["done"]) & cut["running"].keys()
        and (
            all(t["exclusive"] or k in cut["done"] for k, t in graph.items())
            if cut["assessment"]
            else not any(
                graph[k]["exclusive"] for k in set(cut["done"]) | cut["running"].keys()
            )
        ),
        "phase barrier",
    )
    phase = "recovery" if cut["assessment"] else "diagnosis"
    fields(doc["scope"], stage=phase, namespace=namespace, version=doc["code"])
    keys = set()
    lanes = set()
    profiles = set()
    writers = set()
    charges = [r["charge"] for r in cut["reservations"].values()]
    locked = {
        r["boot"] for k, r in cut["reservations"].items() if graph[k]["exclusive"]
    }
    busy = {r["boot"] for r in cut["reservations"].values()}
    scoped = doc.get("wave", {})
    bounded = "bounded" in doc
    require(
        (scoped or planning) and set(cut["reservations"]) == set(cut["running"]),
        "empty wave or missing reservations",
    )
    for lane, offer in scoped.items():
        key = offer["key"]
        s = doc["slots"][lane]
        t = graph[key] | {"prior": cut["replacements"].get(key)}
        require(
            lane not in cut["running"].values()
            and s["boot"] not in locked
            and key not in keys | set(cut["failed"])
            and key not in cut["done"]
            and key not in cut["running"]
            and t["exclusive"] == bool(cut["assessment"])
            and set(t["parents"]) - {"assessment"} <= cut["done"].keys()
            and not reason(t, s, doc["issued_ns"]),
            "ineligible assignment or duplicate",
        )
        require(
            natural(offer["work_ns"])
            and natural(offer["collection_ns"])
            and offer["stop"] == doc["issued_ns"] + offer["work_ns"]
            and offer["stop"] + offer["collection_ns"] + doc["reserve_ns"]
            < min(s["until_ns"], clock_limit(clock)),
            "reservation exceeds safe close",
        )
        charges.append(storage.charge(s, t))
        if t["exclusive"]:
            if t["prior"]:
                require(
                    t["family"] == "minimal"
                    and 1 <= cut["disturbances"].get(key, 0) <= 2,
                    "unauthorized replacement",
                )
            require(s["boot"] not in busy, "exclusive conflict")
            locked.add(s["boot"])
            scope = doc["scopes"][lane]
            fields(
                scope,
                namespace=namespace,
                host=s["boot"],
                runtime=s["runtime"],
                stratum=s["stratum"],
                assessment=cut["assessment"] if namespace == "production" else None,
                clock=clock if namespace == "production" else None,
                branch="primary",
                model=t["member"].split("/")[1],
            )
            require(s["releases"].get(t["member"]), "no release")
            if t["family"] == "profile":
                require(
                    any(
                        k[:3] == key[:3]
                        and graph[k]["family"] == "minimal"
                        and v == s["stratum"]
                        and any(
                            slot_id[-1] == key[-1]
                            for slot_id in cut["eligible_minimal"][k]
                        )
                        for k, v in cut["strata"].items()
                    ),
                    "no matching minimal",
                )
            if t["audits"] and key[:3] not in cut["references"]:
                require(
                    key[:3] not in writers
                    and not any(k[:3] == key[:3] for k in cut["running"]),
                    "duplicate reference writer",
                )
                writers.add(key[:3])
        keys.add(key)
        profiles.add(t["profile"])
        lanes.add(lane)
    retained = cut["retained"]
    if "settlement" in doc["storage"]["controller"] or "settlement" in cut:
        retained = storage.recovery_balance(doc)
    storage.check(doc["storage"], retained, charges)
    windows = sorted(
        [(r["stop"], r["collect_until"]) for r in cut["reservations"].values()]
        + [(o["stop"], o["stop"] + o["collection_ns"]) for o in scoped.values()]
    )
    require(
        all(end <= start for (_, end), (start, _) in itertools.pairwise(windows)),
        "overlapping collection windows",
    )
    if bounded:
        b = doc["bounded"]
        require(
            doc.get("remaining_ns") is None
            and doc.get("fit") is None
            and len(keys) == len(b["keys"]) == len(profiles) == len(lanes)
            and set(b["keys"]) == keys
            and max(o["stop"] for o in scoped.values())
            <= b["stop_ns"]
            <= doc["expires_ns"],
            "bounded observation eligibility",
        )
    else:
        require(
            doc["horizon"] in (phase, "complete")
            and doc["overheads"]["approval"]["pending"] == 1,
            "decision horizon or latency",
        )
        if doc["horizon"] == "complete":
            require(
                cut["assessment"], "full decision requires closed diagnostic assessment"
            )
            require(
                all(
                    doc["overheads"][k]["pending"]
                    for k in ("independent", "reduction", "protection")
                ),
                "missing final obligations",
            )
        result = assessment(doc, graph)
        if planning and not result["fit"]:
            return result
        if draft and emit:
            print(
                json.dumps(
                    {
                        "horizon": doc["horizon"],
                        "scenarios": result["scenarios"],
                        "headroom_ns": result["headroom_ns"],
                    }
                )
            )
        if draft:
            doc.setdefault("remaining_ns", result["remaining_ns"])
        require(
            planning
            or (result["fit"] and result["remaining_ns"] == doc["remaining_ns"]),
            "unmeasured or infeasible horizon",
        )
        require(
            doc.get("fit") is None
            or doc["horizon"] == "complete"
            and doc["fit"] is True,
            "misleading phase fit",
        )
        for lane, offer in scoped.items():
            task = graph[offer["key"]]
            slot = doc["slots"][lane]
            groups = next(
                segments(task, slot, cut["partial"].get(task["key"], task["groups"]))
            )
            obs = route(task, slot, groups)
            require(
                obs
                and offer["work_ns"] >= duration(task | {"groups": groups}, obs, True)
                and offer["collection_ns"]
                >= scale(obs["ns"]["verification"], obs, True),
                "underpriced assignment",
            )
        if planning:
            return result
    return doc


@lru_cache(maxsize=4)
def _recompute(identity, encoded, namespace):
    doc = json.loads(encoded)
    require(digest(doc) == identity, "decision content")
    return validate(doc, compile_plan(namespace == "development"), namespace)


def independent_window(doc, isolation):
    """Fixed work and close cutoffs for one detached decision, including readback."""
    scope = doc["scope"]
    clock = scope["clock"]
    fields(scope, branch="independent", isolation=digest(isolation))
    fields(isolation, clock=clock, branch="independent")
    require(isolation["issued_ns"] <= doc["issued_ns"], "decision before isolation")
    reserve = doc["reserve_ns"]
    end = min(
        clock_limit(clock),
        isolation["expires_ns"],
        doc["expires_ns"],
        doc["stop_ns"],
        doc.get("bounded", {}).get("stop_ns", doc["stop_ns"]),
    )
    work = doc["issued_ns"] + doc["overheads"]["independent"]["limit_ns"]
    stop = min(work, end - reserve)
    return stop, stop + reserve


def verify(root, scope, decision_id, at, *, live):
    """Reopen an immutable release, an assigned wave or a detached authority."""
    folder = root / "fleet"
    pins(decision_id)
    from . import authority

    single = scope["clock"].get("profile") == authority.PROFILE
    require(single == authority.single(folder), "clock and trust profile disagree")
    detached = single and scope.get("branch") == "independent"
    directory = "detached-decisions/" if detached else "decisions/"
    doc = approved(folder, directory + decision_id)
    require(digest(doc) == decision_id, "decision content")
    fields(doc, namespace="production", code=code(), approved=True, units="ns")
    require(doc["issued_ns"] <= at < doc["expires_ns"], "expired decision")
    if doc.get("purpose") == "wave":
        doc = _recompute(decision_id, encode_json(doc), "production")
        require(scope in doc["scopes"].values(), "different timing scope")
        if live:
            # Job-specific proof is installed before issue. A subsequent wave
            # cannot invalidate an already running timing.
            require(scope["branch"] == "primary", "detached assignment")
        fresh(doc, at, doc["cut_id"])
    else:
        fields(doc, scope=scope, plan=digest(compile_plan()))
        require(
            scope["clock"]["start_ns"] <= doc["issued_ns"]
            and doc["expires_ns"] <= clock_limit(scope["clock"]),
            "authority outside clock",
        )
        if doc["purpose"] == "release":
            require(not live and "model" in scope, "release cannot authorize execution")
        else:
            require(
                doc["purpose"] == "independent"
                and scope["branch"] == "independent"
                and doc["overheads"]["independent"]["pending"] > 0
                and natural(doc["reserve_ns"])
                and doc["reserve_ns"] == doc["overheads"]["close"]["observed_ns"]
                and at + doc["reserve_ns"] < doc["stop_ns"] <= doc["expires_ns"],
                "detached authority",
            )
            close = doc["overheads"]["close"]
            work = doc["overheads"]["independent"]
            fields(close, namespace="production", phase="close")
            fields(work, namespace="production", phase="independent")
            require(
                natural(close["pending"])
                and natural(work["pending"])
                and natural(work["limit_ns"])
                and doc["cut"]["assessment"] == scope["assessment"]
                and doc["cut"]["publication"] == scope["publication"]
                and not doc["cut"]["running"]
                and "R08/1" in doc["cut"]["done"],
                "detached evidence",
            )
            require(
                doc["cut_id"] == digest(doc["cut"])
                and doc["cut"]["assessment"]
                and doc["overheads"]["close"]["end_ns"]
                - doc["overheads"]["close"]["start_ns"]
                == doc["reserve_ns"]
                and scope["clock"]["start_ns"]
                <= doc["overheads"]["close"]["start_ns"]
                < doc["overheads"]["close"]["end_ns"]
                <= doc["issued_ns"]
                and doc["reserve_ns"] >= scope["clock"]["close_ns"]
                and doc["overheads"]["independent"]["limit_ns"] > 0
                and doc["stop_ns"] - doc["issued_ns"]
                >= doc["overheads"]["independent"]["limit_ns"] + doc["reserve_ns"],
                "detached deadline and costs",
            )
            stop, _ = independent_window(doc, approved(folder, "isolation"))
            require(at < stop, "detached work cutoff")
            if single:
                from ..recovery import detached as restored

                if live:
                    from .deadline import writes_before

                    with writes_before(stop):
                        restored.current(folder, doc, decision_id, live=True, at=at)
                else:
                    restored.current(folder, doc, decision_id, live=False, at=at)
            elif live:
                current = approved(folder, "current")
                require(
                    current["decisions"].get(scope["stratum"]) == decision_id
                    and current["cut_id"] == doc["cut_id"]
                    and natural(current["sequence"]),
                    "superseded detached authority",
                )
    return doc


def encode_json(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False)
