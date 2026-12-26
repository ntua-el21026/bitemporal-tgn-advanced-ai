"""Residual makespan and independent clearance. Durations are non-overlapping ns."""

import json
import subprocess
from collections import Counter
from datetime import datetime
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from ..design import require
from ..evidence import unique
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


def code():
    here = Path(__file__).parent.parent
    return digest(
        [
            producer(),
            {
                str(p.relative_to(here)): sha256(p.read_bytes()).hexdigest()
                for p in here.rglob("*.py")
            },
        ]
    )


def approved(folder, name):
    """The protected public key is provisioned out of band. No signing method here."""
    path = folder / (name + ".json")
    raw = path.read_bytes()
    # Verify exactly the bytes to be consumed even across atomic updates.
    with NamedTemporaryFile() as message:
        message.write(raw)
        message.flush()
        result = subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-verify",
                "-pubin",
                "-inkey",
                str(folder / "reviewer.pem"),
                "-rawin",
                "-in",
                message.name,
                "-sigfile",
                str(path.with_suffix(".sig")),
            ],
            check=False,
            capture_output=True,
            timeout=10,
        )
    require(result.returncode == 0, "independent review signature")
    return json.loads(raw, object_pairs_hook=unique)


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
    require(
        obs["groups"] == len(t["groups"]) or t["family"] == "isolated", "phase geometry"
    )
    # Scale the variable terms of an ordered child batch only. Never prorate
    # startup or a policy block. Leave in-flight work fully reserved until commit.
    fixed = phases["startup"] + phases["transfer"]
    variable = obs["elapsed_ns"] - fixed
    ns = fixed + (variable * len(t["groups"]) + obs["groups"] - 1) // obs["groups"]
    return (ns * obs["slower_ppm"] + 999999) // 1000000 if slow else ns


def forecast(graph, cut, slots, overheads, at):
    """List schedule with real dependency barriers, whole-host locks and explicit outages."""
    capacity(slots)
    require(set(overheads) == set(OVERHEAD), "unmeasured overhead phases")
    for item in overheads.values():
        require(
            natural(item["observed_ns"])
            and natural(item["slower_ppm"])
            and item["slower_ppm"] > 10**6
            and type(item["pending"]) is int
            and item["pending"] >= 0,
            "overhead evidence",
        )
    require(overheads["close"]["pending"] >= 1, "no close reserve")
    done = set(cut["done"])
    active = cut["running"]
    require(
        done <= graph.keys()
        and set(active) <= graph.keys() - done
        and all(
            set(graph[k]["parents"]) - {"assessment"} <= done
            for k in done | active.keys()
        ),
        "invalid progress",
    )
    require(not cut.get("failed"), "unresolved failed obligations")
    if cut.get("assessment"):
        require(
            all(k in done or t["exclusive"] for k, t in graph.items()),
            "premature assessment",
        )
    else:
        require(
            not any(graph[k]["exclusive"] for k in done | active.keys())
            and overheads["assessment"]["pending"],
            "assessment missing",
        )
    order = sorted(
        (k for k in graph if k not in done),
        key=lambda k: (graph[k]["exclusive"], k not in active, -graph[k]["critical"]),
    )
    # Kahn order within each phase, prioritizing the longest available chains.
    import graphlib

    topology = graphlib.TopologicalSorter(
        {k: set(graph[k]["parents"]) - done - {"assessment"} for k in order}
    )
    jobs = sorted(
        topology.static_order(), key=lambda k: (graph[k]["exclusive"], k not in active)
    )

    def scenario(slow=False, loss=None):
        def cost(name):
            r = overheads[name]
            return (
                r["observed_ns"] * r["pending"] * (r["slower_ppm"] if slow else 1000000)
                + 999999
            ) // 1000000

        start = sum(cost(x) for x in ("qualification", "preparation"))
        free = {k: start for k in slots if slots[k]["boot"] != loss}
        reference = {}
        minimal = {}
        for k, stratum in cut.get("strata", {}).items():
            if graph[k]["family"] == "minimal":
                minimal[k[:3], stratum] = start
                reference[k[:3]] = start
        ends = dict.fromkeys(done, 0)
        critical = None
        missing = Counter()
        barrier = None
        for key in jobs:
            t = graph[key]
            if t["exclusive"] and barrier is None:
                barrier = max(free.values(), default=start) + sum(
                    cost(x) for x in ("assessment", "sizing", "reference")
                )
            after = max([ends.get(p, 0) for p in t["parents"]] + [barrier or 0])
            choices = []
            if t["family"] == "isolated" and cut.get("partial", {}).get(key):
                t = t | {"groups": cut["partial"][key]}
            if t["exclusive"]:
                t = t | {"prior": cut.get("replacements", {}).get(key)}
                if t.get("audits"):
                    after = max(after, reference.get(key[:3], 0))
            for name in free:
                s = slots[name]
                if (
                    key in active
                    and name != active[key]
                    and (active[key] in free or t["exclusive"])
                ):
                    continue
                earliest = after
                if t["family"] == "profile":
                    path = (key[:3], s.get("stratum"))
                    if path not in minimal:
                        continue
                    earliest = max(earliest, minimal[path])
                if reason(t, s, at):
                    continue
                obs = s["profiles"][t["profile"]]
                if obs["peak_bytes"] > obs["memory"]:
                    continue
                owners = (
                    [n for n in free if slots[n]["boot"] == s["boot"]]
                    if t["exclusive"]
                    else [name]
                )
                end = max(earliest, max(free[n] for n in owners)) + duration(
                    t, obs, slow
                )
                if at + end <= s["until_ns"]:
                    choices.append((end, name, owners))
            if not choices:
                missing[t["profile"]] += 1
                continue
            end, name, owners = min(choices)
            if end >= max(free.values()):
                critical = (key, name)
            ends[key] = end
            if t.get("audits"):
                reference.setdefault(key[:3], end)
            if t["family"] == "minimal":
                minimal.setdefault((key[:3], slots[name]["stratum"]), end)
            for n in owners:
                free[n] = end
        total = max(free.values(), default=start) + sum(
            cost(x) for x in ("protection", "independent", "reduction", "close")
        )
        if barrier is None:
            total += sum(cost(x) for x in ("assessment", "sizing", "reference"))
        return {
            "ns": None if missing else total,
            "unplaced": dict(missing),
            "limiting": critical,
            "lost": loss,
        }

    losses = [scenario(loss=s) for s in sorted({v["boot"] for v in slots.values()})]
    worst = max(
        losses,
        key=lambda r: (r["ns"] is None, sum(r["unplaced"].values()), r["ns"] or 0),
        default={"ns": None},
    )
    return {"expected": scenario(), "slower_host": scenario(True), "lost_worker": worst}


def assessment(doc, graph):
    result = forecast(
        graph, doc["cut"], doc["slots"], doc["overheads"], doc["issued_ns"]
    )
    remaining = {k: r["ns"] for k, r in result.items()}
    headroom = min(COURSE_END, doc["scope"]["clock"]["deadline_ns"]) - doc["issued_ns"]
    return {
        "scenarios": result,
        "remaining_ns": remaining,
        "headroom_ns": headroom,
        "fit": all(natural(n) and n <= headroom for n in remaining.values()),
    }


def preview(doc, graph):
    """An unsigned calculation can expose gaps but can never confer authority."""
    try:
        if doc.get("namespace") != "production" or any(
            slot.get("provider") != "google" for slot in doc["slots"].values()
        ):
            raise ValueError("no production measurements")
        if "bounded" in doc:
            raise ValueError("bounded observations only")
        result = assessment(doc, graph)
        missing = result["scenarios"]["expected"]["unplaced"]
        if missing:
            result.update(fit=None, unmeasured=sorted(missing))
        return result
    except (ValueError, TypeError, KeyError) as exc:
        return {"fit": None, "remaining_ns": None, "unmeasured": [str(exc)]}


def fresh(doc, at, current):
    require(
        current == doc["cut_id"] and doc["issued_ns"] <= at < doc["expires_ns"],
        "stale progress or decision",
    )
    if "bounded" in doc:
        require(at + doc["reserve_ns"] < doc["bounded"]["stop_ns"], "pilot cutoff")
        return
    require(
        at + max(doc["remaining_ns"].values())
        <= min(COURSE_END, doc["scope"]["clock"]["deadline_ns"]),
        "insufficient residual time",
    )


@lru_cache(maxsize=8)
def _recompute(identity, encoded):
    doc = json.loads(encoded)
    graph = compile_plan()
    fields(
        doc,
        namespace="production",
        plan=digest(graph),
        approved=True,
        units="ns",
        cut_id=digest(doc["cut"]),
    )
    clock = doc["scope"]["clock"]
    capacity(doc["slots"])
    require(
        doc["slots"] and all(s["provider"] == "google" for s in doc["slots"].values()),
        "no generated capacity",
    )
    require(
        doc["reserve_ns"] == doc["overheads"]["close"]["observed_ns"] > 0,
        "recorded close reserve",
    )

    def timed(record):
        return (
            clock["start_ns"]
            <= record["start_ns"]
            < record["end_ns"]
            <= doc["issued_ns"]
        )

    require(
        doc["cut"]["capacity"]
        == digest(
            {"slots": doc["slots"], "code": doc["code"], "namespace": "production"}
        ),
        "different measured capacity",
    )
    for s in doc["slots"].values():
        trial = s["trial"]
        fields(trial, boot=s["boot"], namespace="production")
        require(
            timed(trial)
            and natural(trial["combined_peak_bytes"])
            and trial["combined_peak_bytes"] <= trial["memory"]
            and s["protected"]
            and s["paid"] is False
            and s["threads"] == 1
            and s["role"] == "cpu",
            "uncertified combined capacity",
        )
    close = doc["overheads"]["close"]
    fields(close, namespace="production", phase="close")
    require(
        timed(close) and close["observed_ns"] == close["end_ns"] - close["start_ns"],
        "unmeasured close",
    )
    require(
        natural(doc["reserve_ns"])
        and natural(doc["issued_ns"])
        and natural(doc["expires_ns"]),
        "decision units",
    )
    if "bounded" in doc:
        # Only an independent, finite list of registered first observations.
        # It conveys no forecast or authorization for the remaining population.
        pilot = doc["bounded"]
        keys = pilot["keys"]
        cut = doc["cut"]
        require(
            doc.get("remaining_ns") is None
            and doc.get("fit") is None
            and doc["scope"].get("branch") != "independent"
            and doc["issued_ns"]
            < pilot["stop_ns"]
            <= min(doc["expires_ns"], clock["deadline_ns"], COURSE_END)
            and isinstance(keys, list)
            and keys
            and len(keys) <= len(doc["slots"])
            and len(set(keys)) == len(keys)
            and set(keys) <= graph.keys() - cut["done"].keys() - cut["running"].keys()
            and all(
                graph[k]["exclusive"] == bool(cut["assessment"])
                and set(graph[k]["parents"]) - {"assessment"} <= cut["done"].keys()
                for k in keys
            )
            and len({graph[k]["profile"] for k in keys}) == len(keys),
            "bounded observation eligibility",
        )
        return doc
    for name, r in doc["overheads"].items():
        fields(r, namespace="production", phase=name)
        require(
            timed(r) and r["observed_ns"] == r["end_ns"] - r["start_ns"],
            "overhead measurement",
        )
        if not r["pending"]:
            require(
                r["completed"]
                and r["completed"]["phase"] == name
                and clock["start_ns"] <= r["completed"]["at"] <= doc["issued_ns"],
                "unpriced overhead",
            )
    routes = {t["profile"]: t for t in graph.values()}
    for s in doc["slots"].values():
        for profile, r in s["profiles"].items():
            require(profile in routes, "unknown route")
            duration(routes[profile], r, False)
            fields(
                r,
                boot=s["boot"],
                runtime=s["runtime"],
                namespace="production",
                profile=profile,
            )
            require(
                doc["scope"]["clock"]["start_ns"]
                <= r["start_ns"]
                < r["end_ns"]
                <= doc["issued_ns"]
                and r["end_ns"] - r["start_ns"] == r["elapsed_ns"],
                "unmeasured route interval",
            )
    result = assessment(doc, graph)
    require(
        result["fit"]
        and result["remaining_ns"] == doc["remaining_ns"]
        and doc["reserve_ns"] == doc["overheads"]["close"]["observed_ns"] > 0,
        "incomplete measurement or infeasible plan",
    )
    return doc


def verify(root, scope, decision_id, at, *, live):
    folder = root / "fleet"
    pins(decision_id)
    doc = approved(folder, "decisions/" + decision_id)
    require(digest(doc) == decision_id, "decision content")
    doc = _recompute(decision_id, json.dumps(doc))
    fields(doc, scope=scope, code=code())
    require(
        scope["clock"]["start_ns"] <= doc["issued_ns"] <= at < doc["expires_ns"],
        "invalid decision interval",
    )
    if live:
        current = approved(folder, "current")
        require(
            natural(current["sequence"])
            and current["decisions"].get(scope["stratum"]) == decision_id,
            "superseded decision",
        )
        fresh(doc, at, current["cut_id"])
    else:
        fresh(doc, at, doc["cut_id"])
    return doc
