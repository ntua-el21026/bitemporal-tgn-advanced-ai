"""Compile physical work from the immutable scientific register without opening models."""

from bisect import bisect_left
from collections import Counter
from functools import cache, lru_cache
from itertools import groupby

from ..design import read_design, require
from ..lineage import digest
from ..plan import plan, positions
from ..recovery import workload
from ..recovery.commands import batches


@lru_cache(maxsize=2)
def compile_plan(development=False):
    study = read_design()
    units = plan(study)
    graph = {}
    if development:
        # A separate, closed dependency graph for software integration only.
        selected = "collegemsg/M1/27611:original:independent/lower:7614:-"
        units = {
            k: u
            for k, u in units.items()
            if k in (selected, *units[selected].parents)
            or (u.parents == (selected,) and u.family == "isolated")
        }
    for u in units.values():
        calendar = positions(study, u, development)
        groups = [(None, calendar)]
        if u.family == "isolated":
            parent = positions(study, units[u.parents[0]], development)
            groups = []
            for cut, children in groupby(
                calendar, lambda g, parent=parent: bisect_left(parent, g)
            ):
                children = tuple(children)
                for i in range(0, len(children), 8):
                    groups.append((cut, children[i : i + 8]))
            if development:
                groups = [(groups[0][0], groups[0][1][:2])]
        elif u.family in ("catalog", "intervention"):
            groups = [(None, (-1,))]
        for cut, g in groups:
            key = u.key if cut is None else f"{u.key}#{g[0]}"
            graph[key] = {
                "key": key,
                "unit": u.key,
                "member": u.member,
                "parents": list(u.parents),
                "family": u.family,
                "groups": list(g),
                "exclusive": False,
                "profile": "/".join(
                    [u.dataset, u.model, u.family, u.regime, u.variant or "-", str(cut)]
                ),
                "critical": study.spec["streams"][u.dataset]["through_event"]
                * (3 if u.family == "controls" else 2 if u.family == "original" else 1),
            }
    occupied = {r["schedule"]: r["groups"] for r in study.recovery}
    for k, slots in batches().items():
        if development and k != "R02/2":
            continue
        slot = slots[0]
        n = occupied[slot.schedule]
        graph[k] = {
            "key": k,
            "unit": k,
            "member": f"{slot.dataset}/{slot.model}/27611",
            "parents": ["assessment"],
            "family": slot.role,
            "exclusive": True,
            "groups": [s.key for s in slots],
            "audits": [s.audit for s in slots if s.audit],
            "profile": slot.schedule
            + "/"
            + slot.role
            + "/"
            + ("block" if slot.block else slot.policy or "single"),
            "minimum_a": (n - 1) * (n - 2)
            if slot.block or slot.role == "profile" and slot.policy == "A"
            else 0,
            "critical": n,
        }
    return graph


def _isolated_floor(graph, study, units):
    """Minimum applications from group indices and the largest legal delay."""
    parts, depths = Counter(), Counter()
    for task in graph.values():
        if task["family"] != "isolated":
            continue
        u = units[task["unit"]]
        stream = study.spec["streams"][u.dataset]
        require(u.dataset == "collegemsg", "isolated calendar")
        d = (
            0
            if u.regime in study.spec["diagnosis"]["baseline_controls"]
            else stream[u.regime.split("/")[-1]]["d"]
        )
        parent = graph[u.parents[0]]["groups"]
        children = task["groups"]
        r = children[-1]
        cut = bisect_left(parent, r)
        p = parent[cut - 1] if cut else 0
        h = parent[cut] if cut < len(parent) else 0
        charge = {
            "canonical": 2 * r + 3 * max(0, r - d) + max(0, p - d),
            "successor_CA": max(0, h - d),
            "insertions": 2 * sum(max(0, j - p - d) for j in children),
            "continuations": 2 * len(children) * max(0, h - p - d),
        }
        parts.update(charge)
        depths[str(d)] += sum(charge.values())
    return {
        "by_role": dict(parts),
        "by_delay_ticks": dict(depths),
        "total": parts.total(),
    }


def _witness_floor(study):
    """Group and query checks only. The cold oracle and setup are additional."""
    result = {}
    for mode, copies, per_group in (
        ("minimal", 20, 5),
        ("profile", 4, 5),
        ("audit", 24, 11),
    ):
        calls = visits = 0
        for row in study.recovery:
            stream = study.spec["streams"][row["dataset"]]
            n = copies * (per_group * row["groups"] + 2 * row["queries"])
            calls += n
            visits += n * (stream["train"] + stream["validation"])
        result[mode] = {"calls": calls, "warm_entry_visits": visits}
    return result


def structural():
    graph = compile_plan()
    study = read_design()
    groups = [t for t in graph.values() if not t["exclusive"]]
    counts = Counter(t["family"] for t in groups)
    recovery = [t for t in graph.values() if t["exclusive"]]
    occupied = [r["groups"] for r in study.recovery]
    lower = sum((g - 1) * (g - 2) // 2 for g in occupied)
    total = sum(len(t["groups"]) for t in groups if t["family"] == "isolated")
    require(
        len({t["unit"] for t in groups}) == 1342
        and len(groups) == 5522
        and len(recovery) == 88
        and counts["isolated"] == 4290
        and total == 31680
        and counts["dense"] == 110
        and sum(len(t["groups"]) for t in recovery) == 208
        and sum(len(t["audits"]) for t in recovery) == 192
        and sum(t["minimum_a"] for t in recovery) == 12 * lower
        and all(set(t["parents"]) <= graph.keys() for t in groups),
        "incomplete graph",
    )
    units = plan(study)
    for name, assigned in groupby(
        sorted(groups, key=lambda t: t["unit"]), key=lambda t: t["unit"]
    ):
        unit = units[name]
        tasks = list(assigned)
        require(
            all(tuple(t["parents"]) == tuple(unit.parents) for t in tasks),
            "changed dependencies",
        )
        if unit.family == "isolated":
            require(
                tuple(g for t in tasks for g in t["groups"])
                == tuple(positions(study, unit, False)),
                "lost or duplicated child",
            )
    isolated = _isolated_floor(graph, study, units)
    combined = isolated["total"] + 12 * lower
    return workload.inventory(study) | {
        "isolated_application_floor": isolated,
        "isolated_and_A_application_floor": combined,
        "isolated_and_A_minimum_per_second_if_alone": combined / (120 * 3600),
        "recovery_witness_floor": _witness_floor(study),
        "n03_assignments": len(groups),
        "n04_assignments": len(recovery),
        "n03": 1342,
        "primary": counts["original"],
        "primary_queries": study.spec["diagnosis"]["primary_offered_queries"],
        "children": total,
        "child_batches": counts["isolated"],
        "dense": counts["dense"],
        "physical_assignments": len(graph),
        "plan": digest(graph),
        "A_single_lower_bound": lower,
        "A_with_profiles_and_audits": 12 * lower,
        "A_minimum_per_second_if_alone": 12 * lower / (120 * 3600),
        "study_hours": 120,
        "wall_ns": None,
        "fit": None,
    }


def reason(t, slot, at):
    if (
        slot.get("until_ns", 0) <= at
        or not slot.get("protected")
        or slot.get("held")
        or slot.get("paid") is not False
    ):
        return "hold, window or spending"
    if (
        slot["role"] != "cpu"
        or slot["threads"] != 1
        or slot["provider"] not in ("google", "development", "slices")
        or (slot["provider"] == "slices" and t["exclusive"])
    ):
        return "ineligible resource"
    if t["member"] not in slot["members"] or slot["runtime"] != slot["members"].get(
        t["member"]
    ):
        return "numerical class"
    if "allowed" in slot and t["key"] not in slot["allowed"]:
        return "outside bounded qualification"
    if t["exclusive"] and (
        not slot.get("stratum")
        or not slot.get("releases", {}).get(t["member"])
        and slot["provider"] == "google"
    ):
        return "timing qualification"
    if "strata" in t and slot.get("stratum") not in t["strata"]:
        return "matching minimal path"
    if t.get("prior") and slot.get("releases", {}).get(t["member"]) != t["prior"]:
        return "replacement stratum"
    need = slot.get("envelopes", slot["profiles"]).get(t["profile"])
    if not need:
        return "missing resource envelope"
    for field in ("memory", "scratch", "bandwidth"):
        if not 0 < need[field] <= slot[field]:
            return field
    return None


def capacity(slots):
    """Fixed partitions of the measured simultaneous trial, including scratch and transfer."""
    for boot, group in groupby(
        sorted(slots.values(), key=lambda s: s["boot"]), lambda s: s["boot"]
    ):
        group = list(group)
        trial = group[0]["trial"]
        require(
            boot
            and all(s["trial"] == trial for s in group)
            and len(group) <= trial["width"]
            and len({s["core"] for s in group})
            == len({s["cpu"] for s in group})
            == len(group),
            "affinity or combined trial",
        )
        for field in ("memory", "scratch", "bandwidth"):
            require(
                all(type(s[field]) is int and s[field] > 0 for s in group)
                and sum(s[field] for s in group) <= trial[field]
                and trial[field] <= trial["limits"][field],
                "combined " + field,
            )


def _priority(task):
    """Prefer the prespecified controls and their first isolated cuts when ready."""
    if task["member"] in ("collegemsg/M1/27611", "mooc/M1/27611", "mooc/M2/27611"):
        if task["family"] == "controls":
            return 0 if ":no_delay:" in task["key"] else 1
        if task["member"] == "collegemsg/M1/27611":
            if task["family"] == "isolated" and task["groups"][0] in (
                2,
                919,
                1730,
                2654,
                3517,
                4399,
            ):
                return 2 if task["key"].endswith((":7611:-#4399", ":-:-#4399")) else 3
            if task["family"] == "original" and task["key"].endswith(":7611:-"):
                return 4
    return 5


def place(ready, free, busy, at, *, opening=False, timing=None):
    """Maximize distinct bounded choices, then fill remaining compatible capacity.

    N03 uses disjoint slots. N04 occupies whole boots. Neither matching grants
    authority to run a task.
    """
    if not ready:
        return {}, dict.fromkeys(free, "dependencies or authorizations")
    exclusive = ready[0]["exclusive"]
    require(all(t["exclusive"] == exclusive for t in ready), "mixed assessment phases")
    options = {}
    seen = Counter()
    tasks = {}
    causes = {k: Counter() for k in free}
    by_host = {k: s["boot"] if exclusive else k for k, s in free.items()}

    def priority_key(t):
        return (
            _priority(t) if opening else 0,
            t.get("since", at) - t["critical"] * 10**6,
        )

    for t in sorted(ready, key=priority_key):
        edges = {}
        for name, s in free.items():
            why = reason(t, s, at)
            if not why and timing:
                why = timing(t, s)
            if exclusive and s["boot"] in busy:
                why = "reserved host"
            if why:
                causes[name][why] += 1
            else:
                edges.setdefault(by_host[name], name)
        if not edges:
            continue
        # Before the first shared reference, all blocks of that schedule
        # need the same writer. Merge their edges, not their replicates.
        # Only same-profile copies are interchangeable for bounded review.
        shape = (tuple(edges), t.get("reference", t["profile"]))
        if seen[shape] >= len(edges):
            continue
        seen[shape] += 1
        group = t.get("reference", t["key"])
        for h, lane in edges.items():
            options.setdefault(group, {}).setdefault(h, (lane, t))
        tasks.setdefault(group, t)
    order = sorted(
        options,
        key=lambda k: (
            _priority(tasks[k]) if opening else 0,
            len(options[k]),
            tasks[k].get("since", at) - tasks[k]["critical"] * 10**6,
            k,
        ),
    )
    # Each schedule's first writer is a single choice. Its audit profiles
    # are specific to that schedule and all share the same writer constraint.
    profiles = {}
    rank = {k: i for i, k in enumerate(order)}
    for k in order:
        t = tasks[k]
        choices = profiles.setdefault(t.get("reference", t["profile"]), {})
        for h, candidate in options[k].items():
            choices.setdefault(h, candidate)

    width = len(set(by_host.values()))
    match = {}

    def augment(k, visited, candidates):
        def priority(h):
            lane, task = candidates[k][h]
            return (
                h in match,
                rank[task.get("reference", task["key"])],
                free[lane].get("resident") != task["member"],
                h,
            )

        for h in sorted(candidates[k], key=priority):
            if h in visited:
                continue
            visited.add(h)
            if h not in match or augment(match[h], visited, candidates):
                match[h] = k
                return True
        return False

    for profile in profiles:
        if len(match) == width:
            break
        augment(profile, set(), profiles)

    # Convert representatives back to exact tasks or first-writer groups.
    # An augmenting path can move them but cannot remove a matched group.
    for h, profile in match.items():
        t = profiles[profile][h][1]
        match[h] = t.get("reference", t["key"])
    assigned = set(match.values())
    for k in order:
        if len(match) == width:
            break
        if k not in assigned:
            augment(k, set(), options)
    grants = {options[k][h][0]: options[k][h][1]["key"] for h, k in match.items()}
    return grants, {
        name: dict(causes[name]) or "exclusive or all ready work placed"
        for name in free
        if name not in grants
    }


class DiagnosticIndex:
    """Immutable placement edges and downstream service paths for a signed N03 capacity."""

    def __init__(self, jobs, cap):
        self.edges = {}
        for lane, slot in cap["slots"].items():
            for key in slot["allowed"]:
                self.edges.setdefault(key, []).append(lane)
        children = {}
        for key, task in jobs.items():
            if not task["exclusive"]:
                for parent in task["parents"]:
                    children.setdefault(parent, []).append(key)

        self.children = children
        # These estimates order work only. Eligibility, elapsed deadlines,
        # and transfer reservations always use the reviewed ceilings.
        prices = cap.get("standing", {}).get("service_ns")
        estimates = {}
        if prices is not None:
            keys = sorted(k for k, task in jobs.items() if not task["exclusive"])
            require(
                prices["order"] == digest(keys)
                and len(prices["rows"]) == len(keys)
                and all(
                    len(pair) == 2
                    and all(type(n) is int and n >= 0 for n in pair)
                    and sum(pair) > 0
                    for pair in prices["rows"]
                ),
                "incomplete service estimates",
            )
            estimates = dict(zip(keys, prices["rows"], strict=True))

        @cache
        def path(key):
            task = jobs[key]
            terms = cap["windows"].get(task["profile"])
            # Use the graph's event-based priority for still unpriced descendants.
            own = (
                sum(estimates[key])
                if estimates
                else terms["work_ns"]
                if terms
                else task["critical"] * 10**6
            )
            return own + max((path(k) for k in children.get(key, ())), default=0)

        self.order = {
            k: (len(lanes), -len(children.get(k, ())), -path(k))
            for k, lanes in self.edges.items()
        }

    def match(self, jobs, ready, free, timing):
        """Maximize occupied partitions. A move can never evict a preferred task."""
        eligible = {}
        placements = {}
        priority = {}
        siblings = {s["siblings"] for s in free.values() if "siblings" in s}

        def rank(k):
            width, unlock, cost = self.order[k]
            # Promote age in the same units as service. Class scarcity and
            # dependency fan-out do not depend on the names of free lanes.
            reuse = (jobs[k]["unit"], jobs[k]["profile"]) in siblings
            return width, unlock, not reuse, ready[k] + cost, ready[k], k

        def augment(k, visited):
            def preference(lane):
                return (
                    lane in placements,
                    free[lane].get("siblings") != (jobs[k]["unit"], jobs[k]["profile"]),
                    free[lane].get("resident") != jobs[k]["member"],
                    lane,
                )

            for lane in sorted(eligible[k], key=preference):
                if lane in visited:
                    continue
                visited.add(lane)
                if lane not in placements or augment(placements[lane], visited):
                    placements[lane] = k
                    return True
            return False

        for key in sorted(ready.keys() & self.edges.keys(), key=rank):
            if len(placements) == len(free):
                break
            task = jobs[key]
            targets = [
                lane
                for lane in self.edges[key]
                if lane in free
                and key not in free[lane].get("deferred", ())
                and not timing(task, free[lane])
            ]
            if targets:
                eligible[key] = targets
                priority[key] = rank(key)
                augment(key, set())
        return dict(sorted(placements.items(), key=lambda pair: priority[pair[1]]))
