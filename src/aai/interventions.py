"""Matched order and candidate interventions for the original point schedule.

The positions follow Peppas, Part A v1.3. Only the acquisition functions
call a model. Readers reconstruct effects from private paired observations.
"""

from collections import Counter, defaultdict
from dataclasses import asdict, replace
from statistics import fmean

from .assignment import words
from .design import require
from .evaluation import evaluate, in_band
from .exposure import compare_state, dependency, retrieval_sets
from .lineage import digest
from .outcomes import reduce_probe

ARMS = ("D", "CA")
CHECKPOINTS = ("immediate", "after8", "decision")


def _trial(frame, group):
    u = frame.unit
    require(
        u.dataset in ("wikipedia", "mooc")
        and u.model in ("M1", "M2", "M3")
        and u.training_seed == 27611
        and u.arrival_seed == 7611
        and u.regime
        == "node-correlated/" + ("higher" if u.family == "intervention" else "lower")
        and group in frame.positions,
        "intervention enrollment",
    )
    return {
        "unit": u.key,
        "group": group,
        "tick": frame.tick(group),
        "mapping": frame.prefix,
        "development": frame.dev,
    }


def _full(q, group, catalog):
    """Preserve exhausted samples as ordered layouts, including the last chunk."""
    if set(q.input.candidates) == set(catalog):
        return q
    ids = tuple(
        sorted(
            catalog, key=lambda x: (digest(["n03-full-layout-v1", q.query_id, x]), x)
        )
    )
    chunks = tuple((i, min(i + 32, len(ids))) for i in range(0, len(ids), 32))
    positives = {e.dst for e in group if e.src == q.input.source}
    return replace(
        q,
        input=replace(q.input, candidates=ids, chunks=chunks),
        mask=tuple(v != q.target and v in positives for v in ids),
    )


def _outcome(q, scores):
    observed = evaluate(q, scores)
    return {
        "signs": list(observed.signs),
        "ties": list(observed.tied),
        "rank": observed.rank,
        "rr": observed.reciprocal_rank,
        "reason": observed.reason,
    }


def _score(op, q):
    values, access = op.score(q.input)
    require(not access["writes"], "intervention score write")
    return {"scores": list(values), "access": access, "outcome": _outcome(q, values)}


def _check_answer(q, answer):
    actual = _outcome(q, answer["scores"])
    require(
        not answer["access"]["writes"] and digest(actual) == digest(answer["outcome"]),
        "intervention rank, signs, ties or access",
    )
    return actual


def catalog(case, frame, group, d, ca):
    """Score both layouts independently, even when the MOOC sample is exhaustive."""
    trial = _trial(frame, group)
    require(
        case.catalog == frame.catalog and frame.unit.family == "catalog",
        "candidate intervention",
    )
    result = {"trial": trial, "arms": {}}
    for arm, op in (("D", d), ("CA", ca)):
        pin = op.identity()
        requests = []
        twin = op.fork()
        for q in frame.queries(group):
            full = _full(q, frame.groups[group], frame.catalog)
            pairs = []
            for item in (q, full):
                answer = _score(op, item)
                require(
                    digest(answer) == digest(_score(twin, item)),
                    "detached layout check",
                )
                pairs.append(answer)
            requests.append({"queries": [asdict(q), asdict(full)], "answers": pairs})
        require(pin == op.identity() == twin.identity(), "candidate branch mutated")
        result["arms"][arm] = {"pin": pin, "requests": requests}
    result["rows"] = _catalog_rows(result, frame, group)
    return result


def _catalog_rows(result, frame, group, probe=None):
    require(set(result["arms"]) == set(ARMS), "candidate arms")
    layout = frame.queries(group)
    rows = []
    effects = {}
    for arm in ARMS:
        branch = result["arms"][arm]
        ranks = {k: [] for k in ("sampled", "restricted", "full")}
        changes = outside = common = moved = 0
        if probe:
            primary = probe["arms"][arm]
            require(
                primary["pin"] == branch["pin"], "candidate owner differs from anchor"
            )
        for j, (q, pair) in enumerate(zip(layout, branch["requests"], strict=True)):
            full = _full(q, frame.groups[group], frame.catalog)
            require(
                digest(pair["queries"]) == digest([asdict(q), asdict(full)]),
                "candidate identities, chunks or masks",
            )
            sample, extended = pair["answers"]
            a, b = _check_answer(q, sample), _check_answer(full, extended)
            if probe:
                require(
                    digest([sample["scores"], sample["access"]])
                    == digest([primary["scores"][j], primary["access"][j]]),
                    "sampled scores differ from original",
                )
            index = {x: i for i, x in enumerate(full.input.candidates)}
            matching = [index[v] for v in q.input.candidates]
            require(tuple(full.mask[i] for i in matching) == q.mask, "shared mask")
            narrowed = [extended["scores"][i] for i in matching]
            c = _outcome(q, narrowed)
            if q == full:
                require(digest(sample) == digest(extended), "exhaustive sample control")
            for x, y in zip(sample["scores"], narrowed, strict=True):
                common += 1
                changes += x.hex() != y.hex()
                outside += not in_band(y, x)
            if a["reason"] is None and b["reason"] is None:
                moved += c["rank"] != a["rank"]
                for key, item in zip(ranks, (a, c, b), strict=True):
                    ranks[key].append(item["rank"])
        eligible = len(ranks["sampled"])
        effects[arm] = {
            k: fmean(1 / r for r in v) if v else None for k, v in ranks.items()
        }
        rows.append(
            {
                "dataset": frame.unit.dataset,
                "model": frame.unit.model,
                "group": group,
                "arm": arm,
                "offered": len(layout),
                "eligible": eligible,
                "sampled_size": len(layout[0].input.candidates),
                "full_size": len(frame.catalog),
                "common_positions": common,
                "changed_scores": changes,
                "outside_band": outside,
                "layout_changed": bool(changes),
                "changed_ranks": moved,
                **{k + "_rank": fmean(v) if v else None for k, v in ranks.items()},
            }
        )
    require(
        rows[0]["eligible"] == rows[1]["eligible"], "unmatched candidate eligibility"
    )
    if rows[0]["eligible"]:
        delta = {k: effects["D"][k] - effects["CA"][k] for k in effects["D"]}
        for row in rows:
            row.update(
                sampled_delta=delta["sampled"],
                full_delta=delta["full"],
                layout_effect=delta["restricted"] - delta["sampled"],
                universe_effect=delta["full"] - delta["restricted"],
            )
    return rows


def _original_request(frame, group, post_probe):
    require(
        post_probe["schedule"] == "original"
        and post_probe["phase"] == "post"
        and post_probe["group"] == group
        and digest(post_probe["queries"])
        == digest([asdict(q) for q in frame.queries(group)])
        and tuple(post_probe["catalog"]) == tuple(frame.catalog)
        and post_probe["tick"] == frame.tick(group)
        and all(
            post_probe[k] == getattr(frame.unit, k)
            for k in ("dataset", "model", "training_seed", "arrival_seed", "regime")
        ),
        "original request, cutoff or layout differs",
    )


def check_catalog(result, frame, group, post_probe):
    """Revalidate the common operational comparison before reading its companion."""
    require(
        frame.unit.family == "catalog" and result["trial"] == _trial(frame, group),
        "catalog anchor",
    )
    _original_request(frame, group, post_probe)
    reduce_probe(post_probe)
    rows = _catalog_rows(result, frame, group, post_probe)
    require(digest(result["rows"]) == digest(rows), "candidate reduction changed")
    return rows


def _shared(a, b):
    return not {a.src, a.dst}.isdisjoint((b.src, b.dst))


def selected(events):
    """Find both pairs in one time class without looking at outcomes."""
    for equal in (True, False):
        first = None
        for i in range(len(events) - 10, -1, -1):
            a, b = events[i : i + 2]
            if (a.tick == b.tick) != equal:
                continue
            if first is None:
                first = i
            elif first - i > 1 and _shared(a, b) != _shared(
                events[first], events[first + 1]
            ):
                return first, i
    return ()


def _path(start, tail, layout, split=0):
    """Use one canonical traversal and fork immediately before the later pair."""
    op, twin = start.fork(), start.fork()
    trace, cuts, later = [], {}, None
    checkpoints = {2, 10, len(tail), split + 2, split + 10}
    for j, e in enumerate(tail, 1):
        trace.append([e.eid, op.step(e, trace=True)])
        twin.step(e)
        if j == split:
            later = op.fork()
        if j not in checkpoints:
            continue
        pin = op.identity()
        require(pin == twin.identity(), "swap continuation")
        detached = twin.fork()
        answers = [_score(op, q) for q in layout]
        require(
            digest(answers) == digest([_score(detached, q) for q in layout])
            and pin == op.identity() == detached.identity() == twin.identity(),
            "detached swap score",
        )
        cuts[str(j)] = {"pin": pin, "answers": answers, "state": op.live()}
    return {"trace": trace, "cuts": cuts}, later


def _window(path, offset):
    """Express each canonical checkpoint relative to its own intervention."""
    trace = path["trace"][offset:]
    return {
        "trace": trace,
        "cuts": {str(j): path["cuts"][str(j + offset)] for j in (2, 10, len(trace))},
    }


def _selection(frame, group, available):
    require(
        frame.unit.family == "intervention" and frame.unit.model == "M1", "swap route"
    )
    r = frame.tick(group)
    require(
        [e for e in frame.ordered if e.tick < r and e.available <= r]
        == list(available),
        "noncanonical intervention history",
    )
    return selected(available)


def swaps(case, frame, group, available):
    """Run a canonical branch and two isolated single-swap branches if exposed."""
    trial = _trial(frame, group)
    positions = _selection(frame, group, available)
    if not positions:
        return None
    initial = case.op.identity()
    layout = frame.queries(group)
    result = {
        "trial": trial,
        "initial": initial,
        "queries": [asdict(q) for q in layout],
        "history": words(available),
        "nodes": case.nodes,
        "pairs": [],
    }
    # Reuse the canonical prefix before either intervention. Keep at most
    # one scored path, its twin and a disposable score copy at each cut.
    prefix = case.op.fork()
    first = min(positions)
    for e in available[:first]:
        prefix.step(e)
    canonical, later = _path(prefix, available[first:], layout, max(positions) - first)
    for i in positions:
        start = prefix if i == first else later
        pin = start.identity()
        tail = list(available[i:])
        base = _window(canonical, i - first)
        tail[0], tail[1] = tail[1], tail[0]
        branch, _ = _path(start, tail, layout)
        require(
            pin == start.identity() and initial == case.op.identity(),
            "swap parent changed",
        )
        result["pairs"].append(
            {"position": i, "start": pin, "base": base, "branch": branch}
        )
    result["rows"] = _swap_rows(result, frame, group, available, positions)
    return result


def _verify_update(step, event, events):
    """Check the TGN witness against the retained physical and native records."""
    src, dst = event.src, event.dst
    endpoints = sorted({src, dst})
    before, after = step["before"], step["after"]
    require(
        step["capacity"] == 10 and not step["retrieved"] and not step["lookups"],
        "unexpected TGN insertion",
    )
    reads = defaultdict(set)
    reads["-1"].add("cursor")
    writes = {"-1": {"cursor"}}
    overwritten, maintenance, evictions, expected = [], {}, {}, []
    for n in endpoints:
        key = str(n)
        a, b = before[key], after[key]
        writes[key] = {"memory", "clock", "neighbors", "indexes", "incidence"}
        reads[key].update(("memory", "clock"))
        width = 1 + (src == dst)
        copied = {k: a[k][: 10 - width] for k in ("neighbors", "indexes")}
        maintenance[key] = copied
        require(
            b["incidence"] == a["incidence"] + [event.eid] * width
            and b["neighbors"] == [event.eid] * width + copied["neighbors"]
            and b["indexes"] == [dst if n == src else src] * width + copied["indexes"],
            "inconsistent neighborhood insertion",
        )
        lost = Counter(a["neighbors"]) - Counter(b["neighbors"])
        if lost:
            evictions[key] = list(lost.elements())
    for slot, (role, current) in enumerate((("source", src), ("destination", dst))):
        for n in endpoints:
            key = str(n)
            old = before[key]["messages"][slot]
            incoming = current == n
            identity = event.eid if incoming else old
            require(after[key]["messages"][slot] == identity, "role store transition")
            if incoming:
                writes[key].add("messages." + role)
                if old != -1:
                    overwritten.append({"owner": n, "role": role, "event": old})
            elif old != -1:
                reads[key].add("messages." + role)
            if identity != -1:
                expected.append(
                    (n, role, identity, "incoming" if incoming else "retained")
                )
    rows = step["message_inputs"]
    for row, fields in zip(rows, expected, strict=True):
        n, role, identity, _origin = fields
        require(
            (row["owner"], row["role"], row["event"], row["origin"]) == fields
            and type(row["selected"]) is bool,
            "misattributed role input",
        )
        if identity in events:
            e = events[identity]
            pair = (e.src, e.dst) if role == "source" else (e.dst, e.src)
            require(
                (n, row["peer"]) == pair and row["tick"] == e.tick,
                "wrong message value",
            )
        reads[str(row["peer"])].add("memory")
    for n in endpoints:
        group = [r for r in rows if r["owner"] == n]
        latest = max(r["tick"] for r in group)
        require(
            [r["tick"] for r in group if r["selected"]] == [latest]
            and after[str(n)]["clock"] == latest,
            "inconsistent native aggregation",
        )
    require(
        step["components"] == {k: sorted(v) for k, v in reads.items()}
        and step["reads"] == sorted(int(k) for k in reads if k != "-1")
        and step["write_fields"] == {k: sorted(v) for k, v in writes.items()}
        and step["overwritten"] == overwritten
        and step["maintenance"] == maintenance
        and step["evicted"] == evictions
        and step["potential_messages"]
        == {str(n): ["messages.destination", "messages.source"] for n in endpoints},
        "incorrect intervention access witness",
    )


def _verify_path(path, tail, layout, events):
    require(
        [entry[0] for entry in path["trace"]] == [e.eid for e in tail]
        and set(path["cuts"]) == {"2", "10", str(len(tail))},
        "intervention order or cuts",
    )
    previous, initial = {}, {}
    rng = path["trace"][0][1]["rng_before"]
    for j, ((_, step), e) in enumerate(zip(path["trace"], tail, strict=True), 1):
        require(
            step["rng_before"] == step["rng_after"] == rng
            and set(step["writes"]) == {e.src, e.dst}
            and step["before"]["-1"]["cursor"] + 1 == step["after"]["-1"]["cursor"],
            "changed intervention random stream or update",
        )
        _verify_update(step, e, events)
        # In these bipartite streams the opposite store must be empty.
        require(
            e.src != e.dst
            and all(r["origin"] == "incoming" for r in step["message_inputs"]),
            "unexpected retained role in a bipartite intervention",
        )
        for owner, value in step["before"].items():
            if owner in previous:
                require(previous[owner] == value, "broken update continuation")
            else:
                initial[owner] = value
        previous.update(step["after"])
        if str(j) in path["cuts"]:
            cut = path["cuts"][str(j)]
            require(
                all(cut["state"][k] == v for k, v in previous.items()),
                "changed live checkpoint",
            )
            for q, a in zip(layout, cut["answers"], strict=True):
                _check_answer(q, a)
                expected = {
                    str(n): cut["state"][str(n)]["neighbors"]
                    for n in {q.input.source, *q.input.candidates}
                }
                support, _ = retrieval_sets(a["access"], a["access"])
                require(
                    support == expected.keys()
                    and a["access"]["retrieved"]
                    == {k: v for k, v in expected.items() if v},
                    "unverified intervention retrieval",
                )
    return initial


def _retained(sequence, common):
    counts = common.copy()
    for entry in sequence:
        if counts[entry]:
            counts[entry] -= 1
            yield entry


def neighborhood_changes(reference, branch):
    """Count owners and lost incidences separately, including self contacts.

    Movement induced solely by an insertion or deletion is not a change of
    relative order. A physical interaction can leave while its peer remains.
    """
    counts = dict.fromkeys(
        (
            "ordered_changed",
            "reordered",
            "removed",
            "removals",
            "peer_removals",
            "source_messages",
            "destination_messages",
        ),
        0,
    )
    require(reference.keys() == branch.keys(), "unaligned intervention owners")
    for owner, a in reference.items():
        if owner == "-1":
            continue
        b = branch[owner]
        for j, field in enumerate(("source_messages", "destination_messages")):
            counts[field] += a["messages"][j] != b["messages"][j]
        x, y = [
            list(zip(row["neighbors"], row["indexes"], strict=True)) for row in (a, b)
        ]
        if x == y:
            continue
        counts["ordered_changed"] += 1
        left, right = Counter(x), Counter(y)
        common = left & right
        counts["reordered"] += list(_retained(x, common)) != list(_retained(y, common))
        lost = (left - right).total()
        counts["removed"] += lost > 0
        counts["removals"] += lost
        counts["peer_removals"] += len(set(a["indexes"]) - set(b["indexes"]))
    return counts


def _access_summary(data, base, branch):
    row = {}
    for key, prefix in (
        ("first_changed_read", "first"),
        ("first_owner_read", "first_owner"),
        ("first_global_read", "first_global"),
        ("first_maintenance_read", "first_maintenance"),
    ):
        witness = data[key]
        row[prefix + "_read"] = witness["fields"] if witness else []
        for field in ("position", "read_owners", "affected_owners"):
            row[prefix + "_" + field] = witness[field] if witness else None
        row[prefix + ("_read_after" if prefix == "first" else "_after")] = (
            witness["after"] if witness else None
        )
    messages = [r for _, step in branch for r in step["message_inputs"]]
    retained = [r for r in messages if r["origin"] == "retained"]

    def evictions(path):
        return sum(len(v) for _, s in path for v in s["evicted"].values())

    return row | {
        "conflicts": len(data["conflicts"]),
        "owner_conflicts": sum(owner != "-1" for owner, _ in data["conflicts"]),
        "potential_conflicts": len(data["potential_conflicts"]),
        "changed_writes": len(data["changed_writes"]),
        "owner_changed_writes": sum(r["owner"] != -1 for r in data["changed_writes"]),
        "owner_storage_changes": data["owner_storage_changes"],
        "access_affected": len(data["affected_owners"]),
        "storage_changes": data["storage_changes"],
        "overwritten": sum(len(step["overwritten"]) for _, step in branch),
        "message_inputs": len(messages),
        "retained_messages": len(retained),
        "selected_retained": sum(r["selected"] for r in retained),
        "replacements": len(data["replacements"]),
        "evictions": evictions(branch),
        "base_evictions": evictions(base),
    }


def _swap_rows(result, frame, group, available, positions):
    layout = frame.queries(group)
    require(
        digest(result["queries"]) == digest([asdict(q) for q in layout])
        and result["history"] == words(available),
        "intervention input",
    )
    events = {e.eid: e for e in available}
    rows = []
    for i, pair in zip(positions, result["pairs"], strict=True):
        require(pair["position"] == i, "selection changed")
        tail = list(available[i:])
        base, branch = pair["base"], pair["branch"]
        initial = _verify_path(base, tail, layout, events)
        tail[0], tail[1] = tail[1], tail[0]
        other = _verify_path(branch, tail, layout, events)
        require(
            all(initial[k] == other[k] for k in initial.keys() & other.keys()),
            "intervention roots differ",
        )
        require(
            base["trace"][0][1]["rng_before"] == branch["trace"][0][1]["rng_before"],
            "mismatched swap generators",
        )
        first_score = first_rank = None
        branch_rows = []
        for phase, n in zip(CHECKPOINTS, (2, 10, len(tail)), strict=True):
            left, right = base["cuts"][str(n)], branch["cuts"][str(n)]
            data = dependency(base["trace"][:n], branch["trace"][:n])
            divergence = compare_state(
                right["state"],
                left["state"],
                result["nodes"],
                "M1",
                collect_errors=False,
            )
            changed, support = set(), set()
            different = moved = eligible = 0
            for a, b in zip(left["answers"], right["answers"], strict=True):
                owners, changed_owners = retrieval_sets(a["access"], b["access"])
                support.update(owners)
                changed.update(changed_owners)
                different += digest(a["scores"]) != digest(b["scores"])
                if a["outcome"]["reason"] is None:
                    eligible += 1
                    moved += a["outcome"]["rank"] != b["outcome"]["rank"]
            if different and first_score is None:
                first_score = phase
            if moved and first_rank is None:
                first_rank = phase
            branch_rows.append(
                {
                    "dataset": frame.unit.dataset,
                    "model": frame.unit.model,
                    "group": group,
                    "shared": _shared(*tail[:2]),
                    "equal_time": tail[0].tick == tail[1].tick,
                    "checkpoint": phase,
                    "nodes": result["nodes"],
                    "affected": divergence["affected"],
                    "incidence_only": divergence["incidence_only"],
                    "other": divergence["other"],
                    "overlap": divergence["overlap"],
                    **_access_summary(data, base["trace"][:n], branch["trace"][:n]),
                    **neighborhood_changes(left["state"], right["state"]),
                    "message_changes": divergence["components"]["messages"],
                    "retrieval_support": len(support),
                    "retrieval_changes": len(changed) if support else None,
                    "offered": len(layout),
                    "eligible": eligible,
                    "score_changed": different,
                    "rank_changed": moved,
                }
            )
        for row in branch_rows:
            row.update(first_score=first_score, first_rank=first_rank)
        rows.extend(branch_rows)
    require(
        result["pairs"][0]["base"]["cuts"][str(len(available) - positions[0])]["pin"]
        == result["pairs"][1]["base"]["cuts"][str(len(available) - positions[1])][
            "pin"
        ],
        "canonical continuations disagree",
    )
    return rows


def _check_baselines(result, frame, group, post_probe):
    """Bind both windows to the verified original chronological answer.

    The intermediate cuts need not end at a registered decision. Only the
    final baseline contains the entire available history for this request.
    """
    _original_request(frame, group, post_probe)
    ca = post_probe["arms"]["CA"]
    require(
        result["nodes"] == post_probe["nodes"]
        and result["history"] == post_probe["history"]["A"] == ca["history"],
        "swap history differs from parent",
    )
    expected = digest([ca["state"], ca["scores"], ca["access"]])
    for pair in result["pairs"]:
        path = pair["base"]
        end = path["cuts"][str(len(path["trace"]))]
        require(
            end["pin"] == ca["pin"]
            and digest(
                [
                    end["state"],
                    [r["scores"] for r in end["answers"]],
                    [r["access"] for r in end["answers"]],
                ]
            )
            == expected,
            "canonical swap baseline differs from parent CA",
        )


def check_swaps(result, frame, group, available, post_probe=None):
    positions = _selection(frame, group, available)
    if not positions:
        require(result is None, "no qualifying adjacent pairs")
        return []
    require(
        result is not None and result["trial"] == _trial(frame, group),
        "missing intervention",
    )
    rows = _swap_rows(result, frame, group, available, positions)
    if post_probe is None:
        # Standalone mechanism examples have no parent or registered estimate.
        require(frame.dev and not frame.unit.parents, "missing original swap anchor")
    else:
        _check_baselines(result, frame, group, post_probe)
    require(digest(rows) == digest(result["rows"]), "intervention reduction changed")
    return rows
