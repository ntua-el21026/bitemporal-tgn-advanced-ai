"""Matched order and candidate interventions for the original point schedule.

The positions follow Peppas, Part A v1.3. Only the acquisition functions
call a model. Readers reconstruct effects from private paired observations.
"""

from dataclasses import asdict, replace
from statistics import fmean

from .assignment import words
from .design import require
from .evaluation import evaluate, in_band
from .exposure import compare_state, dependency, read_fields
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


def check_catalog(result, frame, group, post_probe):
    """Revalidate the common operational comparison before reading its companion."""
    require(
        frame.unit.family == "catalog"
        and result["trial"] == _trial(frame, group)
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
        "catalog anchor",
    )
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


def _verify_path(path, tail, layout):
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
    return initial


def _owner_read(reference, branch):
    """Retain the first owner read separately from changes in the global cursor."""
    base = dict(reference)
    for j, (eid, right) in enumerate(branch):
        left = base[eid]
        a, b = read_fields(left), read_fields(right)
        for owner, field in sorted(a | b):
            if owner == "-1":
                continue
            if (owner, field) not in a & b or left["before"][owner][field] != right[
                "before"
            ][owner][field]:
                return field, max(0, j - 1)
    return "none", None


def _swap_rows(result, frame, group, available, positions):
    layout = frame.queries(group)
    require(
        digest(result["queries"]) == digest([asdict(q) for q in layout])
        and result["history"] == words(available),
        "intervention input",
    )
    rows = []
    for i, pair in zip(positions, result["pairs"], strict=True):
        require(pair["position"] == i, "selection changed")
        tail = list(available[i:])
        base, branch = pair["base"], pair["branch"]
        initial = _verify_path(base, tail, layout)
        tail[0], tail[1] = tail[1], tail[0]
        other = _verify_path(branch, tail, layout)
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
                right["state"], left["state"], result["nodes"], "M1"
            )
            different = moved = eligible = 0
            for a, b in zip(left["answers"], right["answers"], strict=True):
                different += digest(a["scores"]) != digest(b["scores"])
                if a["outcome"]["reason"] is None:
                    eligible += 1
                    moved += a["outcome"]["rank"] != b["outcome"]["rank"]
            if different and first_score is None:
                first_score = phase
            if moved and first_rank is None:
                first_rank = phase
            first = data["first_changed_read"]
            field, after = _owner_read(base["trace"][:n], branch["trace"][:n])
            count = next(
                (
                    max(0, j - 1)
                    for j, (eid, _) in enumerate(branch["trace"][:n])
                    if first and first["event"] == eid
                ),
                None,
            )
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
                    "first_read": first["field"] if first else "none",
                    "first_read_after": count,
                    "first_owner_read": field,
                    "first_owner_after": after,
                    "message_changes": divergence["components"]["messages"],
                    "displaced_neighbors": divergence["components"]["neighbors"],
                    "conflicts": len(data["conflicts"]),
                    "changed_writes": len(data["changed_writes"]),
                    "replacements": len(data["replacements"]),
                    "evictions": sum(
                        len(v)
                        for _, s in branch["trace"][:n]
                        for v in s["evicted"].values()
                    ),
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


def check_swaps(result, frame, group, available):
    positions = _selection(frame, group, available)
    if not positions:
        require(result is None, "no qualifying adjacent pairs")
        return []
    require(
        result is not None and result["trial"] == _trial(frame, group),
        "missing intervention",
    )
    rows = _swap_rows(result, frame, group, available, positions)
    require(digest(rows) == digest(result["rows"]), "intervention reduction changed")
    return rows
