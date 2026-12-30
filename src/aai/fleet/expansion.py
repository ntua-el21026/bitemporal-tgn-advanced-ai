"""Additional, measured diagnostic routes under an operating certificate.

The activation and base enrollment are immutable. Each co-signed allocation
carries the cumulative additional host evidence, scoped to N03 alone.
"""

import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from ..design import require
from ..evidence import unique
from ..lineage import digest, fields, pins
from . import budget, graph, numerics


def _slices(entry, grants, usage):
    """Charge the full VM against one co-signed research grant across all sites."""
    h, grant = entry["host"], entry.get("allocation")
    require(isinstance(grant, dict), "missing SLICES allocation")
    fields(grant, purpose="slices-n03", approved=True, paid=False)
    project = grant["project"]
    pins(project, grant["authorization"], entry["data_permission"])
    fields(entry, eligibility=digest(grant))
    require(
        grants.setdefault(("project", project), entry["eligibility"])
        == entry["eligibility"]
        and grants.setdefault(("authorization", grant["authorization"]), project)
        == project
        and budget.natural(grant["from_ns"])
        and budget.natural(grant["until_ns"])
        and budget.natural(entry["provider_until_ns"])
        and budget.natural(entry["stop_ns"])
        and budget.natural(entry["observed_ns"])
        and grant["from_ns"] <= entry["observed_ns"]
        and entry["stop_ns"] <= min(grant["until_ns"], entry["provider_until_ns"]),
        "inconsistent or expired SLICES allocation",
    )
    limits, background, assigned = (
        grant["limits"],
        grant["background"],
        entry["resources"],
    )
    require(
        limits.keys()
        == background.keys()
        == assigned.keys()
        == {"instances", "vcpus", "memory_bytes", "storage_bytes"},
        "incomplete SLICES allocation",
    )
    for key, amount in assigned.items():
        other = background[key]
        require(
            budget.natural(amount)
            and budget.natural(limits[key])
            and type(other) is int
            and other >= 0
            and usage[project, key] + other + amount <= limits[key],
            "SLICES project capacity exceeded",
        )
        usage[project, key] += amount
    require(
        assigned["instances"] == 1
        and entry["physical_cores"] <= assigned["vcpus"]
        and budget.natural(entry["effective_millicpus"])
        and 1000 * h["width"]
        <= entry["effective_millicpus"]
        <= 1000 * assigned["vcpus"]
        and h["memory"] <= assigned["memory_bytes"]
        and max(h["storage"], h["scratch"]) <= assigned["storage_bytes"],
        "unmeasured SLICES capacity",
    )
    if h["worker_cpus"]:
        fields(
            entry, scope="n03-worker-and-readback" if h["reader_cpus"] else "n03-worker"
        )
        require(
            entry.get("worker_samples", {}).keys() == entry["templates"].keys()
            and len(entry["templates"]) == len(h["worker_cpus"]),
            "missing SLICES numerical measurement",
        )
    else:
        fields(entry, scope="model-free-readback")
        require(
            not entry["templates"] and not entry.get("worker_samples"),
            "SLICES reader cannot run predictors",
        )


def enroll(permit, inventory, proposal):
    """Apply the second signature's exact roster only to the base N03 split."""
    extra = proposal["expansion"]
    fields(proposal, enrollment=inventory["enrollment"])
    hosts = permit["hosts"].copy()
    boots = inventory["boots"].copy()
    require(extra and not extra.keys() & hosts.keys(), "existing host replacement")
    charged = Counter()
    background = {}
    grants, usage = {}, Counter()
    for identity, entry in extra.items():
        h = entry["host"]
        fields(entry, code=proposal["code"])
        fields(
            h,
            role="worker" if h["worker_cpus"] else "reader",
            protected=True,
            paid=False,
            held=False,
        )
        provider = h["provider"]
        pins(
            identity,
            entry["instance"],
            entry["boot"],
            entry["eligibility"],
            h["funding"],
            h["protection"],
            entry["qualification"],
            *h["runtimes"],
        )
        require(
            identity == digest([provider, entry["instance"]])
            and provider in {"google", "oracle", "slices"}
            and entry["boot"] not in boots.values()
            and entry["observed_ns"] >= proposal["clock"]["start_ns"]
            and entry["observed_ns"]
            <= proposal["issued_ns"]
            < h["until_ns"]
            <= permit["hard_ns"]
            <= entry["stop_ns"]
            and entry["stop_ns"] <= permit["continuation"]["protection_until_ns"]
            and (provider == "slices" or entry["credit_until_ns"] >= entry["stop_ns"])
            and budget.natural(entry["physical_cores"])
            and entry["combined_peak_bytes"] <= h["memory"]
            and budget.natural(entry["combined_peak_bytes"])
            and h["runtimes"]
            and all(
                budget.natural(h[k])
                for k in ("storage", "memory", "bandwidth", "scratch", "width")
            ),
            "unprotected diagnostic addition",
        )
        if provider == "slices":
            _slices(entry, grants, usage)
        elif provider == "oracle":
            # Never grant predictor or recovery access through a reader permit.
            fields(entry, scope="model-free-readback")
            pins(entry["data_permission"])
            require(not h["worker_cpus"], "unapproved cross-provider worker")
        else:
            pins(entry["trial"])
            # Provider quota may exceed the authorized entitlement. Account
            # for concurrently allocated capacity outside this roster too.
            trial = entry["trial"]
            other = background.setdefault(trial, entry["other_vcpus"])
            charged[trial] += entry["allocated_vcpus"]
            require(
                budget.natural(entry["allocated_vcpus"])
                and entry["physical_cores"] <= entry["allocated_vcpus"]
                and type(other) is int
                and other >= 0
                and entry["other_vcpus"] == other
                and other + charged[trial] <= 8,
                "trial capacity exceeded",
            )
        cpus = h["worker_cpus"] + h["reader_cpus"]
        cores = [h["cpu_cores"][str(cpu)] for cpu in cpus]
        require(
            all(type(cpu) is int and cpu >= 0 for cpu in cpus)
            and all(cores)
            and 0 < len(cpus) == len(set(cores)) <= h["width"]
            and entry["physical_cores"] >= h["width"],
            "unqualified physical partition",
        )
        hosts[identity] = h
        boots[identity] = entry["boot"]
    return permit | {"hosts": hosts}, inventory | {"boots": boots}


def _worker(name, slot, template, entry):
    """Replicate an admitted numerical class, never the special AX owner."""
    require(numerics.COMPATIBLE not in template["members"], "additional AX owner")
    h = entry["host"]
    trial = slot["trial"]
    fields(
        slot,
        boot=entry["boot"],
        provider=h["provider"],
        root=str(Path(template["root"]).with_name(name)),
    )
    fields(trial, qualification=entry["qualification"], boot=entry["boot"])
    require(
        h["provider"] in {"google", "slices"}
        and template["provider"] in {"google", "slices"}
        and name.isidentifier()
        and slot["cpu"] in h["worker_cpus"]
        and slot["runtime"] in h["runtimes"]
        and slot["core"] == h["cpu_cores"][str(slot["cpu"])]
        and slot["until_ns"] <= min(template["until_ns"], h["until_ns"])
        and 0 < slot["bandwidth"] <= template["bandwidth"]
        and slot.keys() == template.keys()
        and slot["envelopes"].keys() == template["envelopes"].keys(),
        "unqualified additional worker",
    )
    if h["provider"] == "slices":
        sample = entry["worker_samples"][name]
        pins(sample["expected"])
        fields(
            sample,
            boot=entry["boot"],
            runtime=slot["runtime"],
            trial=digest(trial),
            actual=sample["expected"],
            complete=True,
        )
        require(
            budget.natural(trial["start_ns"])
            and budget.natural(trial["end_ns"])
            and entry["allocation"]["from_ns"]
            <= trial["start_ns"]
            < trial["end_ns"]
            <= entry["observed_ns"],
            "unmeasured SLICES runtime",
        )
    for k in template.keys() - {
        "provider",
        "host_id",
        "boot",
        "core",
        "cpu",
        "root",
        "trial",
        "until_ns",
        "bandwidth",
        "envelopes",
        "profiles",
    }:
        require(template[k] == slot[k], "changed numerical class")
    # Timed profile observations must be remeasured on this boot. The
    # budget verifier checks their timestamps, runtime and new trial digest.
    require(
        slot["profiles"].keys() == template["profiles"].keys(), "changed profile set"
    )
    for profile, original in template["envelopes"].items():
        require(
            slot["envelopes"][profile]
            == original
            | {
                "trial": digest(trial),
                "bandwidth": min(original["bandwidth"], slot["bandwidth"]),
            },
            "changed diagnostic charge",
        )


def _reader(entry, spec, record, classes_by_member):
    h = entry["host"]
    fields(record, endpoint=digest(spec), boot=entry["boot"], complete=True)
    pins(record["transport"], record["isolation"])
    require(
        spec["members"]
        and numerics.COMPATIBLE not in spec["members"]
        and spec["cpu"] in h["reader_cpus"]
        and spec["boot"] == entry["boot"]
        and spec["until_ns"] <= h["until_ns"]
        and record["peak_bytes"] <= record["address_peak_bytes"] <= spec["memory"]
        and budget.natural(record["address_peak_bytes"])
        and budget.natural(record["peak_bytes"])
        and budget.natural(record["transfer_ns"])
        and budget.natural(record["reader_ns"])
        and (not h["worker_cpus"] or 0 < record["overlap_ns"] <= record["reader_ns"]),
        "unqualified verifier",
    )
    members, profiles = set(spec["members"]), set(spec["profiles"])
    classes = {
        r
        for (member, profile), variants in classes_by_member.items()
        if member in members and profile in profiles
        for r in variants
    }
    require(
        classes
        and classes == record["samples"].keys()
        and classes <= set(h["runtimes"]),
        "missing reader runtime",
    )


def routes(old, candidate, proposal):
    """Check all added routes against the exact inherited member and profile map."""
    extra = proposal["expansion"]
    split = candidate["standing"]["capture"]
    before = old["standing"]["capture"].get("readers", [])
    readers = split.get("readers", [])
    require(readers[: len(before)] == before, "changed existing verifier")
    new = readers[len(before) :]
    workers = candidate["slots"].keys() - old["slots"].keys()
    require(workers or new, "empty expansion")
    used = {candidate["slots"][n]["host_id"] for n in workers} | {
        s["host_id"] for s in new
    }
    require(
        used <= extra.keys() and len({s["name"] for s in readers}) == len(readers),
        "missing host evidence or duplicate reader",
    )
    added = set()
    from . import standing

    classes_by_member = standing.reader_classes(candidate["slots"]) if new else {}
    for ident in used:
        entry = extra[ident]
        h = entry["host"]
        lanes = {n: s for n, s in candidate["slots"].items() if s["host_id"] == ident}
        endpoints = {s["name"]: s for s in readers if s["host_id"] == ident}
        require(
            0 <= proposal["issued_ns"] - entry["observed_ns"] < 300 * 10**9
            and lanes.keys() == entry["templates"].keys()
            and endpoints.keys() == entry["readers"].keys()
            and sum(v["memory"] for v in [*lanes.values(), *endpoints.values()])
            <= h["memory"]
            and sorted(h["worker_cpus"]) == sorted(s["cpu"] for s in lanes.values())
            and sorted(h["reader_cpus"])
            == sorted(s["cpu"] for s in endpoints.values()),
            "incomplete endpoint assignment",
        )
        if lanes:
            boot = entry["boot"]
            added.add(boot)
            terms = candidate["storage"][boot]
            external = candidate["standing"]["outside"][boot]
            require(
                boot not in old["storage"]
                and budget.natural(terms["protected"])
                and budget.natural(entry["free"])
                and 0 <= entry["allocated"] <= terms["initial"]
                and 0 <= entry["outside"] <= external
                and terms["initial"] + external + terms["protected"]
                <= terms["limit"]
                <= min(
                    h["storage"], entry["allocated"] + entry["outside"] + entry["free"]
                ),
                "unmeasured diagnostic volume",
            )
        for name, lane in lanes.items():
            _worker(name, lane, old["slots"][entry["templates"][name]], entry)
        for name, spec in endpoints.items():
            record = entry["readers"][name]
            _reader(entry, spec, record, classes_by_member)
        if h["provider"] == "slices":
            measured = {s["runtime"] for s in lanes.values()}
            for record in entry["readers"].values():
                measured.update(record["samples"])
            require(measured == set(h["runtimes"]), "unmeasured SLICES runtime")
    return added, used


def nominate(old, parent, additions, outside):
    """Build unsigned draft inputs from measured endpoints, never from offers."""
    fields(old, allocation=digest(parent))
    roster = parent.get("expansion", {}).copy()
    require(
        additions and not roster.keys() & additions.keys(), "existing diagnostic host"
    )
    cap = deepcopy(old)
    spec = cap["standing"]
    spec["outside"]["controller"] = max(outside, spec["outside"]["controller"])
    for ident, packet in additions.items():
        entry = packet["evidence"]
        boot = entry["boot"]
        roster[ident] = entry
        for name, template in entry["templates"].items():
            require(
                name not in cap["slots"] and name.isidentifier(),
                "duplicate or invalid lane",
            )
            slot = deepcopy(old["slots"][template])
            trial, cpu = packet["trial"], packet["processors"][name]
            width = len(entry["templates"])
            slot.update(
                host_id=ident,
                provider=entry["host"]["provider"],
                boot=boot,
                cpu=cpu,
                trial=trial,
                core=entry["host"]["cpu_cores"][str(cpu)],
                root=str(Path(slot["root"]).with_name(name)),
                until_ns=min(slot["until_ns"], entry["host"]["until_ns"]),
                bandwidth=min(slot["bandwidth"], trial["bandwidth"] // width),
            )
            if slot["profiles"]:
                slot["profiles"] = packet["profiles"][name]
            for envelope in slot["envelopes"].values():
                envelope.update(
                    trial=digest(trial),
                    bandwidth=min(envelope["bandwidth"], slot["bandwidth"]),
                )
            cap["slots"][name] = slot
        if entry["templates"]:
            require(boot not in cap["storage"], "duplicate worker volume")
            cap["storage"][boot] = packet["storage"]
            spec["outside"][boot] = entry["outside"]
        spec["capture"].setdefault("readers", []).extend(packet["endpoints"])
    cap["measurements"] = digest([old["measurements"], additions])
    return cap, {"phase": "expand", "expansion": roster}


def requalify(parent, code, observations):
    """Bind fresh measurements to new software without replacing any host evidence."""
    prior = parent["expansion"]
    pins(code)
    require(
        code != parent["code"] and prior.keys() == observations.keys(),
        "incomplete release requalification",
    )
    roster = {}
    for host, entry in prior.items():
        record = observations[host]
        require(isinstance(record, dict), "missing release requalification")
        fields(entry, code=parent["code"])
        fields(
            record, previous=digest(entry), boot=entry["boot"], code=code, complete=True
        )
        pins(record["qualification"])
        require(
            record["qualification"]
            != entry.get("requalification", entry)["qualification"]
            and budget.natural(record["combined_peak_bytes"])
            and record["combined_peak_bytes"] <= entry["host"]["memory"]
            and record["workers"].keys() == entry["templates"].keys()
            and record["readers"].keys() == entry["readers"].keys()
            and budget.natural(record["start_ns"])
            and budget.natural(record["observed_ns"])
            and parent["issued_ns"] <= record["start_ns"] < record["observed_ns"],
            "unmeasured release requalification",
        )
        roster[host] = entry | {"code": code, "requalification": record}
    return roster


def check_parent(parent, proposal):
    """The roster may only grow. The base enrollment remains the preparer lock."""
    if parent is None:
        require("expansion" not in proposal, "premature expansion")
        return set()
    prior = parent.get("expansion", {})
    current = proposal.get("expansion", {})
    fields(proposal, enrollment=parent["enrollment"])
    require(prior.keys() <= current.keys(), "removed diagnostic host")
    if prior and parent["code"] != proposal["code"]:
        records = {h: current[h].get("requalification") for h in prior}
        prior = requalify(parent, proposal["code"], records)
        require(
            all(
                0 <= proposal["issued_ns"] - r["observed_ns"] < 300 * 10**9
                for r in records.values()
            ),
            "stale release requalification",
        )
    require(
        all(digest(current[h]) == digest(entry) for h, entry in prior.items()),
        "changed diagnostic enrollment",
    )
    added = current.keys() - prior.keys()
    require(
        bool(added) == (proposal["epoch"]["phase"] == "expand")
        and all("requalification" not in current[h] for h in added),
        "unbound placement change",
    )
    return added


def _source(db, obj, runtime, journal):
    """Check the closed producer and its exact physical allocation and lease."""
    from types import SimpleNamespace

    from . import legacy, physical

    cursor = db.execute(
        """select * from attempts where token=? and generation=? and reason is null
           and status in ('accepted','continued') and ended is not null""",
        (obj["token"], obj["generation"]),
    )
    row = cursor.fetchone()
    require(row is not None, "unclosed qualification source")
    row = dict(zip((d[0] for d in cursor.description), row, strict=True))
    g = json.loads(row["grant"], object_pairs_hook=unique)
    fields(
        g,
        generation=obj["generation"],
        token=obj["token"],
        runtime=runtime,
        namespace="production",
        lane=row["lane"],
    )
    fields(g["task"], key=row["id"])
    issue = "issue/" + g["token"]
    if journal is not None:
        proof = physical._read(SimpleNamespace(db=db, journal=journal), issue)
    else:
        stored = db.execute(
            "select body from allocation where id=?", (issue,)
        ).fetchone()
        require(stored is not None, "missing source allocation")
        proof = json.loads(stored[0], object_pairs_hook=unique)
    require(proof and digest(proof) == g["physical"], "different source allocation")
    fields(proof, token=g["token"], generation=g["generation"])
    pins(g["standing"], g["code"], obj["binding"])
    receipt = json.loads(row["receipt"], object_pairs_hook=unique)
    require(not receipt.get("error"), "interrupted qualification source")
    if "launch" in g:
        fields(receipt, launch=g["launch"])
    values = legacy._disposition(
        row, g, {"issued_ns": g["issued_ns"], "expires_ns": g["decision_until"]}
    )
    pins(*values.values())
    return g, {str(k): v for k, v in values.items()}, row


def reconcile(db, old, candidate, parent, proposal, *, journal=None):
    """Match the independent trial outputs to closed, immutable ledger generations."""
    added = check_parent(parent, proposal)
    renewed = set()
    if parent and parent.get("expansion") and parent["code"] != proposal["code"]:
        from . import standing

        renewed = set(parent["expansion"])
        classes = standing.reader_classes(candidate["slots"])
    if added:
        _, used = routes(old, candidate, proposal)
        require(used == added, "additional host outside new enrollment")
    if not added and not renewed:
        return
    specs = {r["name"]: r for r in candidate["standing"]["capture"].get("readers", [])}
    bindings = set()
    for host in added | renewed:
        entry = proposal["expansion"][host]
        evidence = entry
        earliest = 0
        latest = proposal["issued_ns"]
        if host in renewed:
            evidence = entry["requalification"]
            earliest, latest = evidence["start_ns"], evidence["observed_ns"]
            for name, sample in evidence["workers"].items():
                slot = candidate["slots"][name]
                fields(slot, boot=entry["boot"], host_id=host)
                require(
                    digest(slot) == digest(old["slots"][name]),
                    "changed worker placement",
                )
                pins(sample["expected"])
                fields(
                    sample,
                    slot=digest(slot),
                    runtime=slot["runtime"],
                    actual=sample["expected"],
                    complete=True,
                )
        elif entry["host"]["provider"] == "slices":
            earliest, latest = entry["allocation"]["from_ns"], entry["observed_ns"]
        for name, record in evidence["readers"].items():
            spec = specs[name]
            if host in renewed:
                fields(spec, host_id=host)
                fields(entry["readers"][name], endpoint=digest(spec))
                _reader(entry, spec, record, classes)
            for runtime, samples in record["samples"].items():
                require(
                    samples and len({x["token"] for x in samples}) == len(samples),
                    "missing or duplicated independent readback",
                )
                linked = {}
                continuations = []
                for obj in samples:
                    require(
                        obj["binding"] not in bindings, "repeated verification response"
                    )
                    bindings.add(obj["binding"])
                    g, answer, row = _source(db, obj, runtime, journal)
                    task = g["task"]
                    # standing.plan adds two scheduling fields to the frozen task.
                    # Only a full registered diagnostic layout qualifies this route.
                    registered = graph.compile_plan().get(task["key"])
                    since = task.get("since")
                    source = old["slots"][g["lane"]]
                    fields(g, boot=source["boot"], runtime=source["runtime"])
                    key = task["key"], g["generation"]
                    require(key not in linked, "duplicate source generation")
                    linked[key] = (obj, answer, row["status"])
                    if obj.get("warm"):
                        continuations.append((key, g.get("accepted_prefix")))
                    require(
                        g["boot"] != entry["boot"]
                        and source["host_id"] != host
                        and task["key"] in source["allowed"]
                        and registered is not None
                        and not registered["exclusive"]
                        and type(since) is int
                        and 0 <= since <= row["started"]
                        and task == registered | {"since": since, "prior": None}
                        and list(map(int, answer)) == task["groups"][: len(answer)]
                        and task["member"] in spec["members"]
                        and task["profile"] in spec["profiles"]
                        and g.get("admission") == old["admissions"][task["member"]]
                        and answer
                        and digest(g) == obj["grant"]
                        and obj["output"] == digest(answer)
                        and obj["failed"] == {}
                        and max(earliest, row["ended"])
                        <= obj["start_ns"]
                        < obj["end_ns"]
                        <= latest,
                        "mismatched independent readback",
                    )
                for (key, generation), prefix in continuations:
                    prior = linked.get((key, generation - 1))
                    current, output, _ = linked[key, generation]
                    require(
                        prior
                        and prior[2] == "continued"
                        and prior[0]["end_ns"] <= current["start_ns"]
                        and prior[0]["process"] == current["process"]
                        and len(prior[1]) == prefix < len(output)
                        and prior[1].items() <= output.items(),
                        "unmatched continuation qualification",
                    )
                    pins(current["process"])
