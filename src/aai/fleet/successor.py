"""Successor N03 resource qualification and isolated development executors.

This module neither signs nor installs a transition. The existing dispatch and
worker paths continue to require their own original authority and code identity.
"""

import json
import multiprocessing as mp
import os
import resource
import time
from contextlib import contextmanager
from multiprocessing.connection import wait
from pathlib import Path

from ..campaign import limit
from ..design import require
from ..evidence import unique
from ..lineage import digest, fields, pins
from . import authority, budget, graph, policy, storage


def _distinct(cores):
    physical = set()
    for cpu in cores.values():
        require(type(cpu) is int and cpu in os.sched_getaffinity(0), "local affinity")
        root = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        physical.add(
            tuple(
                (root / k).read_text().strip()
                for k in ("physical_package_id", "core_id")
            )
        )
    require(len(physical) == len(cores), "duplicate physical core")


def development(cores, *, memory_bytes, scratch_bytes, until_ns):
    """Select one logical CPU from each distinct local physical core."""
    require(
        cores
        and all(map(budget.natural, (memory_bytes, scratch_bytes, until_ns)))
        and time.time_ns() < until_ns,
        "development limits",
    )
    _distinct(cores)
    return {
        "namespace": "development",
        "until_ns": until_ns,
        "affinity": {k: (v,) for k, v in cores.items()},
        "slots": {k: {"memory": memory_bytes, "scratch": scratch_bytes} for k in cores},
    }


def _engine(pipe, lane, cpu, slot, until, initializer, operation):
    """Each owner is constructed inside its own pinned, short-lived process."""
    os.sched_setaffinity(0, {cpu})
    for key in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
        os.environ[key] = "1"
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    for which, size in (
        (resource.RLIMIT_AS, slot["memory"]),
        (resource.RLIMIT_FSIZE, slot["scratch"]),
    ):
        _, hard = resource.getrlimit(which)
        cap = size if hard == resource.RLIM_INFINITY else min(hard, size)
        resource.setrlimit(which, (cap, cap))
    try:
        worker = initializer(lane)
        journal = worker.journal
        require(
            journal.namespace == "development"
            and worker.case.namespace == "development",
            "development owner required",
        )
        if "members" in slot:
            case = worker.case
            name = f"{case.dataset}/{case.model}/{case.seed}"
            require(
                slot["members"][name] == digest(case.decision["runtime"])
                and slot["admissions"][name] == case.key,
                "unqualified runtime",
            )
        while (item := pipe.recv()) is not None:
            require(
                time.time_ns() < until and os.sched_getaffinity(0) == {cpu},
                "execution envelope",
            )
            result = operation(worker, *item)
            require(
                storage.inventory({"journal": journal.base})["allocated"]
                <= slot["scratch"]
                and time.time_ns() < until,
                "storage or time limit",
            )
            pipe.send((True, result))
    except (
        OSError,
        ValueError,
        RuntimeError,
        TypeError,
        KeyError,
        MemoryError,
        EOFError,
    ) as exc:
        pipe.send((False, f"{type(exc).__name__}: {exc}"))
    finally:
        pipe.close()


@contextmanager
def engines(layout, lanes, initializer, operation):
    """One outstanding package per child. Keep each private owner between waves."""
    fields(layout, namespace="development")
    lanes = tuple(lanes)
    require(lanes and len(set(lanes)) == len(lanes), "duplicate lane")
    cpus = {}
    for name in lanes:
        (cpu,) = layout["affinity"][name]
        cpus[name] = cpu
    until = layout["until_ns"]
    require(time.time_ns() < until, "expired execution")
    _distinct(cpus)
    ctx = mp.get_context("spawn")
    children = {}
    try:
        for name, cpu in cpus.items():
            slot = layout["slots"][name]
            if "members" in slot:
                slot = {**slot, "admissions": layout["admissions"]}
            require(
                all(budget.natural(slot[k]) for k in ("memory", "scratch")), "limits"
            )
            parent, child = ctx.Pipe()
            proc = ctx.Process(
                target=_engine,
                args=(child, name, cpu, slot, until, initializer, operation),
            )
            proc.start()
            child.close()
            children[name] = parent, proc

        def submit(jobs):
            require(
                jobs.keys() <= children.keys() and time.time_ns() < until,
                "lane or deadline",
            )
            pending = {}
            for name, item in jobs.items():
                parent, process = children[name]
                require(process.is_alive() and item is not None, "lost lane")
                parent.send(item)
                pending[parent] = name
            results, failures = {}, {}
            while pending:
                ready = wait(pending, max(0, (until - time.time_ns()) / 1e9))
                if not ready:
                    raise TimeoutError("development execution deadline")
                for pipe in ready:
                    name = pending.pop(pipe)
                    try:
                        ok, result = pipe.recv()
                    except EOFError:
                        ok, result = False, "owner exited"
                    (results if ok else failures)[name] = result
            if failures:
                raise RuntimeError(failures)
            return results

        yield submit
    finally:
        for pipe, proc in children.values():
            try:
                pipe.send(None)
            except OSError:
                pass
            pipe.close()
        for _, proc in children.values():
            proc.join(timeout=max(0, min(1, (until - time.time_ns()) / 1e9)))
            if proc.is_alive():
                proc.kill()
                proc.join()


def execute(layout, jobs, initializer, operation):
    with engines(layout, jobs, initializer, operation) as submit:
        return submit(jobs)


def _host_limits(role, facts, host, seats):
    """Count physical cores, including all cores reachable by protected services."""
    cores = facts["cores"]
    available = set(facts["affinity"])
    require(all(type(cpu) is int and cpu >= 0 for cpu in available), "CPU identity")
    topology = {}
    for cpu in available:
        package, physical, siblings = cores[str(cpu)]
        siblings = set(siblings)
        require(
            cpu in siblings
            and all(str(i) in cores for i in siblings)
            and all(
                core[:2] == [package, physical] and set(core[2]) == siblings
                for key, core in cores.items()
                if int(key) in siblings
            ),
            "inconsistent SMT topology",
        )
        topology[cpu] = (package, physical)
    services = facts["services"]
    require(set(services) | set(seats) <= available, "unavailable affinity")
    service = {topology[c] for c in services}
    requested = {topology[c] for c in seats}
    require(
        len(requested) == len(seats)
        and not requested & service
        and (role != "controller" or service)
        and budget.natural(facts["quota_milli"])
        and (len(requested) + len(service)) * 1000 <= facts["quota_milli"],
        "overlapping cores, service affinity or CPU quota",
    )
    if role == "preparer" and not service:
        pins(facts["admission_fence"])
    for key in ("memory", "scratch", "bandwidth"):
        amount = sum(s[key] for s in seats.values())
        reserve = facts["reserve"][key]
        measured = facts["limits"][key]
        require(
            all(budget.natural(s[key]) for s in seats.values())
            and budget.natural(measured)
            and type(reserve) is int
            and reserve >= int(role != "worker")
            and amount + reserve <= min(measured, host.get(key, measured)),
            f"insufficient {key} after service reserve",
        )
    if role != "controller":
        require(len(seats) + len(service) <= host["width"], "physical width")
        trial = next(iter(seats.values()))["trial"]
        require(
            facts["trial"] == digest(trial)
            and trial["width"] == len(seats)
            and all(trial[k] <= host[k] for k in ("memory", "scratch", "bandwidth")),
            "unmeasured joint placement",
        )
        for cpu, seat in seats.items():
            require(
                seat["core"] == "/".join(map(str, topology[cpu])), "wrong physical core"
            )


def placement(permit, proof, capacity, resources, now_ns, *, bridge=None):
    """Check proposed N03 seats. This planning result is not a signed delegation."""
    fields(proof, **authority.binding(permit), purpose="binding")
    authority.inventory(permit, proof)
    clock = proof["clock"]
    authority.check_clock(clock, permit)
    fields(
        capacity,
        **authority.binding(permit),
        clock=clock,
        binding=digest(proof),
        protected=True,
        paid=False,
        purpose="capacity",
    )
    fields(resources, phase="diagnosis", approved=True, paid=False, protected=True)
    until = resources["until_ns"]
    close = resources["overheads"]["close"]["observed_ns"]
    require(
        capacity["issued_ns"] <= resources["issued_ns"] <= now_ns
        and now_ns + close
        < until
        <= min(limit(clock), permit["hard_ns"], capacity["expires_ns"]),
        "transition interval",
    )
    slots = resources["slots"]
    require(
        set(resources["admissions"])
        == set().union(*(s["members"] for s in slots.values())),
        "unplaced admission",
    )
    jobs = graph.compile_plan(permit["namespace"] == "development")
    require(digest(jobs) == permit["plan"], "changed scientific register")
    profiles = set()
    budget.evidence(
        {
            "scope": {"clock": clock},
            "slots": slots,
            "issued_ns": resources["issued_ns"],
            "overheads": resources["overheads"],
            "reserve_ns": close,
        },
        permit["namespace"],
    )
    prep = permit["hosts"][authority.role(permit, "preparer")]
    active = {}
    roots = [Path(prep["root"])]
    seen = set()
    members = {
        m: r for s in capacity["slots"].values() for m, r in s["members"].items()
    }
    if bridge is None:
        require(
            capacity["admissions"].items() <= resources["admissions"].items(),
            "old admission removed",
        )
    else:
        fields(bridge, schema="aai-bridged-n03-v2", admissions=resources["admissions"])
        require(
            capacity["admissions"].keys() <= resources["admissions"].keys(),
            "old member removed",
        )
    pins(*resources["admissions"].values())
    charges = []
    storage_limits = resources["storage"]
    for boot, row in capacity["storage"].items():
        new = storage_limits[boot]
        require(
            row["initial"] == new["initial"]
            and row["protected"] <= new["protected"]
            and row["limit"] >= new["limit"],
            "lost historical storage protection",
        )
    ceilings = {
        "controller": permit["hosts"][authority.role(permit, "controller")]["storage"]
    }
    for name, s in slots.items():
        identity = s["host_id"]
        h = permit["hosts"][identity]
        boot = proof["boots"][identity]
        ceilings[boot] = h["storage"]
        fields(s, boot=boot, held=False, stratum=None, releases={})
        require(
            name.isidentifier()
            and h["role"] in ("worker", "preparer")
            and s["members"]
            and budget.natural(s["lease_ns"])
            and s["lease_ns"] <= permit["max_lease_ns"]
            and until <= s["until_ns"] <= h["until_ns"],
            "executor identity or horizon",
        )
        if s["runtime"] not in h["runtimes"]:
            # A new worker build needs its own joint trial and explicit operator
            # extension. Its admission must already use that exact runtime.
            require(
                h["role"] == "worker" and s["runtime"] in prep["runtimes"],
                "unregistered build",
            )
            builds = resources["hosts"][identity].get("builds", {})
            require(s["runtime"] in builds, "missing additional runtime qualification")
            extension = builds[s["runtime"]]
            fields(
                extension,
                boot=boot,
                runtime=s["runtime"],
                trial=digest(s["trial"]),
                qualified=True,
                approved=True,
            )
            pins(
                extension["executable"], extension["environment"], extension["readback"]
            )
        for member, runtime in s["members"].items():
            require(
                member in resources["admissions"]
                and members.setdefault(member, runtime) == runtime == s["runtime"],
                "changed member build",
            )
        # Each worker gets its own private grant root, link key and account. A
        # shared host additionally needs measured denial of the service mounts.
        root = Path(s["root"])
        require(
            root.is_absolute()
            and ".." not in root.parts
            and all(
                not root.is_relative_to(r) and not r.is_relative_to(root) for r in roots
            ),
            "overlapping private roots",
        )
        roots.append(root)
        isolation = s["isolation"]
        fields(isolation, services_visible=False, dedicated=True)
        pins(isolation["mount"], isolation["credential"], isolation["denial_test"])
        uid = isolation["uid"]
        tokens = {
            ("owner", identity, uid),
            ("mount", isolation["mount"]),
            ("key", isolation["credential"]),
        }
        require(
            budget.natural(uid)
            and uid not in (permit["dispatcher_uid"], permit["policy_uid"])
            and not seen & tokens,
            "reused service or worker capability",
        )
        seen.update(tokens)
        cpu = s["cpu"]
        seats = active.setdefault(identity, {})
        require(type(cpu) is int and cpu not in seats, "duplicate CPU")
        seats[cpu] = s
        profiles.update(s["envelopes"])
        require(
            set(s["envelopes"])
            == {
                t["profile"]
                for t in jobs.values()
                if not t["exclusive"] and graph.reason(t, s, now_ns) is None
            },
            "unreachable or unregistered profile",
        )
        options = [storage.charge(s, {"profile": p}) for p in s["envelopes"]]
        require(options, "missing charge")
        charges.append(
            {
                b: {k: max(x[b][k] for x in options) for k in ("retained", "temporary")}
                for b in options[0]
            }
        )

    require(profiles == set(resources["windows"]), "missing service envelope")
    for profile in profiles:
        work, collection, transfer = policy._limits(resources, permit, profile)
        require(
            transfer and now_ns + work + collection + close < until,
            "insufficient return and drain time",
        )
    verifier = resources.get("verification")
    options = None
    if verifier:
        identity = authority.role(permit, "controller")
        fields(verifier, readonly=True, writer=False, signing=False, threads=1)
        pins(verifier["denial_test"])
        fields(resources["hosts"][identity], trial=digest(verifier))
        cpus = verifier["cores"]
        require(
            cpus and len(set(cpus)) == len(cpus) and all(type(c) is int for c in cpus),
            "invalid verifier CPU set",
        )
        active[identity] = dict.fromkeys(cpus, verifier)
        retained, temporary = verifier["retained"], verifier["temporary"]
        require(
            budget.natural(retained)
            and budget.natural(temporary)
            and retained + temporary <= len(cpus) * verifier["scratch"],
            "verifier storage",
        )
        charges.append({"controller": {"retained": retained, "temporary": temporary}})
        options = {
            "cores": tuple(cpus),
            "retained_bytes": retained,
            "temporary_bytes": temporary,
            "memory_bytes": verifier["memory"],
        }
    for identity, seats in active.items():
        h = permit["hosts"][identity]
        facts = resources["hosts"][identity]
        fields(
            facts,
            boot=proof["boots"][identity],
            protected=True,
            held=False,
            paid=False,
            protection=h["protection"],
            funding=h["funding"],
        )
        pins(facts["trial"])
        require(
            clock["start_ns"] <= facts["observed_ns"] <= resources["issued_ns"]
            and until <= facts["until_ns"] <= h["until_ns"],
            "stale or unprotected host",
        )
        _host_limits(h["role"], facts, h, seats)
        if h["role"] == "preparer":
            require(
                until + close
                <= facts["sizing_resume_ns"]
                < min(h["until_ns"], permit["prepare_until_ns"]),
                "sizing reservation",
            )
    require(
        set(storage_limits) == set(ceilings)
        and all(v["limit"] <= ceilings[k] for k, v in storage_limits.items()),
        "storage authority",
    )
    peaks = storage.check(storage_limits, resources["retained"], charges)
    return {
        "namespace": permit["namespace"],
        "until_ns": until,
        "slots": slots,
        "admissions": resources["admissions"],
        "affinity": {name: (s["cpu"],) for name, s in slots.items()},
        "verification": options,
        "peaks": peaks,
    }


def _signed(folder, statement, signature, approval, decision):
    """The protected v1 anchors choose both signers, never the incoming JSON."""
    require(authority.single(folder), "single-operator archive required")
    budget.verify_bytes((folder / "operator.pem").read_bytes(), statement, signature)
    doc = json.loads(statement, object_pairs_hook=unique)
    fields(doc, purpose="n03-transition-v2", approved=True, paid=False)
    budget.verify_bytes((folder / "policy.pem").read_bytes(), approval, decision)
    result = json.loads(approval, object_pairs_hook=unique)
    fields(
        result,
        purpose="n03-placement-v2",
        approved=True,
        transition=digest(doc),
        code=doc["code"],
        run=doc["run"],
        namespace=doc["namespace"],
        placement=digest(doc["resources"]),
    )
    return doc


def authorize(
    root,
    statement,
    signature,
    approval,
    decision,
    *,
    source=None,
    timeout=None,
    readers=None,
):
    """Verify an offline candidate against the actual paused archive and running code.

    This is deliberately separate from activation, admission and wave approval.
    Neither a trusted v1 key alone nor these two signatures can start production.
    """
    from .legacy import predecessor, snapshot

    folder = root / "fleet"
    doc = _signed(folder, statement, signature, approval, decision)
    old = authority.activation(folder)
    fields(doc, namespace=old["namespace"], run=old["run"], code=budget.code())
    if old["namespace"] == "production":
        require("google_controller" in old, "unsupported controller")
    if "bridge" in doc:
        from .bridge import qualify

        require(source is not None and readers is not None, "missing replay operands")
        original = predecessor(
            root, source, doc["predecessor_source"], timeout, compare=True
        )
        if old["namespace"] == "production":
            from ..journal import Journal
            from ..sealed import open_case

            roots = {r.journal.base.parents[1] for r in readers.values()}
            require(
                len(roots) == 1 and root not in roots, "separate candidate authority"
            )
            (candidate,) = roots
            j = Journal(candidate, "production")
            admissions = policy._admissions(
                candidate, doc["resources"]["slots"], original["clock"], j
            )
            require(
                authority.recorded(candidate) == original["clock"]
                and admissions == doc["resources"]["admissions"]
                and set(readers) == set(admissions),
                "unconfirmed candidate admissions",
            )
            for member, pin in admissions.items():
                ds, model, seed = member.split("/")
                projection = open_case(candidate, (ds, model, int(seed)))
                require(
                    projection.key == pin == readers[member].case.key,
                    "changed candidate projection",
                )
        fields(doc, prior=original, bridge=qualify(original, readers))
        fields(doc["resources"], retained=original["retained"])
        require(old["code"] != doc["code"], "missing execution transition")
        return placement(
            old,
            budget.approved(folder, "binding"),
            budget.approved(folder, "capacity"),
            doc["resources"],
            time.time_ns(),
            bridge=doc["bridge"],
        )
    if old["namespace"] == "production" or source is not None:
        require(
            source is not None and timeout is not None,
            "missing independent old release",
        )
        fields(doc, prior=predecessor(root, source, doc["predecessor_source"], timeout))
    permit, proof, capacity, prior = snapshot(root)
    fields(doc, namespace=permit["namespace"], run=permit["run"], prior=prior)
    require(doc["code"] != permit["code"], "expected a new execution identity")
    resources = doc["resources"]
    fields(resources, retained=prior["retained"])
    if permit["namespace"] == "production":
        from ..journal import Journal

        require(
            policy._admissions(
                root, resources["slots"], prior["clock"], Journal(root, "production")
            )
            == resources["admissions"],
            "unconfirmed admission or incompatible runtime",
        )
    return placement(permit, proof, capacity, resources, time.time_ns())
