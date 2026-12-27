"""Requalify unstarted diagnosis members on an explicitly enrolled CPU host."""

import os
from pathlib import Path
from time import time_ns

from .. import admission, campaign, sealed
from ..design import require
from ..evidence import read
from ..journal import Journal, encode, private_dir
from ..lineage import digest, fields, pins
from ..recovery import host
from ..scan import qualification
from . import authority, budget, capsule, deadline, preparation, transport


def supplemental(permit, proof):
    if "platform_check" not in permit:
        return {}
    check = permit["platform_check"]
    identity = check["host"]
    # A short, separate probe boot carries no worker, preparation, or timing
    # authority. Both signatures must cover it before opening any operand.
    if "probe_only" in check:
        worker = check["probe_only"]
        fields(
            worker,
            role="probe",
            protected=True,
            paid=False,
            held=False,
            provider="google",
            identity=identity,
        )
        boot = worker["boot"]
        pins(
            identity,
            boot,
            worker["funding"],
            worker["protection"],
            worker["scanner"],
            worker["unstarted"],
            *worker["runtimes"],
        )
        require(
            identity not in permit["hosts"]
            and identity not in proof["boots"]
            and boot not in proof["boots"].values()
            and worker["until_ns"] <= permit["hard_ns"]
            and worker["scanner"] == permit["numerical_launch"]["scanner"]
            and set(worker["unstarted_members"]) == set(check["members"])
            and set(check["members"]).isdisjoint(
                permit["carry_from"]["verified_runtimes"]
            ),
            "invalid independent probe scope",
        )
    else:
        worker = permit["hosts"][identity]
        fields(worker, role="worker", protected=True, paid=False)
        boot = proof["boots"][identity]
    members = check["members"]
    root = Path(check["root"])
    require(
        "continuation" in permit
        and members
        and root.is_absolute()
        and ".." not in root.parts
        and root != Path("/")
        and permit["from_ns"]
        < check["until_ns"]
        <= min(worker["until_ns"], permit["prepare_until_ns"])
        and not members.keys() & permit["carry_from"]["members"].keys(),
        "invalid platform qualification",
    )
    for item in members.values():
        pins(item["decision"], item["runtime"])
        require(item["runtime"] in worker["runtimes"], "unqualified build")
    return {"platform_check": check | {"boot": boot}}


def _scope(root, controller):
    folder = root / "fleet"
    permit = authority.activation(folder)
    scope = budget.approved(folder, "preparer")
    clock = campaign.require_clock(root)
    fields(scope, namespace="production", clock=clock, approved=True, paid=False)
    region = scope["platform_check"]
    boot = scope["controller"] if controller else region["boot"]
    require(
        permit["code"] == budget.code()
        and boot == host._boot()
        and not (folder / "revoked").exists()
        and time_ns() + clock["close_ns"] < region["until_ns"]
        and not (folder / "control.sqlite").exists(),
        "inactive qualification scope",
    )
    if not controller:
        require(
            root == Path(region["root"]) and not (root / "link.key").exists(),
            "not the approved qualification host",
        )
    return scope, region


def _member(region, ident):
    return region["members"]["/".join(map(str, ident))]


def _changed(decision, runtime, clock):
    # The kernel is part of the decision identity even when every numerical
    # dependency matches. The new S0 and both probes must still agree exactly.
    old = decision["runtime"]
    require(
        set(runtime) == set(old)
        and runtime["platform"] != old["platform"]
        and all(runtime[k] == v for k, v in old.items() if k != "platform"),
        "different numerical class or redundant probe",
    )
    return decision | {"runtime": runtime, "clock": clock}


def _peer(target, scope, region):
    path = private_dir(Path(region["root"]))
    require(
        not path.is_relative_to(target)
        and not target.is_relative_to(path)
        and not (path / "link.key").exists()
        and host._mount(path)["filesystem"] == "nfs4",
        "unisolated platform exchange",
    )
    j = Journal(target, "production")
    secret = j.sign(b"platform-check-v1\0" + encode(scope))
    transport.put(path / "n03/production/authority.key", secret)
    peer = Journal(path, "production")
    require(
        peer.secret == secret and peer.secret != j.secret, "changed platform journal"
    )
    return peer


def stage(previous, target, ident, *, origin=None):
    """The controller authenticates the source, then sends one capsule."""
    scope, region = _scope(target, True)
    base = authority.activation(target / "fleet")["carry_from"]["activation"]
    parent = authority.activation(previous / "fleet")
    require(not (previous / "fleet/revoked").exists(), "revoked admission source")
    old = Journal(previous, "production")
    source = authority.recorded(previous)
    authority.check_clock(source, parent)
    require(
        digest(parent) == base
        and parent["continuation"]["previous_clock"]
        == authority.activation(target / "fleet")["continuation"]["previous_clock"]
        and not (previous / "fleet/control.sqlite").exists(),
        "changed admission source",
    )
    item = _member(region, ident)
    key = item["decision"]
    prior = read(admission.decision_path(previous, ident))
    fields(
        prior,
        clock=source,
        member=list(ident),
        namespace="production",
        role="diagnosis",
        code=admission._implementation(),
    )
    require(
        key == digest(prior) and sealed.open_case(previous, ident).key == key,
        "admission mismatch",
    )
    ticket = {
        "scope": digest(budget.approved(previous / "fleet", "preparer")),
        "edition": preparation._edition(previous),
    }
    if "probe_only" in region:
        member = "/".join(map(str, ident))
        require(
            origin is not None
            and member in parent["carry_from"]["members"]
            and member in region["probe_only"]["unstarted_members"]
            and not (previous / "fleet/continuation.json").exists(),
            "missing carried admission lineage",
        )
        import fcntl

        with (origin / "evidence/import.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            evidence = capsule._origin_receipt(
                origin,
                old,
                ticket,
                parent,
                budget.approved(previous / "fleet", "preparer"),
                prior,
                member,
            )
        derived = Journal(target, "production")
        transport.send(
            derived.base / "probe-source" / key,
            derived.secret,
            {"member": member, "ticket": ticket, "evidence": evidence},
        )
    else:
        preparation._receipt(old, ticket, prior)
    require(
        preparation._edition(target) == ticket["edition"], "changed evidence edition"
    )
    peer = _peer(target, scope, region)
    for name in (*authority.chain(target / "fleet"), "preparer.json", "preparer.sig"):
        transport.put(
            peer.base.parents[1] / "fleet" / name,
            (target / "fleet" / name).read_bytes(),
        )
    transport.relay(Journal(target, "production"), peer, "clock")
    preparation._capsule(old, peer, ident, key)
    transport.put(
        peer.base / "checks" / key, peer.sign(encode(ticket)) + encode(ticket)
    )
    return key


def probe(root, ident):
    """No training, ranking replay, or access to the primary journal key."""
    from .. import operators

    scope, region = _scope(root, False)
    item = _member(region, ident)
    key = item["decision"]
    clock = scope["clock"]
    journal = Journal(root, "production")
    marker = journal.base / "probes" / key
    if marker.is_file():
        return transport.receive(marker, journal.secret)

    def perform():
        require(
            qualification() is not None
            and all(os.environ.get(k) == v for k, v in host._ENV.items()),
            "unqualified platform runtime",
        )
        if "probe_only" in region:
            require(qualification() == region["probe_only"]["scanner"], "probe scanner")
        operators.configure_cpu()
        row = capsule.manifest(journal, key)
        d = row["decision"]
        fields(
            d,
            member=list(ident),
            namespace="production",
            role="diagnosis",
            code=admission._implementation(),
        )
        ticket = transport.receive(journal.base / "checks" / key, journal.secret)
        runtime = admission._current()
        require(digest(runtime) == item["runtime"], "unapproved platform")
        expected = _changed(d, runtime, clock)
        case = capsule._restore(
            journal, key, row | {"decision": expected}, new_clock=clock
        )
        require(
            digest(case.decision) == digest(expected) and case.key == digest(expected),
            "changed admission operands",
        )
        _scope(root, False)
        result = {
            "source": key,
            "decision": case.key,
            "runtime": runtime,
            "ticket": ticket,
            "boot": host._boot(),
            "scope": digest(scope),
            "at": time_ns(),
        }
        transport.send(marker, journal.secret, result, new=True)
        return result

    return deadline.guarded(
        perform, region["until_ns"] - clock["close_ns"], region["until_ns"]
    )


def accept(previous, target, ident):
    """Publish a distinct decision only after validating the exact probe receipt."""
    scope, region = _scope(target, True)
    item = _member(region, ident)
    key = item["decision"]
    require(
        digest(authority.activation(previous / "fleet"))
        == authority.activation(target / "fleet")["carry_from"]["activation"],
        "changed admission authority",
    )
    peer = _peer(target, scope, region)
    result = transport.receive(peer.base / "probes" / key, peer.secret)
    fields(
        result,
        source=key,
        scope=digest(scope),
        boot=region["boot"],
        ticket={
            "scope": digest(budget.approved(previous / "fleet", "preparer")),
            "edition": preparation._edition(target),
        },
    )
    require(not (previous / "fleet/revoked").exists(), "revoked admission source")
    old = Journal(previous, "production")
    d = read(admission.decision_path(previous, ident))
    fields(
        d,
        member=list(ident),
        namespace="production",
        role="diagnosis",
        code=admission._implementation(),
    )
    require(
        digest(d) == key
        and scope["clock"]["start_ns"] <= result["at"] <= time_ns()
        and digest(result["runtime"]) == item["runtime"],
        "unbound probe",
    )
    decision = _changed(d, result["runtime"], scope["clock"])
    changed = digest(decision)
    fields(result, decision=changed)
    derived = Journal(target, "production")
    if "probe_only" in region:
        source = transport.receive(derived.base / "probe-source" / key, derived.secret)
        fields(source, member="/".join(map(str, ident)), ticket=result["ticket"])
        fields(source["evidence"]["intermediate"], decision=key)
        require(
            authority.activation(target / "fleet")["from_ns"]
            <= result["at"]
            < region["until_ns"],
            "outside probe interval",
        )
    _publish(old, derived, ident, key, decision)
    transport.relay(peer, derived, "probes/" + key)
    transport.put(admission.decision_path(target, ident), encode(decision))
    require(sealed.open_case(target, ident).key == changed, "unreadable admission")
    return changed


def _publish(old, derived, ident, key, decision):
    confirmed = sealed._signed(old, sealed._name(old, ident))
    fields(confirmed, schema="n03-signed-admission-v1", decision=key)
    pin = digest(decision)
    row = capsule.manifest(old, key)
    folder = Path("members") / key
    dest = derived.base / "members" / pin
    for name in ("events", "state"):
        capsule._carry_payload(
            transport.secure(old.base / folder / name, old.base),
            transport.secure(dest / name, derived.base),
            row[name],
        )
    for path, body in (
        (dest / "manifest", row | {"decision": decision}),
        (sealed._name(derived, ident), confirmed | {"decision": pin}),
    ):
        raw = encode(body)
        transport.put(path, derived.sign(raw) + raw)
