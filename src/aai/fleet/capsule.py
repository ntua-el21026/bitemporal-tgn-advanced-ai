"""Member-only installation from an authenticated admission, without the master archive."""

import gzip
import json
import os
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from .. import admission
from ..design import read_design, require
from ..journal import Journal, atomic
from ..lineage import digest, fields
from ..readback import Event, authenticated, canonical


def seal(root, case):
    """Call only from the issuing process. Retain all original actor IDs for assignment."""
    admission.verify_case(case)
    j = Journal(root, case.namespace)
    target = j.base / "members" / case.key
    target.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (target / "manifest").exists():
        return manifest(j, case.key)
    blob = case.op.dump()
    atomic(target / "state", blob)
    header = {
        "state": [sha256(blob).hexdigest(), len(blob)],
        "decision": case.decision,
        "config": case.op.op.config,
        "catalog": case.catalog,
        "chronology": case.chronology,
        "nodes": case.nodes,
        "warm": len(case.warmup),
        "test": len(case.events),
    }
    del blob
    with NamedTemporaryFile(dir=target, delete=False) as tmp:
        with gzip.GzipFile(fileobj=tmp, mode="wb", mtime=0) as out:
            for seq in (case.warmup, case.events):
                for e in seq:
                    out.write(
                        canonical(
                            [
                                e.eid,
                                e.source,
                                e.destination,
                                e.src,
                                e.dst,
                                e.tick,
                                None if seq is case.warmup else e.feature,
                            ]
                        )
                        + b"\n"
                    )
        tmp.flush()
        os.fsync(tmp.fileno())
    path = target / "events"
    Path(tmp.name).replace(path)
    with path.open("rb") as f:
        header["events"] = [file_digest(f, "sha256").hexdigest(), path.stat().st_size]
    data = canonical(header)
    atomic(target / "manifest", j.sign(data) + data, new=True)
    return header


def manifest(j, key):
    from ..lineage import pins

    pins(key)
    raw = (j.base / "members" / key / "manifest").read_bytes()
    require(j.sign(raw[32:]) == raw[:32], "admission transfer")
    row = json.loads(raw[32:])
    require(digest(row["decision"]) == key, "admission identity")
    return row


def install(j, key, member):
    from .. import operators

    row = manifest(j, key)
    d = row["decision"]
    operators.configure_cpu()
    fields(
        d,
        namespace=j.namespace,
        role="diagnosis",
        member=member.split("/")[:2] + [int(member.split("/")[2])],
        runtime=admission._current(),
        code=admission._implementation(),
    )
    if j.namespace == "production":
        from ..campaign import require_clock

        fields(d, clock=require_clock(j.base.parents[1]))
    case = _restore(j, key, row)
    require(case.key == key, "changed admission")
    return admission.verify_case(case)


def _restore(j, key, row, *, new_clock=None):
    """The authenticated S0 and observations are independent of their envelopes."""
    from .. import operators
    from ..operators import codec
    from ..operators.fingerprints import set_rng

    d = row["decision"]
    namespace = j.namespace
    ds, model, seed = d["member"]
    folder = j.base / "members" / key
    saved = operators._load(authenticated(folder / "state", *row["state"]))
    state = codec.decode(saved["state"])
    op = operators._build(model, ds, seed, row["config"], state["weights"])
    op.import_temporal(state["temporal"])
    set_rng(state["rng"], "cpu")
    frozen = operators.Frozen(op, ds, state["bindings"])
    require(
        frozen.state_hash() == d["initial_state"]
        and frozen.weights_hash == d["weights"]
        and frozen.identity() == saved["pin"] == d["live"]["initial"]
        and frozen._context == saved["context"]
        and frozen.nodes == row["nodes"],
        "installed member",
    )
    warm, test = [], []
    # Authenticate the compressed frame before decoding. The initial features are
    # already present in the authenticated operator, so no second copy is needed.
    import io

    with gzip.GzipFile(
        fileobj=io.BytesIO(authenticated(folder / "events", *row["events"]))
    ) as stream:
        for i, line in enumerate(stream):
            eid, a, b, src, dst, t, features = json.loads(line)
            if i < row["warm"]:
                original = frozen.events[eid]
                require(
                    features is None
                    and (original.src, original.dst, original.tick) == (src, dst, t),
                    "warm input",
                )
                warm.append(Event(eid, a, b, src, dst, t, t, original.feature))
            else:
                test.append(Event(eid, a, b, src, dst, t, t, tuple(features)))
    require(len(warm) == row["warm"] and len(test) == row["test"], "incomplete member")
    if new_clock is not None:
        # The predecessor signs the expected initial state and both complete
        # score-word signatures. Never inherit a time window or probe result.
        live = admission._probe(
            frozen, tuple(test), tuple(row["catalog"]), d["live"]["post_score"][0][1]
        )
        require(
            digest(live) == digest(d["live"]),
            "successor operator or continuation mismatch",
        )
        d = d | {"clock": new_clock, "live": live}
    proof = {
        k: v
        for k, v in d.items()
        if k
        not in ("schema", "design", "namespace", "register", "role", "member", "code")
    }
    case = admission._issue(
        namespace,
        "diagnosis",
        (ds, model, seed),
        frozen,
        tuple(test),
        tuple(warm),
        tuple(row["catalog"]),
        proof,
        read_design(),
        tuple(row["chronology"]),
    )
    return admission.verify_case(case)


def requalify(previous, target, ident, expected):
    """Issue a fresh diagnosis admission from an enrolled predecessor capsule.

    Runs only at the separately authorized preparer under its usual deadline,
    edition lock, runtime, ticket, and exchange protocol. No trained trajectory
    or historical readback is repeated.
    """
    from .. import campaign, sealed
    from ..evidence import read, save
    from ..lineage import pins
    from ..scan import qualification
    from . import authority, preparation

    pins(expected)

    def operation():
        before = Journal(previous, "production")
        after = Journal(target, "production")
        require(
            not before.base.samefile(after.base) and before.secret != after.secret,
            "separate admission journals",
        )
        permit = authority.activation(target / "fleet")
        previous_permit = authority.activation(previous / "fleet")
        clock = campaign.require_clock(target)
        parent = authority.recorded(previous)
        authority.check_clock(parent, previous_permit)
        require(qualification() is not None, "successor scanner required")
        fields(
            permit["continuation"],
            previous_clock=parent,
            predecessor_code=previous_permit["code"],
        )
        fields(
            clock,
            continuation=digest(permit["continuation"]),
            run=parent["run"],
            start_ns=parent["start_ns"],
            deadline_ns=parent["deadline_ns"],
        )
        row = manifest(before, expected)
        decision = row["decision"]
        fields(
            decision,
            member=list(ident),
            clock=parent,
            namespace="production",
            role="diagnosis",
            runtime=admission._current(),
            schema="aai-admission-v1",
        )
        fields(
            sealed._signed(before, sealed._name(before, ident)),
            schema="n03-signed-admission-v1",
            decision=expected,
        )
        require(
            decision == read(admission.decision_path(previous, ident))
            and decision["code"] != admission._implementation(),
            "invalid predecessor admission",
        )
        candidate = _restore(before, expected, row, new_clock=clock)
        require(
            digest(candidate.decision)
            == digest(decision | {"clock": clock, "code": admission._implementation()})
            and candidate.key != expected,
            "changed scientific admission",
        )
        path = admission.decision_path(target, ident)
        require(
            not path.exists() or digest(read(path)) == candidate.key,
            "conflicting candidate admission",
        )
        save(path, candidate.decision)
        sealed.seal_case(target, candidate)
        seal(target, candidate)
        return candidate.decision

    return preparation.compute(target, operation, role="diagnosis")


def _carry_payload(source, destination, descriptor):
    """Reuse only private immutable payloads, never signed envelopes or live ledgers."""
    from ..journal import sync_directory
    from . import deadline, transport

    pin, length = descriptor
    info = source.stat()
    require(
        source.is_file()
        and info.st_uid == os.getuid()
        and not info.st_mode & 0o077
        and info.st_size == length,
        "unsafe carried payload",
    )
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if info.st_dev != destination.parent.stat().st_dev:
        transport.put(destination, authenticated(source, pin, length))
        return
    with source.open("rb") as stream:
        require(
            file_digest(stream, "sha256").hexdigest() == pin, "changed carried payload"
        )
        deadline.check_write()
        transport._link(source, destination)
        require(
            os.path.samestat(info, os.fstat(stream.fileno()))
            and os.path.samestat(info, destination.stat()),
            "payload replaced",
        )
    sync_directory(destination.parent)


def _origin_receipt(origin, journal, ticket, previous, scope, decision, member):
    """Authenticate a single intervening carry or a completed platform check."""
    from .. import sealed
    from ..evidence import read
    from . import authority, budget, preparation, requalification, transport

    ident = tuple(decision["member"])
    directory = origin / "fleet"
    parent = authority.activation(directory)
    source = Journal(origin, "production")
    require(
        not (directory / "revoked").exists()
        and not (directory / "control.sqlite").exists()
        and not (directory / "continuation.json").exists()
        and not (origin / "evidence/pending-import.json").exists()
        and digest(parent) == previous["carry_from"]["activation"]
        and parent["continuation"]["previous_clock"]
        == previous["continuation"]["previous_clock"]
        and preparation._edition(origin) == ticket["edition"],
        "changed admission origin",
    )
    prior = read(admission.decision_path(origin, ident))
    original = authority.recorded(origin)
    authority.check_clock(original, parent)
    fields(prior, clock=original, member=list(ident))
    key = digest(prior)
    fields(sealed._signed(source, sealed._name(source, ident)), decision=key)
    old = budget.approved(directory, "preparer")
    fields(old, clock=original)
    basis = {"scope": digest(old), "edition": ticket["edition"]}
    receipt = preparation._receipt(source, basis, prior)
    raw = transport.receive(source.base / receipt, source.secret)
    expected = digest(decision)
    if member in previous["carry_from"]["members"]:
        record = transport.receive(journal.base / "carry" / expected, journal.secret)
        require(
            previous["carry_from"]["members"][member] == key
            and decision == prior | {"clock": scope["clock"]}
            and digest(decision["runtime"]) in scope["runtimes"]
            and record
            == {
                "schema": "aai-admission-carry-v1",
                "member": member,
                "activation": digest(parent),
                "target": digest(previous),
                "prior": key,
                "decision": expected,
                "ticket": basis,
                "receipt": raw,
            },
            "different intervening admission",
        )
    else:
        check = scope["platform_check"]
        item = check["members"][member]
        fields(item, decision=key, runtime=digest(decision["runtime"]))
        record = transport.receive(journal.base / "probes" / key, journal.secret)
        fields(
            record,
            source=key,
            scope=digest(scope),
            ticket=basis,
            boot=check["boot"],
            decision=expected,
            runtime=decision["runtime"],
        )
        require(
            previous["from_ns"] <= record["at"] < check["until_ns"]
            and requalification._changed(prior, record["runtime"], scope["clock"])
            == decision,
            "different historical platform check",
        )
    return {"origin": raw, "intermediate": record}


def carry(previous, target, ident, expected, *, origin=None):
    """Carry one approved sibling admission before the new controller starts.

    The external preparation receipt belongs to the original decision. Keep it
    distinct from a new preparation and publish the derived decision last.
    """
    import fcntl
    from time import time_ns

    from .. import campaign, sealed
    from ..evidence import read
    from ..journal import encode
    from ..lineage import pins
    from . import authority, budget, deadline, preparation, transport
    from .handoff import _lock

    pins(expected)
    member = "/".join(map(str, ident))
    before = Journal(previous, "production")
    after = Journal(target, "production")
    require(
        not before.base.samefile(after.base) and before.secret != after.secret,
        "separate admission journals",
    )
    folder = target / "fleet"
    permit = authority.activation(folder)
    earlier = authority.activation(previous / "fleet")
    fields(earlier, namespace="production", dispatcher_uid=os.getuid())
    fields(
        permit,
        code=budget.code(),
        **{
            k: earlier[k]
            for k in (
                "namespace",
                "run",
                "plan",
                "operator_sha256",
                "policy_sha256",
                "dispatcher_uid",
                "policy_uid",
                "google_controller",
            )
        },
    )
    authority.controller_ledger(permit, folder)
    fields(
        permit["continuation"],
        previous_clock=earlier["continuation"]["previous_clock"],
        predecessor_code=earlier["continuation"]["predecessor_code"],
    )
    fields(permit["carry_from"], activation=digest(earlier))
    require(
        permit["carry_from"]["members"].get(member) == expected,
        "unapproved sibling admission",
    )
    prior = authority.recorded(previous)
    authority.check_clock(prior, earlier)
    scope, stop, _ = preparation.window(target, controller=True)
    clock = campaign.require_clock(target)
    fields(scope, clock=clock)
    require(clock != prior and time_ns() < stop, "invalid admission window")

    def inactive():
        require(not (folder / "revoked").exists(), "revoked admission authority")
        for root in (previous, target):
            require(
                not (root / "fleet/control.sqlite").exists()
                and not (root / "fleet/continuation.json").exists()
                and not (root / "n04/production/primary/assessment").exists(),
                "admission-only controllers required",
            )

    with (
        _lock(folder / "controller.lock"),
        (previous / "evidence/import.lock").open("rb") as old_lock,
        (target / "evidence/import.lock").open("a") as new_lock,
        deadline.writes_before(stop),
    ):
        for lock in (old_lock, new_lock):
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        inactive()
        old_scope = budget.approved(previous / "fleet", "preparer")
        for j, current in ((before, old_scope), (after, scope)):
            require(
                transport.receive(j.base / "preparer", j.secret) == current,
                "changed preparer",
            )
        edition = preparation._edition(previous)
        require(edition == preparation._edition(target), "changed input edition")
        ticket = {"scope": digest(old_scope), "edition": edition}
        row = manifest(before, expected)
        decision = read(admission.decision_path(previous, ident))
        fields(
            decision,
            member=list(ident),
            clock=prior,
            namespace="production",
            role="diagnosis",
            schema="aai-admission-v1",
            code=admission._implementation(),
        )
        require(
            decision == row["decision"] and digest(decision) == expected,
            "unqualified sibling decision",
        )
        runtime = digest(decision["runtime"])
        if origin is None:
            require(
                runtime in set(old_scope["runtimes"]) & set(scope["runtimes"]),
                "unqualified sibling runtime",
            )
            receipt = preparation._receipt(before, ticket, decision)
            evidence = transport.receive(before.base / receipt, before.secret)
        else:
            require(
                permit["carry_from"]["verified_runtimes"][member] == runtime
                and not (previous / "fleet/revoked").exists(),
                "unapproved historical runtime",
            )
            fields(old_scope, clock=prior)
            with (origin / "evidence/import.lock").open("rb") as lock:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                evidence = _origin_receipt(
                    origin, before, ticket, earlier, old_scope, decision, member
                )
        case = sealed.open_case(previous, ident)
        require(case.key == expected, "changed physical projection")
        fields(
            row,
            nodes=case.nodes,
            warm=len(case.warmup),
            test=len(case.events),
            catalog=list(case.catalog),
            chronology=list(case.chronology),
        )
        witness = sealed._signed(before, sealed._name(before, ident))
        fields(
            witness,
            schema="n03-signed-admission-v1",
            decision=expected,
            nodes=row["nodes"],
            warmup=row["warm"],
            events=row["test"],
            catalog=digest(row["catalog"]),
            chronology=row["chronology"],
        )
        candidate = decision | {"clock": clock}
        key = digest(candidate)
        path = transport.secure(admission.decision_path(target, ident), target)
        require(
            key != expected and (not path.exists() or read(path) == candidate),
            "conflicting admission",
        )
        old = before.base / "members" / expected
        new = after.base / "members" / key
        for name in ("state", "events"):
            _carry_payload(
                transport.secure(old / name, before.base),
                transport.secure(new / name, after.base),
                row[name],
            )

        def publish(path, record):
            body = canonical(record)
            transport.put(transport.secure(path, after.base), after.sign(body) + body)

        publish(new / "manifest", row | {"decision": candidate})
        publish(sealed._name(after, ident), witness | {"decision": key})
        publish(
            after.base / "carry" / key,
            {
                "schema": "aai-admission-carry-v1",
                "member": member,
                "activation": digest(earlier),
                "target": digest(permit),
                "prior": expected,
                "decision": key,
                "ticket": ticket,
                "receipt": evidence,
            },
        )
        inactive()
        require(
            campaign.require_clock(target) == clock
            and preparation._edition(target) == edition,
            "changed admission context",
        )
        transport.put(path, encode(candidate))
        return candidate
