"""Run-bound verification. A protected trust anchor selects exactly one profile."""

import json
import subprocess
from functools import lru_cache
from hashlib import sha256
from pathlib import Path

from ..campaign import limit
from ..design import require
from ..evidence import unique
from ..journal import Journal
from ..lineage import digest, fields, pins

PROFILE = "single-operator-v1"
POLICY = "bounded-v1"
CHAIN = (
    "operator.pem",
    "policy.pem",
    "activation.json",
    "activation.sig",
    "binding.json",
    "binding.sig",
)


def single(folder):
    # The trust directory is provisioned out of band. Never try another key.
    selected = (folder / "operator.pem").exists()
    require(
        selected == (folder / "policy.pem").exists()
        and selected != (folder / "reviewer.pem").exists(),
        "missing or mixed trust anchors",
    )
    return selected


def chain(folder):
    if not single(folder):
        return ("reviewer.pem",)
    from . import extension

    enrollment = ("enrollment.json", "enrollment.sig") if _extended(folder) else ()
    return CHAIN + enrollment + ((extension.FILE,) if extension.present(folder) else ())


def placement_trust(folder, pin, *, standing):
    """Use the original enrollment and unchanged campaign anchors for this grant."""
    pins(pin)
    trust = folder / "placements" / (pin + ".trust")
    require(not trust.parent.is_symlink(), "redirected placement archive")
    if not standing and not trust.exists() and not trust.is_symlink():
        # Legacy bounded approvals predate enrollment and use the run anchors.
        return folder
    require(
        trust.is_dir()
        and not trust.is_symlink()
        and not (trust / "reviewer.pem").exists()
        and all(
            (trust / k).is_file()
            and not (trust / k).is_symlink()
            and (trust / k).read_bytes() == (folder / k).read_bytes()
            for k in CHAIN
        ),
        "missing or different original placement trust",
    )
    if _extended(trust):
        require(
            all(
                (trust / k).is_file() and not (trust / k).is_symlink()
                for k in ("enrollment.json", "enrollment.sig")
            ),
            "redirected enrollment",
        )
    return trust


def _extended(folder):
    files = [folder / ("enrollment." + suffix) for suffix in ("json", "sig")]
    require(
        all(p.exists() for p in files) == any(p.exists() for p in files),
        "partial enrollment",
    )
    return files[0].exists()


def _preparer_partition(permit, host, block, issued):
    """A signed N03 partition may suspend, but cannot delete, the preparer."""
    phase = block.get("preparer_phase")
    require(
        "preparer_cpus" in block
        and "worker_cpus" in block
        and issued + permit["close_ns"] < permit["prepare_until_ns"],
        "invalid preparer authority or horizon",
    )
    allowed = {"preparer_cpus", "sizing"}
    if phase == "sizing":
        fields(block, worker_cpus=[], sizing=True)
        pins(block["worker_fence"])
        require(
            block["preparer_cpus"] and not block.get("reader_cpus"),
            "exclusive sizing requires a drained host",
        )
        return allowed | {"preparer_phase", "worker_fence"}
    fields(block, sizing=False)
    require(
        "worker_until_ns" in block
        and _positive(block["worker_until_ns"])
        and issued < block["worker_until_ns"] <= host["until_ns"],
        "invalid preparer worker interval",
    )
    allowed.add("worker_until_ns")
    if phase is None:
        require(block["preparer_cpus"], "invalid preparer split")
        return allowed
    fields(block, preparer_phase="inactive", preparer_cpus=[])
    pins(block["admission_fence"])
    require(
        block["worker_cpus"]
        and not block.get("reader_cpus")
        and _positive(block["sizing_resume_ns"])
        and block["worker_until_ns"] + permit["close_ns"]
        <= block["sizing_resume_ns"]
        < min(host["until_ns"], permit["prepare_until_ns"]),
        "missing post-diagnosis sizing interval",
    )
    return allowed | {"preparer_phase", "admission_fence", "sizing_resume_ns"}


def _extension(folder, permit, proof, *, prospective=None):
    """Expand only N03 execution roles, retaining the original clock and proof."""
    from . import budget

    raw = (folder / "enrollment.json").read_bytes()
    operator, delegate = ((folder / k).read_bytes() for k in CHAIN[:2])
    budget.verify_bytes(operator, raw, (folder / "enrollment.sig").read_bytes())
    doc = json.loads(raw, object_pairs_hook=unique)
    fields(
        doc,
        purpose="n03-enrollment",
        **binding(permit),
        prior=digest(proof),
        clock=proof["clock"],
        approved=True,
        paid=False,
    )
    check_clock(proof["clock"], permit)
    require(
        "continuation" in permit
        and permit["from_ns"] <= doc["issued_ns"] < permit["hard_ns"],
        "invalid enrollment window",
    )
    hosts = permit["hosts"].copy()
    new = doc["workers"]
    require(
        not hosts.keys() & new.keys() and new.keys() == doc["boots"].keys(),
        "replacement or incomplete enrollment",
    )
    for h in new.values():
        fields(h, role="worker")
        require(doc["issued_ns"] < h["until_ns"], "expired enrollment")
    hosts.update(new)
    for identity, partition in doc["partitions"].items():
        h = hosts[identity]
        prep = h["role"] == "preparer"
        allowed = {"worker_cpus", "cpu_cores", "reader_cpus"}
        if prep:
            allowed |= _preparer_partition(permit, h, partition, doc["issued_ns"])
        require(
            h["role"] in ("worker", "preparer") and set(partition) <= allowed,
            "unapproved partition",
        )
        cpus = [
            i
            for k in ("worker_cpus", "reader_cpus", "preparer_cpus")
            for i in partition.get(k, [])
        ]
        cores = partition["cpu_cores"]
        require(
            "worker_cpus" in partition
            and 0 < len(cpus) <= h["width"]
            and all(type(i) is int and i >= 0 and cores[str(i)] for i in cpus)
            and len({cores[str(i)] for i in cpus}) == len(cpus),
            "overlapping physical processors",
        )
        hosts[identity] = h | partition
    effective = _permit(permit | {"hosts": hosts}, operator, delegate)
    updated = proof | {
        "boots": proof["boots"] | doc["boots"],
        "enrollment": digest(doc),
    }
    # Additional boots are attested in the operating certificate, never
    # spliced into the original enrollment or its preparer phase lock.
    from . import expansion, extension

    if prospective is None and extension.present(folder):
        prospective = extension.read(folder, permit)
    # The separately signed sizing partition relinquishes diagnostic rights.
    preparer = hosts[role(permit, "preparer")]
    if (
        prospective
        and "expansion" in prospective
        and preparer.get("preparer_phase") != "sizing"
    ):
        effective, updated = expansion.enroll(effective, updated, prospective)
    inventory(effective, updated)
    return effective, updated


def enrolled(folder, permit):
    if not _extended(folder):
        return permit
    from . import budget

    return _extension(folder, permit, budget.approved(folder, "binding"))[0]


def enrolled_binding(folder, proof):
    if not _extended(folder):
        return proof
    return _extension(folder, activation(folder), proof)[1]


@lru_cache(maxsize=8)
def _public(key):
    # Require canonical encodings, including for the distinct-key comparison.
    result = subprocess.run(
        ["openssl", "pkey", "-pubin", "-pubout"],
        input=key,
        capture_output=True,
        timeout=10,
        check=True,
    )
    require(key == result.stdout, "noncanonical public key")
    return sha256(key).hexdigest()


def role(permit, name):
    (match,) = [k for k, v in permit["hosts"].items() if v["role"] == name]
    return match


def _positive(*values):
    return all(type(n) is int and n > 0 for n in values)


def gce_disk(record):
    """Bind the attested provider volume and the guest's GPT witness together."""
    require(type(record) is dict and set(record) == {"volume", "witness"}, "disk proof")
    pins(record["volume"], record["witness"])
    return digest(["gce-pd-v1", record["volume"], record["witness"]])


def _permit(doc, operator, delegate):
    from .budget import COURSE_END

    fields(
        doc,
        purpose="activation",
        stage="preparation",
        profile=PROFILE,
        policy=POLICY,
        approved=True,
        paid=False,
        stops_verified=True,
        operator_sha256=_public(operator),
        policy_sha256=_public(delegate),
    )
    pins(doc["run"], doc["plan"], doc["code"])
    require(
        operator != delegate
        and doc["namespace"] in ("production", "development")
        and _positive(
            *(
                doc[k]
                for k in (
                    "from_ns",
                    "until_ns",
                    "prepare_until_ns",
                    "hard_ns",
                    "close_ns",
                    "max_work_ns",
                    "max_collection_ns",
                    "max_lease_ns",
                    "dispatcher_uid",
                    "policy_uid",
                    "rpc_ns",
                )
            )
        )
        and doc["dispatcher_uid"] != doc["policy_uid"]
        and doc["from_ns"]
        < doc["until_ns"]
        <= doc["prepare_until_ns"]
        <= doc["hard_ns"]
        <= COURSE_END
        and doc["until_ns"] + doc["close_ns"] < doc["prepare_until_ns"]
        and doc["max_work_ns"] > doc["close_ns"]
        and doc["rpc_ns"] < doc["max_work_ns"],
        "invalid delegation limits",
    )
    hosts = doc["hosts"]
    require(
        {h["role"] for h in hosts.values()}
        == {"controller", "worker", "preparer", "restore", "custody"},
        "incomplete topology",
    )
    for name in ("controller", "preparer", "restore", "custody"):
        role(doc, name)
    controller = "oracle"
    if "google_controller" in doc:
        selection = doc["google_controller"]
        require(
            type(selection) is dict
            and set(selection) == {"identity", "boot", "ledger_disk"},
            "invalid controller selection",
        )
        fields(selection, identity=role(doc, "controller"))
        pins(selection["boot"], selection["ledger_disk"])
        controller = "google"
    for identity, h in hosts.items():
        fields(
            h,
            provider=controller if h["role"] == "controller" else "google",
            paid=False,
            held=False,
            protected=True,
        )
        pins(identity, h["funding"], h["protection"])
        if "gce_pd" in h:
            require(
                controller == "google"
                and h["role"] == "controller"
                and gce_disk(h["gce_pd"]) == doc["google_controller"]["ledger_disk"],
                "unbound controller volume",
            )
        require(
            _positive(h["until_ns"], h["storage"])
            and doc["from_ns"] < h["until_ns"] <= doc["hard_ns"],
            "host limit",
        )
        if h["role"] in ("worker", "preparer", "restore"):
            require(
                h["runtimes"]
                and _positive(
                    *(h[k] for k in ("width", "memory", "scratch", "bandwidth"))
                ),
                "unbounded compute host",
            )
            pins(*h["runtimes"])
        # Cold restore still needs its own protected interval at release.
        # An amended online window never extends an earlier detached authority.
        if h["role"] == "controller" or (
            h["role"] == "restore" and "continuation" not in doc
        ):
            require(h["until_ns"] == doc["hard_ns"], "incomplete closure window")
        if h["role"] == "preparer":
            root = Path(h["root"])
            require(
                root.is_absolute()
                and ".." not in root.parts
                and h["until_ns"] >= doc["prepare_until_ns"],
                "early preparer cutoff",
            )
    if "continuation" in doc:
        amended_clock(doc)
    return doc


def amended_clock(permit):
    """Derive, never edit, the successor clock from the signed predecessor position."""
    amendment = permit["continuation"]
    prior = amendment["previous_clock"]
    fields(
        prior,
        profile=PROFILE,
        policy=POLICY,
        run=permit["run"],
        design="AAI-A-1.0",
        close_ns=permit["close_ns"],
        deadline_ns=amendment["milestone_ns"],
    )
    pins(prior["activation"], amendment["predecessor_code"], amendment["evidence"])
    require(
        prior["deadline_ns"] == prior["start_ns"] + 120 * 3600 * 10**9
        and permit["code"] != amendment["predecessor_code"]
        and prior["start_ns"] <= amendment["issued_ns"]
        and permit["from_ns"] <= amendment["issued_ns"] < permit["until_ns"]
        and permit["hard_ns"]
        <= min(amendment["protection_until_ns"], amendment["funding_until_ns"]),
        "unfunded or invalid continuation",
    )
    return prior | {
        "activation": digest(permit),
        "hard_ns": permit["hard_ns"],
        "continuation": digest(amendment),
    }


def controller_ledger(permit, path):
    """Check the prospective Google binding only on the live controller."""
    if "google_controller" not in permit:
        return
    from ..recovery import host, independent

    selection = permit["google_controller"]
    # Before initialization the directory is the future SQLite volume.
    device = host._mount(path.resolve(strict=True))["device"]
    pd = permit["hosts"][selection["identity"]].get("gce_pd")
    require(
        not path.is_symlink()
        and host._boot() == selection["boot"]
        and independent._disk(Path("/sys/dev/block") / device, pd)
        == selection["ledger_disk"],
        "changed controller boot or ledger volume",
    )


def inventory(permit, proof):
    """Check signed host assignments without assuming the reader owns a lane."""
    boots = proof["boots"]
    pins(proof["inventory"], *boots.values())
    require(
        set(boots)
        == {
            i
            for i, h in permit["hosts"].items()
            if h["role"] in ("preparer", "worker", "controller", "reader")
        }
        and len(set(boots.values())) == len(boots),
        "overlapping or incomplete boot inventory",
    )
    if "google_controller" in permit:
        selection = permit["google_controller"]
        require(
            boots[selection["identity"]] == selection["boot"],
            "changed selected controller boot",
        )


def custody(permit):
    """Require the planned export on new starts and staging, never on historical reads."""
    host = permit["hosts"][role(permit, "custody")]
    root = Path(host["root"])
    require(
        root.is_absolute() and root != Path("/") and ".." not in root.parts,
        "custody mount path",
    )
    pins(host["source"])
    return host


def activation(folder):
    return verify(
        folder,
        "activation",
        (folder / "activation.json").read_bytes(),
        (folder / "activation.sig").read_bytes(),
    )


def binding(permit):
    return {
        k: permit[k] for k in ("profile", "policy", "run", "code", "plan", "namespace")
    } | {"activation": digest(permit)}


def check_clock(clock, permit):
    fields(
        clock,
        design="AAI-A-1.0",
        activation=digest(permit),
        **{k: permit[k] for k in ("profile", "policy", "run", "hard_ns", "close_ns")},
    )
    if "continuation" in permit:
        require(clock == amended_clock(permit), "changed predecessor or amendment")
        return
    require(
        "continuation" not in clock
        and permit["from_ns"] <= clock["start_ns"] < permit["until_ns"]
        and clock["deadline_ns"] == clock["start_ns"] + 120 * 3600 * 10**9,
        "run clock",
    )


def recorded(root):
    """Authenticate the original clock even after closure, without reopening it."""
    j = Journal(root, "production")
    raw = (j.base / "clock").read_bytes()
    require(j.sign(raw[32:]) == raw[:32], "clock authentication")
    return json.loads(raw[32:], object_pairs_hook=unique)


def provenance(root):
    clock = recorded(root)
    if "profile" not in clock:
        require(
            not (root / "fleet/operator.pem").exists(), "missing operator provenance"
        )
        return {}
    permit = activation(root / "fleet")
    fields(permit, namespace="production")
    check_clock(clock, permit)
    return {k: clock[k] for k in ("profile", "policy", "run", "activation")} | {
        "attestation": "operator"
    }


def verify(folder, name, raw, signature):
    from . import budget

    doc = json.loads(raw, object_pairs_hook=unique)
    if not single(folder):
        require(
            "profile" not in doc
            and "google_controller" not in doc
            and "profile"
            not in (doc.get("scope", {}).get("clock") or doc.get("clock") or {}),
            "foreign authorization profile",
        )
        budget.check_signature(folder, raw, signature)
        return doc
    operator, delegate = ((folder / k).read_bytes() for k in CHAIN[:2])
    if name == "activation":
        budget.verify_bytes(operator, raw, signature)
        require(
            all("preparer_phase" not in h for h in doc["hosts"].values()),
            "preparer phase requires separate enrollment",
        )
        return _permit(doc, operator, delegate)
    require("google_controller" not in doc, "controller selected only at activation")
    permit = activation(folder)
    from . import extension

    operating = name not in ("binding", "preparer") and extension.present(folder)
    if operating:
        fields(doc, **extension.binding(folder, permit))
        p = extension.read(folder, permit)
        if "issued_ns" in doc:
            require(doc["issued_ns"] >= p["issued_ns"], "pre-epoch authorization")
        if "expires_ns" in doc:
            require(doc["expires_ns"] <= p["expires_ns"], "extended operating window")
    else:
        require("allocation" not in doc, "unbound controller allocation")
        fields(doc, **binding(permit))
    # Filenames and branches determine which principal may act. No key selector
    # or self-declared role inside a response can broaden that policy.
    if name.startswith(("decisions/", "detached-decisions/")):
        detached = name.startswith("detached-decisions/")
        allowed = ("independent", "release") if detached else ("wave", "release")
        require(
            doc["purpose"] in allowed and name.split("/")[1] == digest(doc),
            "wrong decision domain",
        )
        scope = doc["scope"]
        if doc["purpose"] != "wave":
            fields(scope, branch="independent" if detached else "primary")
        check_clock(scope["clock"], permit)
        require(
            scope["clock"]["start_ns"]
            <= doc["issued_ns"]
            < doc["expires_ns"]
            <= limit(scope["clock"]),
            "outside operator window",
        )
        if doc["purpose"] == "wave":
            require(
                "bounded" in doc or scope["stage"] == "diagnosis", "unbounded recovery"
            )
        delegated = not detached
    else:
        purposes = {
            "preparer": "preparation",
            "lanes": "lanes",
            "binding": "binding",
            "capacity": "capacity",
            "isolation": "isolation",
            "current": "current",
        }
        require(name in purposes, "unknown authority purpose")
        fields(doc, purpose=purposes[name])
        if name != "current":
            check_clock(doc["clock"], permit)
        delegated = name in ("preparer", "lanes")
    budget.verify_bytes(delegate if delegated else operator, raw, signature)
    if operating and name == "capacity":
        extension.capacity(p, doc)
    if name == "binding" and "google_controller" in permit:
        inventory(permit, doc)
    if delegated:
        proof = budget.approved(folder, "binding")
        check_clock(proof["clock"], permit)
        scope = doc.get("scope", doc)
        fields(scope, clock=proof["clock"])
        if doc["purpose"] == "lanes" and "standing" in doc and _extended(folder):
            permit, proof = _extension(folder, permit, proof)
            fields(doc, enrollment=proof["enrollment"])
        else:
            require("enrollment" not in doc, "missing or inapplicable enrollment")
        _delegated(doc, permit, proof, folder=folder if operating else None)
    return doc


def _delegated(doc, permit, proof, *, folder=None):
    """Enforce the root ceilings even at consumers without a live policy process."""
    from . import policy

    if doc["purpose"] == "preparation":
        require(doc == policy.preparer(permit, proof), "preparer outside delegation")
        return
    workers = {
        proof["boots"][k]: h
        for k, h in permit["hosts"].items()
        if h["role"] == "worker"
    }
    pins(doc["evidence"])
    if doc["purpose"] == "release":
        scope = doc["scope"]
        h = workers[scope["host"]]
        require(
            scope["runtime"] in h["runtimes"]
            and scope["model"] in ("M1", "M2")
            and doc["issued_ns"] < h["until_ns"],
            "primary release placement",
        )
        return
    policy.check_slots(permit, proof, doc["slots"])
    if doc["purpose"] == "wave":
        for offer in doc["wave"].values():
            require(
                offer["work_ns"] <= permit["max_work_ns"]
                and offer["collection_ns"] <= permit["max_collection_ns"]
                and offer["stop"] + offer["collection_ns"] + doc["reserve_ns"]
                < permit["hard_ns"],
                "wave exceeds delegated limits",
            )
        storage_limits(permit, proof, doc["storage"], folder=folder, document=doc)


def storage_limits(permit, proof, limits, *, folder=None, document=None):
    caps = {"controller": permit["hosts"][role(permit, "controller")]["storage"]}
    if folder is not None:
        from . import extension

        if extension.present(folder):
            require(
                document is not None and document["storage"] == limits, "unbound limits"
            )
            original = activation(folder)
            identity = role(original, "controller")
            require(
                permit["hosts"][identity] == original["hosts"][identity],
                "controller substitution",
            )
            caps["controller"] = extension.scoped(folder, original, document)
        elif document is not None:
            require("allocation" not in document, "missing operating proof")
    for identity, boot in proof["boots"].items():
        h = permit["hosts"][identity]
        if h["role"] == "worker" or h.get("worker_cpus"):
            caps[boot] = h["storage"]
    require(all(v["limit"] <= caps[k] for k, v in limits.items()), "storage ceiling")
