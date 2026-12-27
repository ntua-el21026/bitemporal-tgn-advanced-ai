"""Controller exchange with a dedicated, independently authorized CPU preparer."""

import argparse
import fcntl
import hmac
import json
import os
import stat
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

from .. import admission, campaign, sealed
from ..design import read_design, require
from ..evidence import read, source
from ..journal import Journal, encode, private_dir
from ..lineage import digest, fields, pins
from ..readback import authenticated
from ..recovery import host, inputs
from ..recovery.store import Store
from ..retrieval import member
from ..sources import FREEZE
from . import authority, budget, capsule, deadline, transport


def check_phase(permit, cap):
    """Bind the operator's suspension to the exact admitted cohort on each renewal."""
    h = permit["hosts"][authority.role(permit, "preparer")]
    if h.get("preparer_phase") == "inactive":
        fields(h, admission_fence=digest(cap["admissions"]))
        require(
            cap["pricing"] == "diagnosis"
            and "standing" in cap
            and len(cap["admissions"]) == 50,
            "inactive preparer is available only for standing diagnosis",
        )
        pins(*cap["admissions"].values())


def _admission_fence(journal):
    cohort = {}
    for member_id in read_design().roster("diagnosis"):
        result = sealed._signed(journal, sealed._name(journal, member_id))
        fields(result, schema="n03-signed-admission-v1")
        pins(result["decision"])
        cohort["/".join(map(str, member_id))] = result["decision"]
    return digest(cohort)


def worker_phase(permit, lanes, grant):
    """The signed lanes select the boot interlock before any numerical work."""
    slot = lanes["slots"][grant["lane"]]
    if slot["host_id"] == authority.role(permit, "preparer"):
        return lanes.get("enrollment")


@contextmanager
def _phase_lock(expected, *, exclusive):
    # The operator writes the new signed enrollment digest only under an exclusive
    # flock on this same inode after all affected owners drain. No job can rotate it.
    path = host._lock_path().with_suffix(".preparer")
    if expected is None:
        require(not path.exists() and not path.is_symlink(), "unbound preparer phase")
        yield
        return
    pins(expected)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
        node = os.fstat(fd)
        require(
            stat.S_ISREG(node.st_mode)
            and node.st_uid == 0
            and node.st_nlink == 1
            and stat.S_IMODE(node.st_mode) == 0o444
            and os.path.samestat(node, path.stat())
            and os.read(fd, 65) == expected.encode("ascii"),
            "stale or unprotected preparer phase",
        )
        yield
    finally:
        os.close(fd)


def worker_guard(enrollment):
    return _phase_lock(enrollment, exclusive=False)


def _phase(root):
    folder = root / "fleet"
    if not (folder / "operator.pem").exists():
        return {}, None
    permit = authority.activation(folder)
    enrollment = None
    if authority._extended(folder):
        permit, inventory = authority._extension(
            folder, permit, budget.approved(folder, "binding")
        )
        enrollment = inventory["enrollment"]
    partition = permit["hosts"][authority.role(permit, "preparer")]
    if "worker_cpus" not in partition:
        return {}, None
    return partition, enrollment


def _check_sizing(report, partition, clock):
    fields(report, clock=clock)
    fields(report["status"], admitted=50, verified=1342, withheld=0)
    fields(partition, worker_fence=digest(report))


def _separate(scope, slots, *, partition=None):
    path = Path(scope["root"])
    pins(scope["controller"], scope["boot"])
    require(
        path.is_absolute()
        and ".." not in path.parts
        and scope["boot"] != scope["controller"],
        "dedicated preparation host",
    )
    for s in slots.values():
        lane = Path(s["root"])
        if s["boot"] == scope["boot"]:
            require(
                partition
                and partition.get("worker_cpus")
                and (
                    partition.get("preparer_cpus")
                    or partition.get("preparer_phase") == "inactive"
                ),
                "dedicated preparation host",
            )
            fields(partition, role="preparer", sizing=False)
            cores = partition["cpu_cores"]
            work, prep = partition["worker_cpus"], partition["preparer_cpus"]
            require(
                all(type(i) is int and i >= 0 and cores[str(i)] for i in [*work, *prep])
                and s["cpu"] in work
                and s["core"] == cores[str(s["cpu"])]
                and {cores[str(i)] for i in work}.isdisjoint(
                    cores[str(i)] for i in prep
                )
                and s["until_ns"] <= partition["worker_until_ns"],
                "shared physical core or expired preparation partition",
            )
        require(
            s["boot"] != scope["controller"]
            and not lane.is_relative_to(path)
            and not path.is_relative_to(lane),
            "preparation and worker roles overlap",
        )


def check_lanes(root, slots):
    """The controller retains this binding even after the preparation cutoff."""
    j = Journal(root, "production")
    scope = transport.receive(j.base / "preparer", j.secret)
    partition = None
    if any(s["boot"] == scope["boot"] for s in slots.values()):
        folder = root / "fleet"
        permit = authority.enrolled(folder, authority.activation(folder))
        partition = permit["hosts"][authority.role(permit, "preparer")]
        if partition.get("preparer_phase") == "inactive":
            fields(partition, admission_fence=_admission_fence(j))
    _separate(scope, slots, partition=partition)
    boot = host._boot()
    require(
        boot != scope["boot"]
        and all(s["boot"] != boot for s in slots.values())
        and ("profile" not in scope or boot == scope["controller"]),
        "controller cannot be a worker",
    )


def _permit(root, controller):
    scope = budget.approved(root / "fleet", "preparer")
    clock = campaign.require_clock(root)
    fields(
        scope,
        namespace="production",
        purpose="preparation",
        provider="google",
        role="cpu",
        clock=clock,
        approved=True,
        protected=True,
        held=False,
        paid=False,
    )
    _separate(scope, {})
    partition, _ = _phase(root)
    require(partition.get("preparer_phase") != "inactive", "preparer suspended")
    if controller and partition.get("preparer_phase") == "sizing":
        _check_sizing(Store(root, "production").get("assessment"), partition, clock)
    require(
        host._boot() == scope["controller" if controller else "boot"]
        and not (root / "link.key").exists()
        and scope["runtimes"]
        and budget.natural(scope["until_ns"]),
        "wrong preparation context",
    )
    pins(*scope["runtimes"])
    return scope


def window(root, controller=False):
    """Both ends use the earlier of the host and original preparation limits."""
    _, end = deadline.preparation(root)
    scope = _permit(root, controller)
    end = min(end, scope["until_ns"])
    return scope, end - scope["clock"]["close_ns"], end


def _edition(root):
    """Bind the compact indexes. The original readers authenticate the payloads."""
    paths = ["evidence/index.json", "evidence/inventory.json", "sources/index.json"]
    for name in read(root / "sources/index.json")["sources"]:
        require(Path(name).name == name and name.endswith(".json"), "source name")
        paths.append("sources/" + name)
    require(
        all(
            not (root / "evidence" / name).exists()
            for name in ("pending-import.json", "pending-refresh.json")
        ),
        "pending historical inputs",
    )
    return digest({p: sha256((root / p).read_bytes()).hexdigest() for p in paths})


def authorize(root, scope):
    """Called under the process deadline before opening a trained member."""
    from ..operators import configure_cpu

    require(
        scope == _permit(root, False)
        and all(os.environ.get(k) == v for k, v in host._ENV.items()),
        "preparation environment",
    )
    j = Journal(root, "production")
    fields(
        transport.receive(j.base / "inputs", j.secret),
        scope=digest(scope),
        edition=_edition(root),
    )
    configure_cpu()
    runtime = digest(admission._current())
    require(runtime in scope["runtimes"], "unapproved preparation runtime")
    return runtime


def compute(root, operation, *, role, sizing=False):
    """Check the deployment before either admission or sizing. Bind its exact input cut."""
    scope, stop, end = window(root)

    def perform():
        store = Store(root, "production")
        partition, enrollment = _phase(root)
        phase = partition.get("preparer_phase")
        if partition:
            require(
                phase != "inactive"
                and os.sched_getaffinity(0) <= set(partition["preparer_cpus"]),
                "preparer outside active partition",
            )
            if role == "recovery" or sizing:
                require(
                    phase == "sizing" and not partition["worker_cpus"],
                    "exclusive sizing placement required",
                )
                _check_sizing(store.get("assessment"), partition, scope["clock"])
            else:
                require(phase != "sizing", "exclusive recovery preparation")
        with (
            host.shared(root),
            _phase_lock(enrollment, exclusive=phase == "sizing"),
            store.writer("handoff"),
        ):
            runtime = authorize(root, scope)
            require(_phase(root)[1] == enrollment, "preparer changed during launch")
            journal = store.journal
            ticket = transport.receive(journal.base / "inputs", journal.secret)
            if role == "recovery":
                fields(store.get("assessment"), clock=scope["clock"])
            result = operation()
            require(
                _edition(root) == ticket["edition"],
                "inputs changed during preparation",
            )
            if not sizing:
                require(digest(result["runtime"]) == runtime, "different live runtime")
                _record(journal, ticket, result)
            return result

    return deadline.guarded(perform, stop, end)


def _record(journal, ticket, decision):
    body = encode({"decision": digest(decision), **ticket})
    transport.put(
        journal.base / "prepared" / digest([ticket, decision]),
        journal.sign(body) + body,
    )


def _receipt(journal, ticket, decision):
    path = journal.base / "prepared" / digest([ticket, decision])
    require(
        transport.receive(path, journal.secret)
        == {"decision": digest(decision), **ticket},
        "unbound preparation result",
    )
    return path.relative_to(journal.base)


def _capsule(a, b, ident, key):
    fields(
        sealed._signed(a, sealed._name(a, ident)),
        schema="n03-signed-admission-v1",
        decision=key,
    )
    manifest = capsule.manifest(a, key)
    folder = Path("members") / key
    for name in ("state", "events"):
        path = transport.secure(a.base / folder / name, a.base)
        blob = authenticated(path, *manifest[name])
        transport.put(b.base / folder / name, blob)
        del blob
    transport.relay(a, b, folder / "manifest")
    transport.relay(a, b, sealed._name(a, ident).relative_to(a.base))


def _warm(src, dst, model, initial):
    """Check the ready state's own digest before reauthenticating it locally."""
    warm = f"inputs/{model}/warm"
    src.verify_links(warm)
    blob = src.get(warm, binary=True)
    require(sha256(blob).hexdigest() == initial, "changed warm state")
    transport.put(
        dst.base / warm,
        dst._sign(warm, blob) + blob,
        staging=dst.staging(warm),
    )
    del blob
    dst.verify_links(warm)


def _datasets(root):
    """Read the frozen bindings once per return under the input edition lock."""
    inventory = read(root / "evidence/inventory.json")
    fields(inventory, freeze=FREEZE)
    return read(Path(inventory["freeze_directory"]) / "freeze.json", FREEZE)["datasets"]


def _accept(src, dst, ident, role, scope, ticket, dataset):
    """Publish the decision last so an interrupted copy is never schedulable."""
    a, b = src.journal, dst.journal
    path = admission.decision_path(src.root, ident, role)
    decision = read(path)
    stream, local = source(None, dst.root / "sources", ident[0], dataset)
    require(local, "prepared database unavailable on controller")
    fields(
        decision,
        schema="aai-admission-v1",
        namespace="production",
        member=list(ident),
        role=role,
        clock=scope["clock"],
        code=admission._implementation(),
        freeze=FREEZE,
        database=dataset["processed_sha256"],
        source_summary=digest(stream.source),
    )
    require(digest(decision["runtime"]) in scope["runtimes"], "preparation runtime")
    key = digest(decision)
    receipt = _receipt(a, ticket, decision)
    if role == "diagnosis":
        _capsule(a, b, ident, key)
    else:
        model = ident[1]
        require(
            read(admission.decision_path(dst.root, ident)) | {"role": role} == decision,
            "changed diagnostic lineage",
        )
        require(
            src.get("assessment") == dst.get("assessment")
            and inputs.ROUTES[model] == ident,
            "recovery assessment",
        )
        case = inputs.projection(src, model)
        inputs.validate_prepared(src, case)
        _warm(src, dst, model, case.initial)
        for name in ("projection", "sizing", "ready"):
            transport.tree(src, dst, f"inputs/{model}/{name}")
        transport.tree(src, dst, "cost")
    transport.relay(a, b, receipt)
    transport.put(admission.decision_path(dst.root, ident, role), encode(decision))
    return key


def exchange(root, scope, role, members):
    """Pin the export, serialize rebinding, and keep the primary authority local."""
    path = Path(scope["root"])
    require(
        scope == _permit(root, True)
        and not path.is_relative_to(root)
        and not root.is_relative_to(path),
        "preparation export",
    )
    primary = Store(root, "production")
    j = primary.journal
    with (
        (root / "evidence/import.lock").open("a") as lock,
        transport.mounted(path, "production") as remote,
    ):
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        private_dir(remote)
        require(
            not (remote / "link.key").exists()
            and not (remote / "fleet/control.sqlite").exists(),
            "worker or controller root",
        )
        secret = j.sign(b"preparer-v1\0" + encode(scope))
        if (j.base / "preparer").exists():
            require(
                transport.receive(j.base / "preparer", j.secret) == scope,
                "changed preparer",
            )
        if not members:
            transport.put(
                transport.secure(remote / "n03/production/authority.key", remote),
                secret,
            )
        peer = Store(remote, "production")
        other = peer.journal
        require(hmac.compare_digest(other.secret, secret), "wrong preparer")
        with peer.writer("handoff"):
            edition = _edition(root)
            ticket = {"scope": digest(scope), "edition": edition}
            if not members:
                transport.relay(j, other, "clock")
                for name in (
                    "activation.json",
                    "activation.sig",
                    *[
                        n
                        for n in authority.chain(root / "fleet")
                        if not n.startswith("activation.")
                    ],
                    "preparer.json",
                    "preparer.sig",
                ):
                    transport.put(
                        transport.secure(remote / "fleet" / name, remote),
                        (root / "fleet" / name).read_bytes(),
                    )
                if primary.has("assessment"):
                    transport.tree(primary, peer, "assessment")
                transport.send(other.base / "inputs", secret, ticket)
                raw = encode(scope)
                transport.put(j.base / "preparer", j.sign(raw) + raw)
                return ticket
            require(
                transport.receive(j.base / "preparer", j.secret) == scope
                and transport.receive(other.base / "inputs", secret) == ticket
                and campaign.require_clock(remote) == scope["clock"],
                "changed preparation binding",
            )
            datasets = _datasets(root)
            return {
                "/".join(map(str, ident)): _accept(
                    peer, primary, ident, role, scope, ticket, datasets[ident[0]]
                )
                for ident in members
            }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("bind", "accept"))
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--production", action="store_true", required=True)
    parser.add_argument("--role", choices=("diagnosis", "recovery"))
    parser.add_argument("--member", type=member, action="append")
    args = parser.parse_args()
    require(
        bool(args.member) == bool(args.role) == (args.action == "accept"),
        "specify members and role only for acceptance",
    )
    os.umask(0o077)
    root = private_dir(args.private)
    scope, stop, end = window(root, controller=True)
    with host.shared(root):
        print(
            json.dumps(
                deadline.guarded(
                    lambda: exchange(root, scope, args.role, args.member), stop, end
                )
            )
        )


if __name__ == "__main__":
    main()
