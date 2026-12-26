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
    from ..operators import codec
    from ..operators.fingerprints import set_rng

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
    proof = {
        k: v
        for k, v in d.items()
        if k
        not in ("schema", "design", "namespace", "register", "role", "member", "code")
    }
    case = admission._issue(
        j.namespace,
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
    require(case.key == key, "changed admission")
    return admission.verify_case(case)
