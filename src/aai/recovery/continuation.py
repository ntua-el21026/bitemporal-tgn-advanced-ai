"""Authenticated, untimed recovery continuation at a complete pre-service cut.

The caller persists opaque bytes with a separate trusted receipt. Timings and
profiles are deliberately excluded. Operational restoration does not count
as a simulated policy rewind.
"""

import base64
import json
from hashlib import sha256

from ..design import require
from ..lineage import digest
from ..readback import canonical
from .policies import Policy, rules
from .service import Execution, _check_answers, _initial, _ledger, _Readback


def _encode(blob):
    return base64.b64encode(blob).decode("ascii")


def capture(execution):
    """Preserve dirty queues and the actual retained FIFO, including archive bytes."""
    x = execution
    require(
        x.mode == "audit" and x.prepared is not None, "untimed prepared cut required"
    )
    require(
        x.prepared["state"] == x.effects.op.identity()
        and x.prepared["policy"] == x.policy.snapshot(),
        "changed operational cut",
    )
    row = {
        "config": x.config,
        "initial": x.initial,
        "groups": x.groups,
        "prepared": x.prepared,
        "midpoint": x.midpoint,
        "steps": x.effects.steps,
        "actions": x.policy.actions,
        "live": _encode(x.effects.op.dump()),
        "pool": {k: _encode(v) for k, v in x.effects.blobs.items()},
    }
    blob = canonical(row)
    return blob, sha256(blob).hexdigest()


def resume(w, policy, pool_bytes, blob, receipt):
    """Use only the authenticated representation from a compatible execution."""
    require(
        type(blob) is bytes and sha256(blob).hexdigest() == receipt, "restart receipt"
    )
    row = json.loads(blob)
    config = rules(w, policy, pool_bytes)
    require(
        row["config"] == config
        and _initial(w).identity() == row["initial"]
        and len(row["groups"]) < len(w.groups),
        "restart contract",
    )
    # Reconstruct the controller without applying events or reusing a prior
    # success flag. A prepared cut has consumed ingress but has not scored.
    ledger = _Readback()
    p = Policy(w, config, ledger)
    for result in row["groups"]:
        group = w.groups[p.group]
        ledger.begin(result)
        p.ingress(group.tick)
        require(
            digest(p.snapshot()) == digest(result["prepared"]["policy"]),
            "restart ingress",
        )
        p.repair()
        p.finish(_check_answers(group, result["answers"]))
        require(
            digest(p.snapshot()) == digest(result["post"])
            and digest(p.actions) == digest(result["actions"])
            and ledger.steps == [i for i, _ in result["steps"]],
            "restart work",
        )
    ledger.begin(row)
    p.ingress(w.groups[p.group].tick)
    require(
        digest(p.snapshot()) == digest(row["prepared"]["policy"])
        and digest(p.actions) == digest(row["actions"])
        and ledger.steps == [i for i, _ in row["steps"]]
        and ledger.pins == set(row["pool"]),
        "restart backlog",
    )
    x = Execution(w, config, audit=True)
    fx = x.effects
    fx.op = w.case.op.resume(base64.b64decode(row["live"], validate=True))
    require(fx.op.identity() == row["prepared"]["state"], "restored live state")
    _ledger(fx.op, w, p.committed)
    fx.blobs = {
        key: base64.b64decode(data, validate=True) for key, data in row["pool"].items()
    }
    for cp in p.pool:
        fx.inspect(cp, False)
    fx.steps = row["steps"]
    p.effects = fx
    x.policy = p
    x.groups = row["groups"]
    x.midpoint = row["midpoint"]
    x.prepared = row["prepared"]
    return x
