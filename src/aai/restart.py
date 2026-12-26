"""Untimed diagnosis only. Warm rows and weights belong to the bound admission."""

import io
import zlib

from .design import require

PERIOD = 8


def capture(case, live):
    import torch

    from .operators.fingerprints import rng_state

    pin = live.identity()
    state = live.op.export_temporal()
    del state["events"]
    archive = {
        "member": case.key,
        "state": state,
        "pin": pin,
        "rng": rng_state("cpu"),
    }
    out = io.BytesIO()
    torch.save(archive, out)
    require(pin == live.identity(), "mutable snapshot changed owner")
    return zlib.compress(out.getvalue(), 1)


def reopen(case, frame, record, blob):
    from .operators import _load
    from .operators.fingerprints import fingerprint, rng_state

    data = _load(zlib.decompress(blob))
    require(
        data["member"] == case.key
        and fingerprint(data["rng"]) == fingerprint(rng_state("cpu")),
        "foreign restart or RNG",
    )
    child = case.op.fork()
    rows = child.op._event_rows()
    for eid in record["boundary"]["cursor"]["processed"]:
        e = frame.by_id[eid]
        rows.append([eid, e.src, e.dst, e.tick, e.available, list(e.feature)])
    child.op.import_temporal({**data["state"], "events": rows})
    require(child.identity() == data["pin"], "restart reconstruction")
    return child
