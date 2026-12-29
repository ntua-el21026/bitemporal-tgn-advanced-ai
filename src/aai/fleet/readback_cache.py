"""Private reconstruction commitments for a single model-free reader process."""

import json
from collections import OrderedDict
from hashlib import sha256
from time import monotonic_ns

from .. import acquire, restart
from ..design import require
from ..journal import encode
from ..lineage import digest
from ..progress import guard
from ..worker import Series, _cursor
from . import transport


def allowance(memory):
    """Charge the full bounded index, even during cold reads."""
    return min(4 << 20, memory // 128)


def _identity(code, meta):
    """Bind the entire ancestor closure. Target packets have a separate proof."""
    key = meta["task"]["unit"]
    folder = digest(key) + "/"
    return digest(
        [
            code,
            meta["standing"],
            meta["namespace"],
            meta["admission"],
            meta["version"],
            meta["projection"],
            meta["parent_scope"],
            meta["parents"],
            meta["original"],
            meta["records"],
            {k: v for k, v in meta["files"].items() if not k.startswith(folder)},
            {k: v for k, v in meta["histories"].items() if k != key},
        ]
    )


def _pack(series):
    return [
        series.mapping,
        [[i, pin, series.attempts[i]] for i, pin in series.pins.items()],
        series.seal,
    ]


def _open(reader, key, packed):
    mapping, positions, seal = packed
    series = Series(key, reader.journal.namespace, mapping)
    for i, pin, token in positions:
        series.pins[i] = pin
        series.attempts[i] = token
    require(series.seal == seal, "changed readback commitment")
    return series


def _parents(reader, records):
    """Check all currently authenticated files and producing attempts again."""
    parents = {}
    for key, packed in records.items():
        series = _open(reader, key, packed)
        unit = reader.units[key]
        checks = guard(reader.journal, unit, list(series.pins))
        for g, pin in series.pins.items():
            raw = reader.journal.path(unit, g).read_bytes()
            require(raw[:32].hex() == pin, "changed parent packet")
            checks[g](g, series.attempts[g])
        parents[key] = series
    return parents


def _witness(meta, series, history):
    base = digest(series.key)
    return digest(
        [
            meta["task"],
            history,
            [[g, meta["files"][f"{base}/{g}.group"]] for g in series.pins],
        ]
    )


def _resume(reader, meta, receipt):
    """Only the exact next generation may extend a continued restart boundary."""
    task = meta["task"]
    saved = _open(reader, task["unit"], receipt["series"])
    size = len(saved.pins)
    history = reader.journal.attempts(reader.units[saved.key])
    n = receipt["entries"]
    if (
        receipt["generation"] + 1 == meta["generation"]
        and receipt["token"] == meta.get("prior")
        and receipt["token"] != meta["token"]
        and receipt["scope"] != meta["scope"]
        and meta.get("accepted_prefix") == size
        and size < len(task["groups"])
        and list(saved.pins) == task["groups"][:size]
        and len(history) > n
        and _witness(meta, saved, history[:n]) == receipt["witness"]
    ):
        return saved
    return None


def extend(reader, unit, cache, series):
    """Resume a partial read. Return only the operands used by verify_diagnostic."""
    j = reader.journal
    parents = [cache[k] for k in unit.parents]
    frame = reader.frame(unit)
    mapping = acquire.describe(frame, reader.case)
    size = len(series.pins)
    require(
        list(series.pins) == list(frame.positions[:size])
        and digest(mapping) == digest(series.mapping)
        and (size - 1) % restart.PERIOD == 0
        and (unit.family != "dense" or parents[0].mapping["prefix"] == frame.prefix),
        "different sequential readback",
    )
    binding = digest(
        [reader.case.key, reader.version, False, mapping, [p.seal for p in parents]]
    )
    j.seed(reader.case)
    # Reconstruct the last committed packet from the current journal. No live
    # state, cursor, arm results or producer restart archive crosses requests.
    g = frame.positions[size - 1]
    row, _, pin = j.load(unit, g)
    previous = series.pins[frame.positions[size - 2]] if size > 1 else None
    require(
        pin == series.pins[g]
        and row["attempt"] == series.attempts[g]
        and row["binding"] == binding
        and row["previous"] == previous,
        "changed restart packet",
    )
    for g in frame.positions[size:]:
        if not j.path(unit, g).is_file():
            break
        prior = row["boundary"]
        before = _cursor(prior)
        previous = pin
        row, _, pin = j.load(unit, g, prior=(row, pin))
        require(
            row["binding"] == binding and row["previous"] == previous,
            "incompatible attempt or prefix",
        )
        acquire.read_request(
            reader.case, frame, g, before, row, reader.warm, prior["reference"]
        )
        series.pins[g] = pin
        series.attempts[g] = row["attempt"]
    return series


class Replay:
    """Bounded commitments, never model state or decisions. Clear on any fault."""

    def __init__(self, code, memory):
        self.code = code
        self.limit = allowance(memory)
        self.index = OrderedDict()

    def _take(self, key, identity):
        raw = self.index.pop(key, None)
        if raw is not None:
            pin, body = raw[:32], raw[32:]
            require(sha256(body).digest() == pin, "corrupt readback index")
            item = json.loads(body)
            if item["identity"] == identity:
                return item
        return None

    def _put(self, key, identity, **evidence):
        body = encode(dict(identity=identity, **evidence))
        cost = len(body) + 32 + 512
        if cost <= self.limit:
            while len(self.index) >= 256 or self.retained + cost > self.limit:
                self.index.popitem(last=False)
            self.index[key] = sha256(body).digest() + body

    @property
    def retained(self):
        return sum(len(v) + 512 for v in self.index.values())

    def verify(self, meta, blocks):
        """Blocks have passed the channel's exact SHA-256 and length checks."""
        from .verification import _decoder

        start = monotonic_ns()
        try:
            reader = _decoder(meta, blocks)
            setup = monotonic_ns() - start
            output, failed, metrics = self._read(reader, meta, blocks)
            if failed:
                self.index.clear()
        except BaseException:
            self.index.clear()
            raise
        return (
            output,
            failed,
            dict(metrics, projection_ns=setup, retained_bytes=self.retained),
        )

    def _read(self, reader, meta, blocks):
        task = meta["task"]
        unit = reader.units[task["unit"]]
        expected = {k: blocks[pin] for k, pin in meta["parents"].items()}
        eligible = (
            meta.get("standing")
            and meta.get("parent_scope")
            and not meta["rejected"]
            and unit.family
            in ("isolated", "dense", "original", "controls", "one_factor")
            and unit.family == task["family"]
            and unit.member == task["member"]
            and tuple(task["parents"]) == unit.parents
        )
        began = monotonic_ns()
        if not eligible:
            self.index.clear()
        identity = _identity(self.code, meta) if eligible else None
        isolated = unit.family == "isolated"
        width = meta.get("width", 1)
        ancestors = eligible and expected and (not isolated or width in (2, 4))
        continuous = (
            eligible
            and not isolated
            and unit.key not in reader.original
            and meta.get("accepted_prefix") is not None
        )
        parent_key = (
            "isolated" if isolated else digest(["parents", unit.family, unit.parents])
        )
        if isolated and ancestors:
            identity = digest([identity, unit.key, task["profile"], width])
        else:
            self.index.pop("isolated", None)
        prefix_key = digest(["trajectory", unit.key])
        cache, siblings = {}, {}
        if ancestors:
            receipt = self._take(parent_key, identity)
            if (
                receipt
                and receipt["token"] != meta["token"]
                and receipt["scope"] != meta["scope"]
            ):
                siblings = receipt["siblings"]
                if not isolated or (
                    receipt["width"] == width
                    and len(siblings) < width
                    and task["key"] not in siblings
                    and all(
                        set(task["groups"]).isdisjoint(ids) for ids in siblings.values()
                    )
                ):
                    cache = _parents(reader, receipt["parents"])
                else:
                    siblings = {}
        parent_groups = sum(len(v.pins) for v in cache.values())
        if not continuous:
            self.index.pop(prefix_key, None)
        else:
            receipt = self._take(prefix_key, identity)
            if receipt:
                reader.prefix = _resume(reader, meta, receipt)
        prefix_groups = len(reader.prefix.pins) if reader.prefix else 0
        lookup = monotonic_ns() - began
        _, output, failed = transport.verify_diagnostic(
            reader,
            task,
            {int(k): v for k, v in meta["rejected"].items()},
            expected=expected,
            cache=cache,
        )
        population = monotonic_ns()
        if not failed and output:
            credentials = {"token": meta["token"], "scope": meta["scope"]}
            if ancestors:
                if isolated:
                    siblings[task["key"]] = task["groups"]
                if not isolated or len(siblings) < width:
                    self._put(
                        parent_key,
                        identity,
                        **credentials,
                        siblings=siblings,
                        width=width,
                        parents={k: _pack(v) for k, v in cache.items()},
                    )
            if (
                continuous
                and len(output) < len(task["groups"])
                and (len(output) - 1) % restart.PERIOD == 0
            ):
                history = reader.journal.attempts(unit)
                if history and history[-1]["stage"] == "closed":
                    self._put(
                        prefix_key,
                        identity,
                        **credentials,
                        generation=meta["generation"],
                        series=_pack(reader.target),
                        entries=len(history),
                        witness=_witness(meta, reader.target, history),
                    )
        return (
            output,
            failed,
            {
                "parent_groups": parent_groups,
                "prefix_groups": prefix_groups,
                "lookup_ns": lookup,
                "population_ns": monotonic_ns() - population,
            },
        )
