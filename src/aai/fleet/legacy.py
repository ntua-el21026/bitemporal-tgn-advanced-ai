"""Read-only, fail-closed reconciliation of a paused v1 N03 namespace."""

import json
from collections import Counter, defaultdict
from hashlib import sha256

from ..design import read_design, require
from ..evidence import unique
from ..journal import Journal
from ..lineage import digest, fields, pins
from ..progress import guard
from . import authority, budget, controller, graph, policy, storage


def _load(raw):
    return json.loads(raw, object_pairs_hook=unique)


def readback(reader, unit, expected, cache):
    """Use the native reader, including its code binding and predecessor checks."""
    journal = reader.journal
    paths = {journal.path(unit, group) for group in expected}
    require(set(journal.folder(unit).glob("*.group")) == paths, "unowned legacy groups")
    claims = guard(journal, unit, tuple(expected))
    series = reader.read(unit, cache, partial=True)
    require(series.pins == expected, "different legacy prefix")
    for group, token in series.attempts.items():
        claims[group](group, token)
    return digest(
        [
            reader.version,
            reader.case.key,
            series.seal,
            series.attempts,
            series.boundaries,
            series.exposures,
        ]
    )


def _tables(db):
    """Bind all columns, even those outside the scheduling cut and negative history."""
    roots = {}
    for table in (
        "control",
        "progress",
        "requests",
        "approvals",
        "delivery",
        "handoff",
        "tasks",
        "attempts",
        "events",
        "recovery_publications",
    ):
        roots[table] = row_seal(db.execute(f"select * from {table} order by rowid"))
    return roots


def row_seal(rows):
    h = sha256()
    for row in rows:
        values = [
            ["blob", sha256(x).hexdigest()] if isinstance(x, bytes) else x for x in row
        ]
        h.update(bytes.fromhex(digest(values)))
    return h.hexdigest()


def _decisions(folder, c, permit, proof, capacity):
    """Retain the original signatures, including those for superseded placements."""
    capacities = {digest(capacity): capacity}
    for seq, key, record in c.db.execute(
        "select sequence,identity,manifest from approvals"
    ):
        pins(key)
        wave = budget.approved(folder, "decisions/" + key)
        fields(wave, sequence=seq, purpose="wave")
        require(wave == _load(record), "ledger decision changed")
        budget._recompute(key, budget.encode_json(wave), permit["namespace"])
        pin = wave["evidence"]
        if pin not in capacities:
            base = folder / "capacity-history" / pin
            old = authority.verify(
                folder,
                "capacity",
                (base / "capacity.json").read_bytes(),
                (base / "capacity.sig").read_bytes(),
            )
            require(pin == digest(old), "different historical capacity")
            fields(
                old,
                binding=digest(proof),
                clock=proof["clock"],
                protected=True,
                paid=False,
            )
            policy._lanes(permit, proof, old)
            capacities[pin] = old
        cap = capacities[pin]
        fields(wave, slots=cap["slots"], storage=cap["storage"])
        require(
            cap["issued_ns"]
            <= wave["issued_ns"]
            < wave["expires_ns"]
            <= cap["expires_ns"]
            and wave["admissions"].items() <= cap["admissions"].items(),
            "wave outside original authorization",
        )
    return sorted(capacities)


def _disposition(row, grant, wave):
    """Match the exact terminal variants emitted by the original controller."""
    start, expiry, end = row["started"], row["expires"], row["ended"]
    status, reason = row["status"], row["reason"]
    require(
        wave["issued_ns"] <= start < wave["expires_ns"]
        and start <= expiry <= grant["stop"]
        and start <= end < grant["collect_until"],
        "invalid legacy window",
    )
    if row["receipt"] is None:
        # Reservations may fail before the worker sees a grant. A cancelled
        # transfer or pre-start expiry can never supply an accepted position.
        require(
            row["beat"] is None
            and _load(row["output"]) is None
            and (
                (
                    status == "expired"
                    and reason == "lease lapsed before start"
                    and end >= expiry
                )
                or (
                    status == "interrupted"
                    and reason == "transfer stopped before issue"
                )
            ),
            "unconfirmed pre-start interruption",
        )
        return {}
    receipt = _load(row["receipt"])
    if "fence_ns" in receipt:
        # A fenced diagnostic lease can return a prefix. It has no worker
        # receipt. The original controller applied the lease fence to each file.
        require(
            receipt == {"error": "lease lost", "interruption": True, "fence_ns": expiry}
            and type(receipt["fence_ns"]) is int
            and end >= expiry
            and status in ("interrupted", "accepted"),
            "invalid historical lease fence",
        )
    else:
        fields(
            receipt,
            grant=digest(grant),
            token=row["token"],
            generation=grant["generation"],
        )
        require(
            start <= min(receipt["at"], receipt["written_ns"])
            and max(receipt["at"], receipt["written_ns"]) <= min(expiry, end)
            and (not receipt["error"] or receipt["interruption"] is True)
            and (
                status == "accepted"
                or bool(receipt["error"]) == (status == "interrupted")
            ),
            "invalid receipt or disposition",
        )
    require(reason is None, "unresolved historical failure")
    output = _load(row["output"])
    require(
        type(output) is dict and all(str(int(k)) == k for k in output),
        "invalid legacy output",
    )
    return {int(k): v for k, v in output.items()}


def _records(c, cut):
    """Reconstruct physical ownership in generation order and charge every attempt."""
    charged = Counter()
    committed = defaultdict(dict)
    generation = Counter()
    finished = set()
    rows = c.db.execute("""select a.*,p.manifest from attempts a
        left join approvals p on p.identity=json_extract(cast(a.grant as text),'$.authority')
        order by a.id,a.generation""")
    for row in rows:
        key, status, lane = row["id"], row["status"], row["lane"]
        task = c.graph[key]
        require(
            key not in finished
            and not task["exclusive"]
            and status in ("interrupted", "continued", "accepted", "expired"),
            "unsettled legacy attempt",
        )
        generation[key] += 1
        g, wave = _load(row["grant"]), _load(row["manifest"])
        slot, offer = wave["slots"][lane], wave["wave"][lane]
        fields(offer, key=key)
        fields(
            g,
            generation=generation[key],
            token=row["token"],
            lane=lane,
            sequence=wave["sequence"],
            authority=digest(wave),
            decision=digest(wave),
            namespace=wave["namespace"],
            code=wave["code"],
            boot=slot["boot"],
            admission=wave["admissions"][task["member"]],
            cpu=slot["cpu"],
            runtime=slot["runtime"],
            lease_ns=slot["lease_ns"],
            stop=offer["stop"],
            placement=controller._placement(slot),
            charge=storage.charge(slot, task),
            cut_id=wave["cut_id"],
            decision_until=wave["expires_ns"],
            collect_until=offer["stop"] + offer["collection_ns"],
        )
        require(
            row["generation"] == generation[key]
            and g.get("chunk") == slot.get("chunk"),
            "stale legacy generation",
        )
        prior = committed[task["unit"]]
        isolated = task["family"] == "isolated"
        groups = [i for i in task["groups"] if not isolated or i not in prior]
        fields(g["task"], **(task | {"groups": groups}))
        output = _disposition(row, g, wave)
        pins(*output.values())
        require(
            set(output) <= set(groups)
            and (
                isolated
                or row["receipt"] is None
                or (
                    list(output) == groups[: len(output)]
                    and prior.items() <= output.items()
                )
            ),
            "noncontiguous or overwritten prefix",
        )
        prior.update(output)
        require(
            (status == "accepted") == (set(task["groups"]) <= prior.keys()),
            "incorrect completion",
        )
        if status == "accepted":
            finished.add(key)
        for boot, charge in g["charge"].items():
            charged[boot] += charge["retained"]
            if status in ("interrupted", "expired"):
                charged[boot] += charge["temporary"]
    require(
        dict(charged) == cut["retained"] and finished == set(cut["done"]),
        "different historical charges or completions",
    )
    tasks = set()
    for key, state, gen, raw in c.db.execute(
        "select id,state,generation,remaining from tasks"
    ):
        task = c.graph[key]
        tasks.add(key)
        expected = [
            g for g in task["groups"] if g not in committed.get(task["unit"], {})
        ]
        require(
            gen == generation[key]
            and _load(raw) == expected
            and (
                state == "accepted"
                if key in finished
                else state in ("ready", "waiting")
            )
            and (state == "waiting" or set(task["parents"]) <= finished),
            "legacy obligation changed",
        )
    require(tasks == set(c.graph), "incomplete task register")
    return {unit: groups for unit, groups in committed.items() if groups}


def _retained(reader, unit, expected, receipt):
    """Authenticate exact packet bytes before using a previously verified export."""
    import hmac

    j = reader.journal
    if receipt is None:
        return False
    saved = receipt["record"]
    # One freshly authenticated immutable seed per member of this snapshot.
    tag = j.observed.get(reader.case)
    seed = tag.hex() if tag is not None else j.seed(reader.case)
    if (
        receipt["seed"] != seed
        or saved["key"] != unit.key
        or saved["member"] != unit.member
        or saved["version"] != reader.version
        or saved["admission"] != reader.case.key
        or {g: pin for g, pin, _ in saved["groups"]} != expected
        or saved["attempts"] != digest(j.attempts(unit))
    ):
        return False
    require(
        set(j.folder(unit).glob("*.group")) == {j.path(unit, g) for g in expected},
        "unowned legacy groups",
    )
    for g, expected_pin in expected.items():
        raw = j.path(unit, g).read_bytes()
        body = memoryview(raw)[32:]
        require(
            hmac.compare_digest(j.sign(body), raw[:32])
            and sha256(body).hexdigest() == expected_pin,
            "changed verified predecessor packet",
        )
    return True


def snapshot(root, *, compare=False, prepared=None):
    """Verify an externally trusted, quiescent archive. No controller is constructed."""
    folder = root / "fleet"
    permit = authority.activation(folder)
    ns = permit["namespace"]
    proof = budget.approved(folder, "binding")
    journal = Journal(root, ns)
    from ..sealed import _signed, open_case
    from ..worker import Worker

    clock = _signed(journal, journal.base / "clock")
    fields(proof, clock=clock)
    authority.check_clock(clock, permit)
    authority.inventory(permit, proof)
    cap = budget.approved(folder, "capacity")
    fields(cap, binding=digest(proof), clock=clock, protected=True, paid=False)
    lanes = budget.approved(folder, "lanes")
    jobs = graph.compile_plan(ns == "development")
    require(
        permit["plan"] == digest(jobs) and lanes == policy._lanes(permit, proof, cap),
        "different graph, code or lanes",
    )
    with controller.readonly(folder / "control.sqlite", lanes, jobs) as c:
        fields(c.row(), mode="paused", assessment=None)
        require(
            not c.db.execute(
                "select 1 from requests where state in ('pending','approved')"
            ).fetchone(),
            "outstanding decision",
        )
        cut = c.cut()
        policy._continuation(cut)
        require(not cut["running"] and not cut["reservations"], "undrained authority")
        capacities = _decisions(folder, c, permit, proof, cap)
        committed = _records(c, cut)
        tables = _tables(c.db)
        generations = dict(
            c.db.execute("select id,generation from tasks where generation>0")
        )
    study = read_design()
    records, comparisons = {}, {}
    member = None
    for key, expected in sorted(committed.items()):
        ds, model, seed = key.split(":")[0].split("/")
        if member != (ds, model, int(seed)):
            member = ds, model, int(seed)
            if ns == "production":
                case = open_case(root, member)
            else:
                from ..admission import generated

                case = generated(model, ds, int(seed))
            reader = Worker(study, case, journal, readonly=ns == "production")
            require(
                case.key == cap["admissions"][key.split(":")[0]], "different member"
            )
            cache = {}
        unit = reader.units[key]
        if compare:
            saved = (prepared or {}).get(key)
            if _retained(reader, unit, expected, saved):
                comparisons[key] = saved["record"]
            else:
                comparisons[key] = export(reader, unit, expected, cache)
        else:
            records[key] = readback(reader, unit, expected, cache)
    for key, entry in comparisons.items():
        require(
            entry["parents"]
            == {p: comparisons[p]["seal"] for p in reader.units[key].parents},
            "different inherited parent",
        )
    history = {
        "activation": digest(permit),
        "proof": digest(proof),
        "code": permit["code"],
        "clock": clock,
        "plan": digest(jobs),
        "namespace": ns,
        "capacity": digest(cap),
        "lanes": digest(lanes),
        "versions": capacities,
        "cut": digest(cut),
        "tables": tables,
        "records": digest(records),
        "retained": cut["retained"],
    }
    if compare:
        if ns == "production":
            # Use the original release's placement verifier under its own
            # activation, including every superseded authorization.
            from ..recovery.detached import _history

            history["placements"] = _history(folder, journal, clock, capacities)
        history.update(
            records=digest(comparisons),
            comparison=comparisons,
            done=cut["done"],
            generations=generations,
            partial=cut["partial"],
            recovery_producer=budget.producer(),
        )
    return permit, proof, cap, history


def source_pin(source):
    """Fingerprint the Python source closure before importing anything from it."""
    package = source / "src/aai"
    require(package.resolve(strict=True) == package, "noncanonical predecessor")
    files = {}
    for path in package.rglob("*"):
        require(
            not path.is_symlink()
            and (path.is_dir() or path.suffix not in (".so", ".pyc")),
            "unexpected native code or bytecode in predecessor",
        )
        if path.suffix == ".py":
            files[str(path.relative_to(package))] = sha256(
                path.read_bytes()
            ).hexdigest()
    require(
        "fleet/authority.py" in files and "worker.py" in files, "incomplete predecessor"
    )
    return digest(files)


def predecessor(
    root, source, pin, timeout, *, compare=False, prepared=None, selected=None
):
    """Read an immutable old release in a clean interpreter with the v1 controller fenced."""
    import fcntl
    import os
    import subprocess
    import sys
    from contextlib import nullcontext
    from pathlib import Path

    pins(pin)
    permit = authority.activation(root / "fleet")
    if permit["namespace"] == "production":
        require(
            all(os.statvfs(p).f_flag & os.ST_RDONLY for p in (root, source)),
            "read-only predecessor mounts required",
        )
    require(
        source_pin(source) == pin and budget.natural(timeout), "untrusted predecessor"
    )
    # The only extra code is this read-only adapter, loaded outside the old
    # package. No source file, certificate or producer identity is rewritten.
    harness = """
import sys
from pathlib import Path
src, root, expected = map(Path, sys.argv[1:])
sys.path.insert(0, str(src / "src"))
from aai.fleet import budget
from aai.design import require
require(Path(budget.__file__).resolve() == src / "src/aai/fleet/budget.py"
        and budget.code() == str(expected), "predecessor code identity")
__package__ = "aai.fleet"
"""
    tail = """
if selected is None:
    permit, proof, cap, history = snapshot(root, compare=compare, prepared=prepared)
else:
    history = closed(root, selected, prepared=prepared)
require(history["code"] == str(expected), "legacy identity")
print(json.dumps(history))
"""
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("PYTHON", "AAI_SCAN_")) or k == "PYTHONHASHSEED"
    }
    # Only a twice-observed closed subset can be inspected during acquisition.
    # A full handoff always requires the original controller lock.
    gate = (
        (root / "fleet/controller.lock").open("rb")
        if selected is None
        else nullcontext()
    )
    with gate as lock:
        if lock is not None:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        result = subprocess.run(
            [sys.executable, "-sPB", "-", source, root, permit["code"]],
            cwd=source,
            env=env,
            input=(
                harness
                + Path(__file__).read_text()
                + f"\ncompare={bool(compare)!r}\n"
                + f"prepared, selected = _load({json.dumps([prepared, selected])!r})\n"
                + tail
            ).encode(),
            stdout=subprocess.PIPE,
            check=True,
            timeout=timeout,
        )
    return _load(result.stdout)


def operands(decision):
    """The implementation is a separate identity. All other admission fields must agree."""
    return digest({k: v for k, v in decision.items() if k != "code"})


def export(reader, unit, expected, cache, *, witness=False):
    """Produce a compact immutable comparison manifest inside the original interpreter."""
    from .. import acquire, admission
    from ..evidence import read

    j = reader.journal
    case = reader.case
    decision = (
        case.decision
        if j.namespace == "development"
        else read(
            admission.decision_path(
                j.base.parents[1], (case.dataset, case.model, case.seed)
            )
        )
    )
    require(digest(decision) == case.key, "old admission identity")
    require(
        unit.family
        in (
            "original",
            "controls",
            "dense",
            "isolated",
            "one_factor",
            "catalog",
            "intervention",
        ),
        "unsupported legacy unit",
    )
    require(
        set(j.folder(unit).glob("*.group")) == {j.path(unit, i) for i in expected},
        "unowned legacy groups",
    )
    series = reader.read(unit, cache, partial=True)
    require(series.pins == expected, "different legacy prefix")
    groups = tuple(series.pins)
    frame = reader.frame(unit)
    positions = (-1,) if unit.family in ("catalog", "intervention") else frame.positions
    order = tuple(i for i in positions if i in expected)
    require(
        groups == order
        and (unit.family == "isolated" or groups == tuple(positions[: len(groups)])),
        "changed legacy order",
    )
    claims = guard(j, unit, groups)
    records = []
    previous = None
    for i in groups:
        record, _, pin = j.load(unit, i, prior=previous)
        claims[i](i, record["attempt"])
        require(
            pin == expected[i] and record["attempt"] == series.attempts[i],
            "old group changed",
        )
        records.append([i, pin, digest(record)])
        if unit.family != "isolated":
            previous = record, pin
    full = len(groups) == len(positions)
    if full:
        cache[unit.key] = series
    result = {
        "schema": "aai-legacy-comparison-v1",
        "namespace": j.namespace,
        "key": unit.key,
        "member": unit.member,
        "admission": case.key,
        "implementation": decision["code"],
        "inputs": operands(decision),
        "runtime": digest(decision["runtime"]),
        "version": reader.version,
        "parents": {k: reader.read(reader.units[k], cache).seal for k in unit.parents},
        "mapping": digest(series.mapping),
        "seal": series.seal,
        "groups": records,
        "complete": full,
        "attempts": digest(j.attempts(unit)),
    }
    if unit.family == "isolated":
        result["attempt_count"] = len(j.attempts(unit))
    if witness:
        require(
            j.namespace == "development"
            and groups
            and not full
            and unit.family == "controls",
            "untrained interruption only",
        )
        owner = reader._open(unit, series, groups[-1])
        following = frame.positions[len(groups)]
        record = acquire.request(case, frame, following, owner, reader.warm)
        result["next"] = [following, digest(record)]
    return result


def closed(root, ledger_pin, *, prepared=None):
    """Check selected immutable v1 controls/originals without pausing dispatch.

    Run inside the genuine predecessor interpreter. The independently held
    done-map subset must include every parent. No mutable child set is read.
    This observation never substitutes for the drained handoff.
    """
    from ..sealed import open_case
    from ..worker import Worker

    require(ledger_pin, "missing independent completed task pins")
    jobs = graph.compile_plan()
    folder = root / "fleet"
    permit = authority.activation(folder)
    fields(permit, namespace="production", code=budget.code(), plan=digest(jobs))
    lanes = budget.approved(folder, "lanes")
    journal = Journal(root, "production")
    study = read_design()
    clock = authority.recorded(root)
    authority.check_clock(clock, permit)

    def observe():
        out = {}
        with controller.readonly(folder / "control.sqlite", lanes, jobs) as current:
            for k, seal in ledger_pin.items():
                task = jobs[k]
                require(
                    task["family"] in ("controls", "original")
                    and set(task["parents"]) <= set(ledger_pin),
                    "incomplete parent selection",
                )
                rows = current.db.execute(
                    """select a.* from attempts a join tasks t on t.id=a.id
                    where t.id=? and t.state='accepted' and t.generation=a.generation
                    and a.status='accepted' and a.ended is not null""",
                    (k,),
                ).fetchall()
                require(
                    len(rows) == 1 and rows[0]["reason"] is None, "not a closed unit"
                )
                row = rows[0]
                grant = _load(row["grant"])
                fields(
                    grant,
                    token=row["token"],
                    generation=row["generation"],
                    code=permit["code"],
                )
                pins(grant["authority"])
                wave = budget.approved(folder, "decisions/" + grant["authority"])
                require(
                    digest(wave) == grant["authority"]
                    and wave["wave"][row["lane"]]["key"] == k,
                    "unrelated decision",
                )
                result = _disposition(row, grant, wave)
                require(
                    digest(_load(row["output"])) == seal
                    and list(result) == task["groups"],
                    "changed accepted decision",
                )
                out[k] = (grant["admission"], result)
        return out

    selected = observe()
    reports = {}
    for member in sorted({jobs[k]["member"] for k in ledger_pin}):
        ds, model, seed = member.split("/")
        reader = Worker(
            study, open_case(root, (ds, model, int(seed))), journal, readonly=True
        )
        cache = {}
        for k, task in jobs.items():
            if k in selected and task["member"] == member:
                admission, expected = selected[k]
                require(reader.case.key == admission, "different acceptance")
                saved = (prepared or {}).get(k)
                if _retained(reader, reader.units[k], expected, saved):
                    reports[k] = saved["record"]
                else:
                    reports[k] = export(reader, reader.units[k], expected, cache)
    require(selected == observe(), "changed acceptance")
    return {
        "code": permit["code"],
        "clock": clock,
        "done": ledger_pin,
        "comparison": reports,
    }
