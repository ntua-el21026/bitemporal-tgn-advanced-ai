"""Measured volume cuts and grant settlements under the dispatcher writer lock."""

import hmac
import json
from contextlib import contextmanager
from time import monotonic_ns, time_ns

from ..design import require
from ..journal import encode
from ..lineage import digest
from . import numerics, storage


class CapacityHeld(OSError):
    """Retry this placement after a new observation, without draining its peers."""

    def __init__(self, message, *, charge=None, lane_unavailable=False):
        super().__init__(message)
        self.charge = charge
        self.lane_unavailable = lane_unavailable


def _write(c, name, value):
    body = encode(value)
    c.db.execute(
        "insert into allocation values(?,?,?)",
        (name, body, c.journal.sign(encode(name) + body)),
    )


def _read(c, name):
    row = c.db.execute("select body,mac from allocation where id=?", (name,)).fetchone()
    if row:
        body, mac = row
        require(
            hmac.compare_digest(c.journal.sign(encode(name) + body), mac),
            "allocation record changed",
        )
        return json.loads(body)


def _initialize(c, report):
    c.db.execute("""create table if not exists allocation
                    (id text primary key, body blob not null, mac blob not null)""")
    if _read(c, "installation"):
        return
    require(
        not c.db.execute("select 1 from attempts where ended is null").fetchone(),
        "old writers must drain before inventory",
    )
    # Change only the lane exclusion rule. Task exclusion still includes every
    # captured generation and the single writer remains the sole publisher.
    c.db.execute("drop index one_live")
    c.db.execute("""create unique index one_live on attempts(lane)
                    where ended is null and status!='captured'""")
    c.db.execute("""create table if not exists captures(token text primary key, size integer not null,
                       body blob not null, mac blob not null)""")
    c.db.execute("""create index if not exists allocation_gap on attempts(lane,ended)
                 where ended is not null and json_extract(cast(receipt as text),'$.allocation') is null""")
    _write(
        c,
        "installation",
        {
            "at": time_ns(),
            "controller": report,
            "through": c.db.execute(
                "select coalesce(max(rowid),0) from attempts"
            ).fetchone()[0],
        },
    )


def _settle(c, report, rows):
    """Replay the gap after a crash between disposition and settlement."""
    for row in rows:
        grant = json.loads(row["grant"])
        receipt = json.loads(row["receipt"] or "null") or {}
        allocation = receipt.get("allocation")
        if allocation:
            require(
                receipt["grant"] == digest(grant)
                and row["started"] <= allocation["at"] <= row["ended"],
                "unbound worker inventory",
            )
        issue = _read(c, "issue/" + row["token"])
        require(
            issue and digest(issue) == grant["physical"],
            "unverified physical reservation",
        )
        boot = grant["boot"]
        change = {
            "controller": max(
                0,
                report["allocated"]
                + issue["outside"]["controller"]
                - issue["observed"]["controller"]["allocated"],
            )
        }
        if allocation:
            change[boot] = max(
                0,
                allocation["allocated"] - issue["inventory"][row["lane"]]["allocated"],
            )
        _write(
            c,
            row["token"],
            {
                "assignment": digest(grant),
                "generation": row["generation"],
                "profile": grant["task"]["profile"],
                "observed_growth": change,
                "lane": row["lane"],
                "state": row["status"],
                "ended": row["ended"],
                "receipt": digest(receipt),
                "nominal": grant["charge"],
                "controller": report,
                "worker": allocation,
                "unmeasured_worker": allocation is None,
            },
        )


def _report(c):
    """Always start a new controller with an authoritative inode inventory."""
    start = monotonic_ns()
    at = time_ns()
    meter = getattr(c, "_volume", None)
    if meter is False:
        report = storage.sample(c.root)
        mode, dirty = "walk", None
    else:
        # Never reuse a partially advanced index after timeout or exception.
        c._volume = None
        try:
            if meter is None:
                meter = storage.Volume(c.root)
            report, initial, dirty = meter.snapshot(_ledger_files(c))
            mode = "initial" if initial else "delta"
            report.update(at=at, device=meter.device, free=storage.available(c.root))
            c._volume = meter
        except OSError:
            if meter is not None:
                meter.close()
            else:
                c._volume = False
            mode, dirty = "reconcile", None
            report = storage.sample(c.root)
    return dict(report, inventory_ns=monotonic_ns() - start, method=mode, changed=dirty)


def settle(c):
    # The single dispatcher owns the files. A restart repeats only the gap.
    require(not c.db.in_transaction, "inventory under writer lock")
    cut = _read(c, "installation")["through"]
    rows = c.db.execute(
        """select a.* from attempts a left join allocation p
            on p.id=a.token where a.rowid>? and a.ended is not null and p.id is null
            order by a.ended""",
        (cut,),
    ).fetchall()
    if not rows:
        return
    report = _report(c)
    with c.db:
        c.db.execute("begin immediate")
        _settle(c, report, rows)


def _ledger_files(c):
    return (
        c.folder / ("control.sqlite" + suffix)
        for suffix in ("", "-journal", "-wal", "-shm")
    )


def _sidecars(c):
    return sum(p.stat().st_blocks * 512 for p in _ledger_files(c) if p.is_file())


def prepare(c, grant):
    """Sample before the generation claim. Reuse a cut only within one issue wave."""
    require(not c.db.in_transaction, "inventory under writer lock")
    prior = getattr(c, "_volume_cut", None)
    if prior is None:
        baseline = _sidecars(c)
        local = _report(c)
        c._volume_cut = local, baseline
    else:
        local, baseline = prior
    # Dispatch writes to the remote mailbox. Locally, count ledger growth
    # across earlier claims and sidecars. Keep the floor for transaction overlap.
    local = local | {
        "allocated": local["allocated"] + max(0, _sidecars(c) - baseline),
        "free": storage.available(c.root),
    }
    boot = grant["boot"]
    reports = {
        k: _worker(c, k, k == grant["lane"])
        for k, s in c.slots.items()
        if s["boot"] == boot
    }
    return local, reports


def _worker(c, name, current):
    slot = c.slots[name]
    lane = c.leases.get(name)
    if lane is None or (current and time_ns() - lane["at"] >= slot["lease_ns"]):
        live = c.present(name, time_ns())
        lane = c.leases.get(name)
        # A busy sibling may have no recent idle heartbeat on writer restart.
        # Its last measured snapshot is covered by the entire open envelope.
        if not live and (
            current
            or lane is None
            or not c.db.execute(
                "select 1 from attempts where lane=? and ended is null", (name,)
            ).fetchone()
        ):
            raise CapacityHeld("no current volume report", lane_unavailable=True)
    if (
        lane["boot"] != slot["boot"]
        or lane["runtime"] != slot["runtime"]
        or lane["code"] != c.version
        or not lane.get("allocation")
        or current
        and not 0 <= time_ns() - lane["at"] < slot["lease_ns"]
    ):
        raise CapacityHeld(
            "missing authenticated owner inventory", lane_unavailable=True
        )
    return lane


def _measure(c, grant, local, report):
    boot = grant["boot"]
    cfg = c.standing
    names = [k for k, s in c.slots.items() if s["boot"] == boot]
    external = cfg["outside"]
    # Roots are disjoint private lane exports. Cache aliases inside a lane
    # are counted by (device,inode) during the native worker scan.
    require(set(report) == set(names), "changed storage placement")
    if (
        not 0
        <= time_ns() - report[grant["lane"]]["at"]
        < c.slots[grant["lane"]]["lease_ns"]
    ):
        raise CapacityHeld("worker report expired during claim", lane_unavailable=True)
    observed = {k: record["allocation"] for k, record in report.items()}
    tail = 0
    for name in names:
        last = c.db.execute(
            """select a.token,a.started,a.grant,a.ended,a.receipt from attempts a
               where a.lane=? and a.rowid>? and a.receipt is not null
               order by a.rowid desc limit 1""",
            (name, _read(c, "installation")["through"]),
        ).fetchone()
        if not last:
            continue
        receipt = json.loads(last["receipt"] or "null") or {}
        sample = receipt.get("allocation")
        if sample and sample["at"] >= observed[name]["at"]:
            tail += ((len(last["receipt"]) + 4096) // 4096) * 4096
        if sample and sample["at"] > observed[name]["at"]:
            require(
                receipt["grant"] == digest(json.loads(last["grant"])),
                "wrong worker report",
            )
            observed[name] = sample
    require(
        len({x["device"] for x in observed.values()}) == 1, "different worker volumes"
    )
    volumes = {
        "controller": {
            "allocated": local["allocated"] + external["controller"],
            "free": local["free"],
            "ambiguous": 0,
        },
        boot: {
            "allocated": sum(x["allocated"] for x in observed.values())
            + external[boot],
            "free": report[grant["lane"]]["free"],
            "ambiguous": 0,
        },
    }
    # Reports are taken immediately before writing the immutable receipt.
    # Bound one receipt and the renewable mailbox per lane, not per attempt.
    volumes[boot]["ambiguous"] = tail + 65536 * len(names)
    cut = _read(c, "installation")["through"]
    for row in c.db.execute(
        """select a.token,a.lane,a.ended,a.grant from attempts a
            where a.rowid>? and a.ended is not null and
            json_extract(cast(a.receipt as text),'$.allocation') is null""",
        (cut,),
    ):
        if row["lane"] in names and observed[row["lane"]]["at"] <= row["ended"]:
            job = json.loads(row["grant"])
            require(job["boot"] == boot, "unresolved migrated storage")
            volumes[boot]["ambiguous"] += sum(job["charge"][boot].values())
    return volumes, observed


def _serial(c, grant):
    terms = c.standing
    if not terms or "serial_writer" not in terms["capture"]:
        return False
    task = grant["task"]
    require(
        terms["capture"]["serial_writer"] == "n03-v1"
        and c.reviewed
        and not c.dev
        and c.ns == grant["namespace"] == "production"
        and getattr(c, "verification", None) is None
        and not terms.get("retain")
        and terms["capacity"]["pricing"] == "diagnosis"
        and grant["standing"] == terms["identity"]
        and grant["code"] == c.version
        and not task["exclusive"]
        and task["member"] != numerics.COMPATIBLE
        and grant["charge"] == storage.charge(c.slots[grant["lane"]], task),
        "invalid serial writer scope",
    )
    return True


def _serial_charges(claims):
    """Project only the single writer's atomic staging onto a shared peak.

    Each grant keeps its entire retained bound. Worker copies, including
    simultaneous sibling transfers, remain additive on every worker volume.
    No grant or historical overlap record is rewritten.
    """
    primary = [claim["controller"] for claim in claims]
    workers = [
        {k: v for k, v in claim.items() if k != "controller"} for claim in claims
    ]
    peak = {
        "retained": sum(item["retained"] for item in primary),
        "temporary": max(item["temporary"] for item in primary),
    }
    return [*workers, {"controller": peak}]


@contextmanager
def publication(c, grant):
    """Fence both ordinary and interrupted primary writes under the writer lock."""
    if not grant.get("physical") or not _serial(c, grant):
        yield
        return
    from . import transport

    # A restart or a failed copy can leave installed files or a stranded
    # temporary inode. Include both in a fresh volume cut before retrying.
    # New claims still reserve ALL live retained amounts. Here count only
    # the writes about to occur, never a second copy of an existing prefix.
    c._volume_cut = None
    local = _report(c)
    terms = c.standing
    limit = terms["capacity"]["storage"]["controller"]
    measured = local["allocated"] + terms["outside"]["controller"]
    charge = grant["charge"]["controller"]
    room = (
        min(limit["limit"] - max(limit["initial"], measured), storage.available(c.root))
        - limit["protected"]
        - terms["capture"]["reserve"]
        - charge["temporary"]
    )
    with transport.primary_writer(c.journal.base, charge, room):
        yield


def reserve(c, grant, prepared):
    """Call in the same IMMEDIATE transaction as the generation CAS."""
    require(
        c.db.in_transaction and not grant["task"]["exclusive"], "physical issue scope"
    )
    _initialize(c, prepared[0])
    terms = c.standing
    capacity = terms["capacity"]
    limits = capacity["storage"]
    charge = storage.charge(c.slots[grant["lane"]], grant["task"])
    require(grant.get("charge", charge) == charge, "assignment charge changed")
    volumes, observed = _measure(c, grant, *prepared)
    volumes["controller"]["free"] = storage.available(c.root)
    serial = _serial(c, grant)
    live = []
    # Captures have no remaining worker writes or staging. The primary files
    # are in this measurement and the reserved floor protects SQLite closure.
    for (raw,) in c.db.execute(
        "select grant from attempts where ended is null and status!='captured'"
    ):
        other = json.loads(raw)
        if serial:
            _serial(c, other)
        live.append({h: v for h, v in other["charge"].items() if h in volumes})
    claims = [*live, charge]
    if serial:
        claims = _serial_charges(claims)
    try:
        peak = storage.physical(limits, volumes, claims, terms["capture"]["reserve"])
    except ValueError as exc:
        raise CapacityHeld("volume backpressure: " + str(exc), charge=charge) from exc
    # Only a genuinely matched, unfunded split lane can request priority
    # during this pass. If this volume is not the constraint (or even
    # releasing all claims cannot help), continue the ordinary rematch.
    wait = getattr(c, "compatible_wait", None)
    if wait and live and grant["task"]["member"] != numerics.COMPATIBLE:
        key = "controller"
        term = limits[key]
        x = volumes[key]
        reserve = terms["capture"]["reserve"]
        settled = (
            min(term["limit"] - max(term["initial"], x["allocated"]), x["free"])
            - term["protected"]
            - reserve
            - x["ambiguous"]
        )
        required = sum(wait.values())
        available = settled - sum(sum(item[key].values()) for item in live)
        next_room = available + max(sum(item[key].values()) for item in live)
        if (
            available < required <= settled
            and max(next_room, required) - sum(charge[key].values()) < required
        ):
            raise CapacityHeld(
                "would displace the pending compatible offer", charge=charge
            )
    proof = {
        "at": time_ns(),
        "token": grant["token"],
        "generation": grant["generation"],
        "scope": digest(limits),
        "outside": terms["outside"],
        "inventory": observed,
        "observed": volumes,
        "inventory_cost": {
            name: prepared[0].get(name)
            for name in ("at", "inventory_ns", "method", "changed")
        },
        "overlap": live,
        "peak": peak,
    }
    if serial:
        proof["serial_writer"] = terms["capture"]["serial_writer"]
    _write(c, "issue/" + grant["token"], proof)
    grant.update(charge=charge, physical=digest(proof))


def retained(c):
    """Last authenticated cuts for reporting. Admission always rechecks free blocks."""
    if not c.db.execute(
        "select 1 from sqlite_master where name='allocation'"
    ).fetchone():
        return None
    limits = c.standing["capacity"]["storage"]
    result = {}
    bases = {}
    for lane, slot in c.slots.items():
        row = c.db.execute(
            """select token,grant from attempts where lane=?
               and rowid>? order by rowid desc limit 1""",
            (lane, _read(c, "installation")["through"]),
        ).fetchone()
        if row:
            proof = _read(c, "issue/" + row["token"])
            require(
                proof and digest(proof) == json.loads(row["grant"])["physical"],
                "missing reservation",
            )
            host = slot["boot"]
            if result.get(host, {}).get("at", 0) < proof["at"]:
                result[host] = dict(proof["observed"][host], at=proof["at"])
                bases[host] = proof["inventory"]
    here = storage.sample(c.root)
    result["controller"] = {
        "allocated": here["allocated"] + c.standing["outside"]["controller"],
        "free": here["free"],
        "at": here["at"],
        "ambiguous": 0,
    }
    growth = {k: {} for k in result}
    for (token,) in c.db.execute(
        """select token from attempts where ended is not null and rowid>?
                                     order by ended""",
        (_read(c, "installation")["through"],),
    ):
        item = _read(c, token)
        if item:
            lane = item["lane"]
            if lane not in c.slots:
                continue
            host = c.slots[lane]["boot"]
            if host in result and item["ended"] >= result[host]["at"]:
                worker = item["worker"]
                if worker:
                    previous = bases[host][lane]
                    if worker["at"] > previous["at"]:
                        result[host]["allocated"] += (
                            worker["allocated"] - previous["allocated"]
                        )
                        bases[host][lane] = worker
                        result[host]["free"] = min(result[host]["free"], worker["free"])
                else:
                    result[host]["ambiguous"] += sum(item["nominal"][host].values())
            for host, amount in item["observed_growth"].items():
                if host in growth:
                    profile = item["profile"]
                    growth[host][profile] = max(amount, growth[host].get(profile, 0))
    return {
        k: dict(
            row,
            retained=max(0, row["allocated"] - limits[k]["initial"]) + row["ambiguous"],
            growth=growth[k],
        )
        for k, row in result.items()
    }
