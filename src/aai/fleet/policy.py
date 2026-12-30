"""Restricted decisions for one operator-approved run on the controller host."""

import argparse
import json
import os
import socket
import sqlite3
import struct
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time_ns

from .. import campaign, sealed
from ..design import require
from ..evidence import read, unique
from ..journal import Journal, atomic, encode, private_dir
from ..lineage import digest, fields, pins
from ..recovery import gates, host
from ..recovery.store import Store
from . import (
    authority,
    budget,
    deadline,
    extension,
    graph,
    preparation,
    review,
    transport,
)
from .controller import readonly


def _binding(folder, permit, clock):
    proof = budget.approved(folder, "binding")
    fields(proof, clock=clock)
    authority.inventory(permit, proof)
    require(
        proof["boots"][authority.role(permit, "controller")] == host._boot(),
        "host inventory or controller boot changed",
    )
    return proof


def preparer(permit, proof):
    from .requalification import supplemental

    name = authority.role(permit, "preparer")
    h = permit["hosts"][name]
    return authority.binding(permit) | {
        **supplemental(permit, proof),
        "purpose": "preparation",
        "provider": "google",
        "role": "cpu",
        "approved": True,
        "protected": True,
        "held": False,
        "paid": False,
        "clock": proof["clock"],
        "controller": proof["boots"][authority.role(permit, "controller")],
        "boot": proof["boots"][name],
        "root": h["root"],
        "runtimes": h["runtimes"],
        "until_ns": h["until_ns"],
        "evidence": digest(proof),
    }


def _capacity(folder, permit, proof, now):
    cap = budget.approved(folder, "capacity")
    fields(cap, clock=proof["clock"], binding=digest(proof), protected=True, paid=False)
    pins(cap["measurements"], cap["protection"])
    require(
        proof["clock"]["start_ns"]
        <= cap["issued_ns"]
        <= now
        < cap["expires_ns"]
        <= campaign.limit(proof["clock"])
        and cap["pricing"] in ("bounded", "diagnosis"),
        "protection or capacity expired",
    )
    return cap


def check_slots(permit, proof, slots):
    prep = preparer(permit, proof)
    preparation._separate(
        prep, slots, partition=permit["hosts"][authority.role(permit, "preparer")]
    )
    for lane, s in slots.items():
        name = s["host_id"]
        h = permit["hosts"][name]
        if name != authority.role(permit, "preparer"):
            fields(h, role="worker")
        else:
            fields(h, role="preparer", sizing=False)
            require(s["until_ns"] <= h["worker_until_ns"], "outside worker partition")
        if "google_controller" in permit:
            require(h["provider"] in ("google", "slices"), "invalid worker provider")
            fields(s, provider=h["provider"])
        fields(s, boot=proof["boots"][name], held=False)
        if "cpu_cores" in h:
            require(
                s["core"] == h["cpu_cores"][str(s["cpu"])]
                and ("worker_cpus" not in h or s["cpu"] in h["worker_cpus"]),
                "unapproved processor partition",
            )
        require(
            lane.isidentifier()
            and s["runtime"] in h["runtimes"]
            and s["members"]
            and all(r == s["runtime"] for r in s["members"].values())
            and budget.natural(s["lease_ns"])
            and s["lease_ns"] <= permit["max_lease_ns"]
            and budget.natural(s["until_ns"])
            and s["until_ns"] <= h["until_ns"]
            and all(
                budget.natural(s["trial"][k]) and s["trial"][k] <= h[k]
                for k in ("width", "memory", "scratch", "bandwidth")
            ),
            "unapproved lane or excessive resource reservation",
        )


def _lanes(permit, proof, cap, *, folder=None):
    slots = cap["slots"]
    # Enrollment adds execution scope without changing the research clock's
    # original activation or re-signing existing admission evidence.
    hosts, inventory = permit, proof
    if folder is not None and "standing" in cap and authority._extended(folder):
        hosts, inventory = authority._extension(folder, permit, proof)
    check_slots(hosts, inventory, slots)
    preparation.check_phase(hosts, cap)
    authority.storage_limits(
        hosts, inventory, cap["storage"], folder=folder, document=cap
    )
    require(
        all(
            cap["issued_ns"] < s["until_ns"]
            and s["members"].keys() <= cap["admissions"].keys()
            for s in slots.values()
        )
        and {"controller", *(s["boot"] for s in slots.values())}
        <= cap["storage"].keys(),
        "storage ceiling",
    )
    pins(*cap["admissions"].values())
    budget.evidence(
        {
            "scope": {"clock": proof["clock"]},
            "slots": slots,
            "overheads": cap["overheads"],
            "issued_ns": cap["issued_ns"],
            "reserve_ns": cap["overheads"]["close"]["observed_ns"],
        },
        permit["namespace"],
        enrolled=hosts if "standing" in cap and "allocation" in cap else None,
    )
    extra = {}
    if "settlement" in cap["storage"]["controller"]:
        require(
            cap["pricing"] == "bounded" and "standing" not in cap,
            "only a bounded recovery may use the drained inventory",
        )
        extra["settlement"] = digest(cap["storage"]["controller"]["settlement"])
    if "standing" in cap:
        from . import standing

        standing.configuration(cap, permit)
        standing.readers(cap, hosts, inventory)
        extra["standing"] = digest(cap["standing"])
        if "enrollment" in inventory:
            fields(cap, enrollment=inventory["enrollment"])
            extra["enrollment"] = inventory["enrollment"]
        else:
            require("enrollment" not in cap, "missing signed enrollment")
    return extension.binding(folder, permit) | {
        **extra,
        "purpose": "lanes",
        "clock": proof["clock"],
        "slots": slots,
        "evidence": digest(cap),
    }


def _measurements(row, frame, cap):
    obs = frame["approval"]
    fields(
        obs,
        evidence=digest(cap),
        phase="approval",
        pending=1,
        namespace=row["namespace"],
    )
    require(
        obs["start_ns"] >= cap["issued_ns"]
        and obs["end_ns"] <= row["created_ns"]
        and not obs.get("bound"),
        "unmeasured approval path",
    )
    # A refreshed signed configuration can carry a slower observed wave.
    actual = cap["overheads"].get("approval")
    if actual and actual["observed_ns"] > obs["observed_ns"]:
        return cap["overheads"]
    return cap["overheads"] | {"approval": obs}


class Replan(ValueError):
    """Retire an unused proposal without treating a scheduling delay as a failure."""

    def __init__(self, reason, retry_ns=None):
        super().__init__(reason)
        self.retry_ns = retry_ns


def _windows(cut):
    return sorted((r["stop"], r["collect_until"]) for r in cut["reservations"].values())


def _limits(cap, permit, profile):
    terms = cap["windows"][profile]
    work, collection = terms["work_ns"], terms["collection_ns"]
    transfer = terms.get("transfer_ns")
    close = cap["overheads"]["close"]["observed_ns"]
    require(
        budget.natural(work)
        and close < work <= permit["max_work_ns"]
        and budget.natural(collection)
        and collection <= permit["max_collection_ns"]
        and (
            "transfer_ns" not in terms
            or budget.natural(transfer)
            and transfer < work - close
        ),
        "invalid service, transfer or collection ceiling",
    )
    return work, collection, transfer


def _earliest(now, work, collection, transfer, close, windows):
    """Move the issuance instant, never the signed duration. Intervals are half open."""
    start = now
    for left, right in windows:
        if start < right and left < start + (transfer or work - close):
            start = right
        if start + work < right and left < start + work + collection:
            start = right - work
            if left < start + (transfer or work - close):
                start = right
    return start


def _delivery_open(now, work, transfer, close, windows):
    """Standing grants share a bounded inbox, but delivery cannot preempt collection."""
    start = now
    for left, right in windows:
        if start < right and left < start + (transfer or work - close):
            start = right
    return start


def _continuation(cut):
    require(
        not cut["failed"] and not cut["intrinsic"],
        "unresolved or intrinsic scientific stop, preserve outcomes and review coverage",
    )


def timing(c, now, free):
    """Prune impossible edges before matching, without repricing a saved reply."""
    if getattr(c, "standing", None):
        from . import standing

        cut = standing.cut(c)
        blocked = set(cut["failed"])
        last = None
    else:
        cut = c.cut()
        _continuation(cut)
        blocked = set()
        last = c.db.execute(
            "select cut,state,until_ns,sequence from requests order by sequence desc limit 1"
        ).fetchone()
    if (
        last
        and last["state"] in ("pending", "approved")
        and last["until_ns"] > now
        and last["cut"] == digest(cut)
    ):
        # A newly available lane or a different matching order must not
        # displace the original pairs before a saved reply can be examined.
        proposed = json.loads(
            c.db.execute(
                "select json_extract(cast(body as text),'$.proposed') from requests where sequence=?",
                (last["sequence"],),
            ).fetchone()[0]
        )
        pairs = {}
        for lane, key in proposed.items():
            if (
                lane not in free
                or key not in c.ready
                or graph.reason(c.ready[key], free[lane], now)
            ):
                raise Replan("pending placement no longer available")
            slot = free[lane]
            pairs[slot["boot"], slot["cpu"]] = key

        def pending(task, slot):
            if pairs.get((slot["boot"], slot["cpu"])) != task["key"]:
                return "outside pending proposal"
            return None

        return pending
    if getattr(c, "standing", None):
        permit, cap = c.standing["permit"], standing.current(c, now)
    else:
        permit, cap = current(c.folder, c.config["clock"], now)
        fields(c.config, evidence=digest(cap), slots=cap["slots"])
    close = cap["overheads"]["close"]["observed_ns"]
    horizon = min(cap["expires_ns"], c.supervise_until)
    windows = _windows(cut)
    profiles = {}

    def reason(task, slot):
        if blocked and (
            task["key"] in blocked or blocked.intersection(task["parents"])
        ):
            return "failed task or dependency"
        profile = task["profile"]
        if profile not in profiles:
            work, collection, transfer = _limits(cap, permit, profile)
            start = (
                _delivery_open(now, work, transfer, close, windows)
                if getattr(c, "standing", None)
                else _earliest(now, work, collection, transfer, close, windows)
            )
            profiles[profile] = start, start + work + collection + close
        start, end = profiles[profile]
        if end >= min(horizon, slot["until_ns"]):
            return "insufficient protected time"
        if start > now:
            c.next_open = min(c.next_open, start)
            return "collection or transfer conflict"
        return None

    return reason


def choose(offers, slots, cut, cap, permit, jobs, now, horizon, *, capture=False):
    """Select a finite subset with serial dispatch ahead of all due collections."""
    if not capture:
        _continuation(cut)
    blocked = set(cut["failed"])
    close = cap["overheads"]["close"]["observed_ns"]
    occupied = _windows(cut)
    windows = occupied.copy()
    wave, seen, retries = {}, set(), []
    cursor = now
    if capture:
        require(
            cap["pricing"] == "diagnosis"
            and "standing" in cap
            and not cut["assessment"]
            and not cut["intrinsic"]
            and len(offers) == len(set(offers.values()))
            and all(not jobs[k]["exclusive"] for k in offers.values()),
            "invalid capture scope",
        )
    for lane, key in offers.items() if capture else sorted(offers.items()):
        if blocked and (key in blocked or blocked.intersection(jobs[key]["parents"])):
            continue
        profile = jobs[key]["profile"]
        if profile in seen and (cap["pricing"] == "bounded" or cut["assessment"]):
            continue
        work, collection, transfer = _limits(cap, permit, profile)
        limit = min(horizon, slots[lane]["until_ns"], cap["expires_ns"])
        start = (
            _delivery_open(now, work, transfer, close, occupied)
            if capture
            else _earliest(now, work, collection, transfer, close, occupied)
        )
        if start + work + collection + close >= limit:
            continue
        if start > now:
            retries.append(start)
            continue
        stop = now + work
        # A standing offer is conditional. The writer reserves one actual
        # transfer at a time, checking its measured ceiling and every pending
        # collection again on opening. Equal predicted returns may coexist.
        finish = cursor + transfer if transfer else stop - close
        if not capture and (
            cursor >= finish
            or finish > stop - close
            or any(
                (now < end and left < finish)
                or (stop < end and left < stop + collection)
                for left, end in windows
            )
        ):
            continue
        # A newly selected early collection must also leave room for every
        # preceding transfer. A shorter ceiling is never lengthened to fit.
        cursor = finish
        windows.append((stop, stop + collection))
        seen.add(profile)
        wave[lane] = {
            "key": key,
            "work_ns": work,
            "stop": stop,
            "collection_ns": collection,
        }
        if transfer:
            wave[lane]["transfer_ns"] = transfer
    if not wave and retries:
        raise Replan("collection or transfer conflict", min(retries))
    if not wave:
        raise Replan("no compatible reservation before protected close")
    return wave


def transfer_cutoff(doc, lane, cut, now, *, prior=None):
    """A consumed delivery interval remains anchored to its first opening."""
    offer = doc["wave"][lane]
    end = offer["stop"] - doc["reserve_ns"]
    opened = now if prior is None else prior["opened_ns"]
    cutoff = opened + offer["transfer_ns"] if "transfer_ns" in offer else end
    require(
        doc["issued_ns"] <= opened <= now
        and (prior is None or prior["cutoff_ns"] == cutoff),
        "invalid delivery interval",
    )
    if now >= cutoff or cutoff > end:
        raise Replan("insufficient remaining dispatch window")
    for start, finish in _windows(cut):
        if now < finish and start < cutoff:
            raise Replan("collection due before transfer can finish", finish)
    return cutoff


def _reservation(row, frame, cap, permit, jobs, now):
    """Select a finite subset of this proposal. Never silently relax a bound."""
    cut = row["cut"]
    overheads = _measurements(row, frame, cap)
    close = overheads["close"]["observed_ns"]
    horizon = min(row["request_until"], row["supervise_until"])
    wave = choose(row["proposed"], row["slots"], cut, cap, permit, jobs, now, horizon)
    for lane, offer in wave.items():
        key = offer["key"]
        task = jobs[key]
        slot = row["slots"][lane]
        lease = frame["leases"][lane]
        fields(lease, boot=slot["boot"], runtime=slot["runtime"], code=row["code"])
        require(0 <= now - lease["at"] < slot["lease_ns"], "stale worker lease")
        member = task["member"]
        require(
            frame["admissions"][member] == cap["admissions"][member],
            "missing or changed member admission",
        )
        if task["exclusive"]:
            scope = row["scopes"][lane]
            require(
                digest(scope) in cap["scopes"]
                and scope["affinity"] == [slot["cpu"]]
                and frame["releases"][lane] == slot["releases"][member],
                "unapproved primary release",
            )
    end = max(v["stop"] for v in wave.values())
    terms = dict(
        approved=True,
        purpose="wave",
        units="ns",
        issued_ns=now,
        expires_ns=end,
        reserve_ns=close,
        overheads=overheads,
        storage=cap["storage"],
        wave=wave,
        evidence=digest(cap),
        observations=digest(frame),
        admissions=frame["admissions"],
        reason="qualified bounded positions",
        **{k: permit[k] for k in ("profile", "policy", "run")},
        activation=digest(permit),
    )
    if cap["pricing"] == "diagnosis" and not cut["assessment"]:
        terms.update(horizon="diagnosis", reason="measured diagnosis horizon")
    else:
        terms.update(
            bounded={"keys": [v["key"] for v in wave.values()], "stop_ns": end},
            remaining_ns=None,
            fit=None,
        )
    if "allocation" in cap:
        terms["allocation"] = cap["allocation"]
    doc = review.prepare(row, terms)
    budget.validate(doc, jobs, row["namespace"], draft=True, emit=False)
    budget.fresh(doc, now, digest(cut))
    return doc


class StaleProposal(ValueError):
    """Progress changed while a wave was under review."""


def _wave(database, row, lanes, jobs, now):
    """The request pointer alone never proves a current cut or assignment."""
    with readonly(database, lanes, jobs) as c:
        last = c.db.execute(
            "select * from requests order by sequence desc limit 1"
        ).fetchone()
        if not (
            last
            and last["state"] in ("pending", "approved")
            and last["sequence"] == row["sequence"]
            and last["identity"] == digest(row)
            and json.loads(last["body"]) == row
            and c.row()["mode"] == "running"
            and last["until_ns"] > now
            and c.cut() == row["cut"]
        ):
            raise StaleProposal("stale proposal or progress")
        # The worker may have reached its ordinary stop while the request
        # was in flight. Leave its collection to the dispatcher. An earlier
        # lost lease or missed collection deadline still invalidates issue.
        retry = None
        for key, expiry, status in c.db.execute(
            "select id,expires,status from attempts where ended is null and expires<=?",
            (now,),
        ):
            owner = row["cut"]["reservations"][key]
            if status == "publishing":
                # A captured receipt ends worker activity. The original lease
                # is retained for attribution, not renewed for the controller.
                expiry = owner["stop"]
                if now < expiry:
                    continue
            require(
                expiry == owner["stop"] and now < owner["collect_until"],
                "expired reservation",
            )
            retry = owner["collect_until"]
        if retry is not None:
            raise Replan("collection due during approval", retry)
        for key in row["proposed"].values():
            state = c.db.execute(
                "select state,release from tasks where id=?", (key,)
            ).fetchone()
            require(
                state
                and state["state"] == "ready"
                and state["release"] == row["cut"]["replacements"].get(key),
                "unavailable task",
            )
    fields(
        row,
        namespace=lanes["namespace"],
        code=lanes["code"],
        plan=lanes["plan"],
        slots=lanes["slots"],
    )
    fields(row["scope"], clock=lanes["clock"])


def release_placement(cap, scope, now):
    require(
        scope["model"] in ("M1", "M2")
        and digest(scope) in cap["scopes"]
        and any(
            s["boot"] == scope["host"]
            and s["runtime"] == scope["runtime"]
            and s["stratum"] == scope["stratum"]
            and type(s["cpu"]) is int
            and scope["affinity"] == [s["cpu"]]
            and now < s["until_ns"]
            for s in cap["slots"].values()
        ),
        "unverified qualification or release placement",
    )


def live_request(row, leases, now):
    """Only the heartbeat time may advance for an unchanged registration."""
    for name in row["proposed"]:
        slot = row["slots"][name]
        original = row["operands"]["leases"][name]
        latest = leases[name]
        fields(latest, boot=slot["boot"], runtime=slot["runtime"], code=row["code"])
        require(
            latest == original | {"at": latest["at"]}
            and original["at"] <= latest["at"] <= now
            and now - latest["at"] < slot["lease_ns"],
            "invalid or expired live registration",
        )


def usable(doc, now, supervision):
    if now >= doc["expires_ns"]:
        return False
    cursor = now
    first = min(v["stop"] for v in doc["wave"].values())
    for lane in sorted(doc["wave"]):
        offer = doc["wave"][lane]
        if offer["stop"] + offer["collection_ns"] + doc["reserve_ns"] >= supervision:
            return False
        end = offer["stop"] - doc["reserve_ns"]
        finish = cursor + offer["transfer_ns"] if "transfer_ns" in offer else end
        if cursor >= finish or finish > min(end, first):
            return False
        if any(now < right and left < finish for left, right in _windows(doc["cut"])):
            return False
        cursor = finish
    return True


def decide(folder, database, permit, jobs, frame, now, *, prior=None):
    """Only these four constructions can reach the policy signing key."""
    purpose = frame["purpose"]
    require(
        purpose in ("preparation", "lanes", "release", "wave"), "operator-only purpose"
    )
    clock = frame["clock"]
    authority.check_clock(clock, permit)
    require(
        clock["start_ns"] <= now < campaign.limit(clock) - clock["close_ns"],
        "operator window closed",
    )
    proof = _binding(folder, permit, clock)
    if purpose == "preparation":
        require(
            now + clock["close_ns"] < permit["prepare_until_ns"], "preparation expired"
        )
        return preparer(permit, proof)
    cap = _capacity(folder, permit, proof, now)
    lanes = _lanes(permit, proof, cap, folder=folder)
    if purpose == "lanes":
        return lanes
    authority.controller_ledger(permit, database)
    if purpose == "release":
        scope = frame["scope"]
        fields(
            scope,
            branch="primary",
            clock=clock,
            namespace=permit["namespace"],
            isolation=None,
        )
        release_placement(cap, scope, now)
        with readonly(database, lanes, jobs) as c:
            cut = c.cut()
            require(
                c.row()["mode"] == "paused"
                and not cut["running"]
                and cut["assessment"]
                and scope["assessment"] == cut["assessment"]
                and all(t["exclusive"] or k in cut["done"] for k, t in jobs.items()),
                "incomplete diagnostic assessment or active timing",
            )
        return extension.binding(folder, permit) | {
            "purpose": "release",
            "approved": True,
            "units": "ns",
            "scope": scope,
            "issued_ns": now,
            "expires_ns": cap["expires_ns"],
            "evidence": digest(cap),
        }
    row = frame["request"]
    _wave(database, row, lanes, jobs, now)
    fields(row["operands"]["approval"], placement=digest(lanes))
    live_request(row, frame["leases"], now)
    supervision = frame["supervise_until"]
    if prior is not None:
        fields(
            prior,
            purpose="wave",
            request=digest(row),
            evidence=digest(cap),
            observations=digest(row["operands"]),
            slots=lanes["slots"],
            sequence=row["sequence"],
            cut=row["cut"],
            scope=row["scope"],
        )
        if not usable(prior, now, supervision):
            raise Replan("saved reply no longer fits supervision or collection")
        budget.fresh(prior, now, row["cut_id"])
        return prior
    if row["supervise_until"] != supervision or any(
        now - row["operands"]["leases"][name]["at"] >= row["slots"][name]["lease_ns"]
        for name in row["proposed"]
    ):
        raise Replan("renewed registration or supervision requires a fresh sequence")
    return _reservation(row, row["operands"], cap, permit, jobs, now)


def _name(doc):
    return {"preparation": "preparer", "lanes": "lanes"}.get(
        doc["purpose"], "decisions/" + digest(doc)
    )


def answer(directory, database, permit, jobs, frame):
    """Persist one exact result before answering, including across process restarts."""
    folder = directory / "fleet"
    now = time_ns()
    if frame["purpose"] == "renew":
        from . import standing

        return standing.renewal(folder, permit, frame, now)
    saved = None
    if frame["purpose"] == "wave":
        path = directory / "issued" / digest(frame["request"])
        if path.exists():
            saved = read(path)
            prior = saved["document"]
            authority.verify(
                folder, _name(prior), encode(prior), bytes.fromhex(saved["signature"])
            )
    doc = decide(
        folder,
        database,
        permit,
        jobs,
        frame,
        now,
        prior=saved["document"] if saved else None,
    )
    if saved is not None:
        return saved
    if frame["purpose"] != "wave":
        path = directory / "issued" / digest([frame, doc["evidence"]])
        if path.exists():
            saved = read(path)
            prior = saved["document"]
            require(
                prior["purpose"] == doc["purpose"]
                and prior["evidence"] == doc["evidence"],
                "changed evidence for an issued statement",
            )
            if "expires_ns" in prior:
                require(now < prior["expires_ns"], "previous answer expired")
            authority.verify(
                folder, _name(prior), encode(prior), bytes.fromhex(saved["signature"])
            )
            return saved
    if doc["purpose"] == "wave":
        budget.fresh(doc, time_ns(), doc["cut_id"])
    signature = _sign(directory, doc)
    authority.verify(folder, _name(doc), encode(doc), signature)
    answer = {"document": doc, "signature": signature.hex()}
    atomic(path, encode(answer), new=True)
    return answer


def _sign(directory, doc):
    # The key path and statement bytes are never selected by the caller.
    key = directory / "policy.key"
    with NamedTemporaryFile() as message:
        message.write(encode(doc))
        message.flush()
        signature = subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-sign",
                "-rawin",
                "-inkey",
                str(key),
                "-in",
                message.name,
            ],
            check=True,
            capture_output=True,
            timeout=10,
        ).stdout
    return signature


def approve_extension(directory, database, packet, inventory, candidate, trial):
    """Policy account only, during the exclusive upgrade of the paused controller."""
    import fcntl

    folder = directory / "fleet"
    permit = authority.activation(folder)
    require(os.getuid() == permit["policy_uid"], "wrong release approver")
    key = directory / "policy.key"
    require(
        key.is_file()
        and not key.is_symlink()
        and key.stat().st_uid == os.getuid()
        and key.stat().st_mode & 0o077 == 0,
        "private delegation key",
    )
    path = (
        directory
        / "issued"
        / digest(
            [
                "operating",
                permit["run"],
                packet["proposal"]["epoch"]["ledger"],
                packet["proposal"]["prior"],
            ]
        )
    )
    with (directory / "issued" / "operating.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if path.exists():
            result = read(path)
            require(
                result == packet | {"policy": result["policy"]},
                "different release at spent boundary",
            )
        else:
            answer = extension.inspect(
                folder, database, permit, packet, time_ns(), inventory, candidate, trial
            )
            result = packet | {"policy": _sign(directory, answer).hex()}
        extension._verified(
            encode(result),
            (folder / "operator.pem").read_bytes(),
            (folder / "policy.pem").read_bytes(),
            encode(permit),
        )
        transport.put(path, encode(result))
        return result


def _peer(channel, uid):
    _, actual, _ = struct.unpack(
        "3i", channel.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    )
    require(uid == actual, "untrusted local peer")


def _receive(channel):
    with channel.makefile("rb") as stream:
        return json.load(stream, object_pairs_hook=unique)


def _send(channel, value):
    channel.sendall(encode(value))
    channel.shutdown(socket.SHUT_WR)


def _address(permit):
    return b"\0aai-policy-" + permit["run"].encode("ascii")


def _supervision(folder, end):
    permit = authority.activation(folder)
    clock = budget.approved(folder, "binding")["clock"]
    require(end <= campaign.limit(clock), "service exceeds run")
    stop = end - permit["close_ns"]
    # Leave one full RPC before the watchdog for orderly completion.
    until = stop - permit["rpc_ns"]
    require(time_ns() < until, "insufficient policy supervision")
    return until, stop


def serve(directory, database, until):
    permit = authority.activation(directory / "fleet")
    jobs = graph.compile_plan()
    fields(
        extension.binding(directory / "fleet", permit),
        namespace="production",
        plan=digest(jobs),
        code=budget.code(),
    )
    require(
        os.getuid() == permit["policy_uid"] and time_ns() < until <= permit["hard_ns"],
        "policy identity or supervision",
    )
    key = directory / "policy.key"
    require(
        key.is_file()
        and not key.is_symlink()
        and key.stat().st_uid == os.getuid()
        and key.stat().st_mode & 0o077 == 0,
        "private delegation key",
    )
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(_address(permit))
        server.listen()
        while (remaining := until - time_ns()) > 0:
            server.settimeout(remaining / 1e9)
            try:
                channel, _ = server.accept()
            except TimeoutError:
                break
            with channel:
                channel.settimeout(min(remaining, permit["rpc_ns"]) / 1e9)
                try:
                    _peer(channel, permit["dispatcher_uid"])
                    result = answer(
                        directory, database, permit, jobs, _receive(channel)
                    )
                except (
                    ValueError,
                    TypeError,
                    KeyError,
                    OSError,
                    RuntimeError,
                    sqlite3.Error,
                    subprocess.SubprocessError,
                ) as exc:
                    result = {"hold": str(exc), "stale": isinstance(exc, StaleProposal)}
                    if isinstance(exc, Replan):
                        result["retry_ns"] = exc.retry_ns
                try:
                    _send(channel, result)
                except OSError:
                    pass  # A durable answer can be collected after dispatcher restart.


def _call(permit, frame):
    require(os.getuid() == permit["dispatcher_uid"], "dispatcher identity")
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(permit["rpc_ns"] / 1e9)
        channel.connect(_address(permit))
        _peer(channel, permit["policy_uid"])
        _send(channel, frame)
        response = _receive(channel)
    if "hold" in response:
        if "retry_ns" in response:
            raise Replan(response["hold"], response["retry_ns"])
        error = StaleProposal if response.get("stale") else ValueError
        raise error(response["hold"])
    return response


def _admissions(root, slots, clock, journal, selected=None):
    from .standing import member_path

    result = {}
    seen = {}
    for s in slots.values():
        for member, runtime in s["members"].items():
            if selected is not None and member not in selected:
                continue
            if member in result:
                require(seen[member] == runtime, "different member runtimes")
                continue
            seen[member] = runtime
            ds, model, seed = member.split("/")
            ident = (ds, model, int(seed))
            decision = read(member_path(root, member))
            fields(
                decision,
                member=list(ident),
                clock=clock,
                namespace="production",
                role="diagnosis",
                schema="aai-admission-v1",
            )
            key = digest(decision)
            fields(
                sealed._signed(journal, sealed._name(journal, ident)),
                schema="n03-signed-admission-v1",
                decision=key,
            )
            require(
                digest(decision["runtime"]) == runtime == s["runtime"],
                "unqualified runtime",
            )
            result[member] = key
    return result


def current(folder, clock, now):
    permit = authority.activation(folder)
    fields(permit, namespace="production")
    proof = _binding(folder, permit, clock)
    require(
        budget.approved(folder, "preparer") == preparer(permit, proof),
        "changed preparer",
    )
    return permit, _capacity(folder, permit, proof, now)


def inputs(c, row, cap=None):
    """Export only checked identities. Journal keys stay in the controlling process."""
    lanes = {l: c.slots[l] for l in row["proposed"]}
    clock = row["scope"]["clock"]
    if cap is None:
        _, cap = current(c.folder, clock, time_ns())
    fields(c.config, clock=clock, evidence=digest(cap))
    approved = transport.receive(
        c.journal.base / "approval" / digest(cap), c.journal.secret
    )
    selected = {c.graph[key]["member"] for key in row["proposed"].values()}
    admission_ids = _admissions(c.root, lanes, clock, c.journal, selected)
    releases = {}
    if row["scopes"]:
        store = Store(c.root, c.ns)
        for lane, scope in row["scopes"].items():
            member = c.graph[row["proposed"][lane]]["member"]
            seal = lanes[lane]["releases"][member]
            record = gates._release(store, seal)
            fields(record, scope=scope)
            gates.placement(store, scope, lanes[lane])
            fields(
                budget.verify(
                    c.root, scope, record["decision"], record["at"], live=False
                ),
                purpose="release",
            )
            releases[lane] = seal
    return {
        "approval": approved,
        "leases": {l: c.leases[l] for l in lanes},
        "admissions": admission_ids,
        "releases": releases,
    }


def submit(c, row):
    """Keep local collection responsive while the other account checks the request."""
    permit = authority.activation(c.folder)
    if not hasattr(c, "rpc"):
        c.rpc = ThreadPoolExecutor(max_workers=1)
    frame = {
        "purpose": "wave",
        "clock": row["scope"]["clock"],
        "request": row,
        "leases": {name: c.leases[name] for name in row["proposed"]},
        "supervise_until": c.supervise_until,
    }

    def receive():
        result = _call(permit, frame)
        doc = result["document"]
        fields(doc, request=digest(row), purpose="wave")
        # A completed file wakes the local dispatcher. Only its SQL transaction
        # can accept the answer, even if progress changed during this exchange.
        return review.install(c.folder, encode(doc), bytes.fromhex(result["signature"]))

    c.pending_call = (row, c.rpc.submit(receive))


def poll(c):
    if not getattr(c, "pending_call", None):
        return True
    row, future = c.pending_call
    if not future.done():
        return False
    c.pending_call = None
    try:
        future.result()
    except StaleProposal:
        # Ordinary progress may invalidate an in-flight proposal. All other
        # failures must stop issue, even if a collection just completed.
        if row["cut"] == c.cut():
            raise
        c.awaiting = None
    return True


def authorize(root, purpose, model=None, stratum=None, *, stage=None):
    """One explicit controller request, without access to the policy private key."""
    folder = root / "fleet"
    if stage is not None:
        require(
            purpose == "lanes"
            and stage.resolve() == stage
            and stage != folder
            and extension.present(stage),
            "invalid release stage",
        )
        permit = authority.activation(folder)
        previous = extension.read(folder, permit) if extension.present(folder) else None
        proposed = extension.read(stage, permit)
        require(
            proposed["epoch"]["parent"] == (digest(previous) if previous else None)
            and proposed["prior"] == digest(budget.approved(folder, "lanes")),
            "stale placement stage",
        )
        for item in authority.chain(folder):
            if item == extension.FILE:
                continue
            require(
                (folder / item).read_bytes() == (stage / item).read_bytes(),
                "different operating anchors",
            )
        folder = stage
    before = time_ns()
    clock = campaign.require_clock(root)
    permit = authority.activation(folder)
    fields(
        extension.binding(folder, permit),
        namespace="production",
        code=budget.code(),
        plan=digest(graph.compile_plan()),
    )
    proof = _binding(folder, permit, clock)
    frame = {"purpose": purpose, "clock": clock}
    if purpose == "preparation":
        expected = preparer(permit, proof)
    else:
        _, cap = current(folder, clock, before)
        expected = _lanes(permit, proof, cap, folder=folder)
        if purpose == "lanes":
            margin = cap["approval_slower_ppm"]
            require(budget.natural(margin) and margin > 10**6, "approval margin")
            journal = Journal(root, "production")
            pins_by_member = _admissions(root, expected["slots"], clock, journal)
            require(
                all(cap["admissions"][m] == pin for m, pin in pins_by_member.items()),
                "lane admission evidence",
            )
        else:
            require(
                purpose == "release" and model and stratum,
                "exact primary release required",
            )
            frame["scope"] = gates.review_inputs(
                Store(root, "production"), model, stratum=stratum
            )
    response = _call(permit, frame)
    doc = response["document"]
    raw = encode(doc)
    sig = bytes.fromhex(response["signature"])
    name = _name(doc)
    authority.verify(folder, name, raw, sig)
    fields(doc, purpose=purpose)
    if purpose == "release":
        fields(doc, scope=frame["scope"], evidence=digest(cap))
        require(time_ns() < doc["expires_ns"], "expired release")
    else:
        require(doc == expected, "changed deployment")
    if purpose != "preparation":
        # Retain exact signed measurements for every superseded placement.
        for suffix in (".json", ".sig"):
            transport.put(
                folder / "measurements" / (digest(cap) + suffix),
                (folder / ("capacity" + suffix)).read_bytes(),
            )
        require(
            budget.approved(folder, "capacity") == cap, "capacity changed during review"
        )
    if purpose == "lanes":
        # Keep each granted generation bound to its original signed placement.
        db = folder / "control.sqlite"
        if stage is not None:
            require(not db.exists() and "standing" in cap, "live or bounded staging")
        elif db.exists():
            with readonly(db, expected, graph.compile_plan()) as c:
                if "standing" in cap:
                    from . import standing

                    auth = standing.load(folder, expected)
                    for (raw_grant,) in c.db.execute(
                        "select grant from attempts where ended is null"
                    ):
                        standing.retain(folder, expected, auth, json.loads(raw_grant))
                else:
                    require(
                        c.row()["mode"] == "paused" and not c.cut()["running"],
                        "drain before replacement",
                    )
        if "standing" in cap:
            # An additive enrollment changes the policy envelope. Retain the
            # original signed scope for every already issued owner.
            trust = folder / "placements" / (digest(doc) + ".trust")
            for item in authority.chain(folder):
                transport.put(trust / item, (folder / item).read_bytes())
            authority.verify(trust, "lanes", raw, sig)
        for suffix, payload in ((".json", raw), (".sig", sig)):
            transport.put(folder / "placements" / (digest(doc) + suffix), payload)
            atomic(folder / (name + suffix), payload)
        end = time_ns()
        record = {
            "start_ns": before,
            "end_ns": end,
            "observed_ns": end - before,
            "phase": "approval",
            "namespace": "production",
            "pending": 1,
            "slower_ppm": cap["approval_slower_ppm"],
            "evidence": digest(cap),
            "placement": digest(doc),
        }
        path = journal.base / "approval" / digest(cap)
        if not path.exists():
            data = encode(record)
            atomic(path, journal.sign(data) + data, new=True)
    else:
        transport.put(folder / (name + ".json"), raw)
        transport.put(folder / (name + ".sig"), sig)
    return digest(doc)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("serve", "preparation", "lanes", "release"))
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--database", type=Path)
    parser.add_argument("--until-ns", type=int)
    parser.add_argument("--model")
    parser.add_argument("--stratum")
    args = parser.parse_args()
    os.umask(0o077)
    root = private_dir(args.private)
    if args.action == "serve":
        require(
            args.database and args.database.is_absolute() and args.until_ns,
            "supervised service",
        )
        until, stop = _supervision(root / "fleet", args.until_ns)
        deadline.guarded(lambda: serve(root, args.database, until), stop, args.until_ns)
    else:
        clock = campaign.require_clock(root)
        end = campaign.limit(clock)
        stop, limit = (end - clock["close_ns"], end)
        if args.action == "preparation":
            stop, limit = deadline.preparation(root)
        print(
            deadline.guarded(
                lambda: authorize(root, args.action, args.model, args.stratum),
                stop,
                limit,
            )
        )


if __name__ == "__main__":
    main()
