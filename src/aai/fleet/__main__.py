"""Offline by default. No command contacts a provider or issues a scientific clearance."""

import argparse
import fcntl
import json
import os
import secrets
import time
from pathlib import Path

from .. import campaign
from ..design import require
from ..evidence import read
from ..journal import Journal, atomic, private_dir
from ..lineage import digest, fields
from ..recovery.store import Store
from . import authority, budget, deadline, graph, material, storage, transport
from .controller import Controller, control, status


def enroll(root, name, dev):
    config = (
        read(root / "fleet/lanes.json")
        if dev
        else budget.approved(root / "fleet", "lanes")
    )
    ns = "development" if dev else "production"
    fields(config, namespace=ns, code=budget.code())
    require(name.isidentifier(), "lane name")
    if not dev:
        from .preparation import check_lanes

        check_lanes(root, config["slots"])
    slot = config["slots"][name]
    path = private_dir(Path(slot["root"]))
    require(
        not path.is_relative_to(root) and not root.is_relative_to(path),
        "distinct mounted root",
    )
    with transport.mounted(path, ns) as lane:
        return _enroll(root, lane, ns, name, dev)


def _enroll(root, lane, ns, name, dev):
    require(
        not lane.is_relative_to(root) and not root.is_relative_to(lane), "distinct root"
    )
    key = root / "fleet/keys" / name
    if not key.exists():
        atomic(key, secrets.token_bytes(32), new=True)
    transport.put(lane / "link.key", key.read_bytes())
    j = Journal(lane, ns, True)
    if not dev:
        notice = root / "fleet/notices" / name
        notice.mkdir(mode=0o700, parents=True, exist_ok=True)
        transport.relay(Journal(root, ns), j, "clock")
        config = budget.approved(root / "fleet", "lanes")
        for field in dict.fromkeys(
            (
                *authority.chain(root / "fleet"),
                "activation.json",
                "activation.sig",
                *(("lanes.json", "lanes.sig") if "standing" in config else ()),
            )
        ):
            transport.put(lane / "fleet" / field, (root / "fleet" / field).read_bytes())
    return {"enrolled": name}


def start(root, profile=None):
    permit = budget.approved(root / "fleet", "activation")
    require(permit.get("profile") == profile, "explicit activation profile required")
    fields(
        permit,
        namespace="production",
        stage="preparation",
        plan=graph.structural()["plan"],
        code=budget.code(),
        approved=True,
        paid=False,
        stops_verified=True,
    )
    require(
        permit["from_ns"]
        <= time.time_ns()
        < min(permit["until_ns"], budget.COURSE_END),
        "activation window",
    )
    require(
        budget.natural(permit["close_ns"])
        and permit["until_ns"] <= permit["prepare_until_ns"] <= budget.COURSE_END
        and time.time_ns() + permit["close_ns"] < permit["prepare_until_ns"],
        "preparation boundary",
    )
    if profile == authority.PROFILE:
        custody = authority.custody(permit)
        require(
            time.time_ns() + permit["close_ns"] < custody["until_ns"],
            "no archive access window",
        )
    return campaign.start(root, permit)


def dispatch(c, until):
    from contextlib import closing

    from .events import Changes

    folder = c.folder
    started = time.time_ns()
    delay = 0.1
    clock = c.config.get("clock", {})
    pending = "continuation" in clock
    with closing(Changes()) as events:
        (folder / "responses").mkdir(mode=0o700, exist_ok=True)
        events.watch([folder / "responses"])
        while c.row()["mode"] in ("running", "drain"):
            now = time.time_ns()
            if pending and now >= clock["deadline_ns"]:
                from .elapsed import observe

                with c.db:
                    observe(c.db, clock, now)
                pending = False
            if now >= until:
                with c.db:
                    c.log(
                        "wait deadline",
                        elapsed_ns=now - started,
                        requires="resume supervision under current authority",
                    )
                return
            events.watch([folder / "notices" / k for k in c.slots])
            try:
                issued = c.step()
            except (ValueError, TypeError, KeyError, OSError) as exc:
                if getattr(c, "invalid", None) != str(exc):
                    with c.db:
                        c.log(
                            "invalid authority",
                            reason=str(exc),
                            requires="repair evidence before issue",
                        )
                    c.invalid = str(exc)
                issued = []
            if c.row()["mode"] not in ("running", "drain"):
                break
            active = c.db.execute(
                "select min(expires) from attempts where ended is null"
            ).fetchone()[0]
            if active is None and c.row()["mode"] == "drain":
                c.reconcile()
                break
            if (
                active is None
                and not c.db.execute(
                    "select 1 from tasks where state='ready'"
                ).fetchone()
            ):
                c.wait(
                    "phase ended",
                    "inspect failed obligations or obtain the next assessment",
                )
                break
            # No polling during a clean bracket. Only the local notice or
            # reservation boundary enables a read of that timing host.
            delay = 0.1 if issued else min(5.0, delay * 2)
            stop = c.wakeup(now, until) if active is not None else until
            for retry in (getattr(c, "retry_ns", None), getattr(c, "next_open", None)):
                if retry and retry > now:
                    stop = min(stop, retry)
            if pending:
                stop = min(stop, clock["deadline_ns"])
            timeout = max(0, min(delay, (stop - time.time_ns()) / 1e9))
            reader = getattr(c, "readback", None)
            pool = reader or getattr(c, "verification", None)
            if pool is not None and pool.fd is not None and pool.fd >= 0:
                events.wait(timeout, pool.fd, consume=reader is None)
            else:
                events.wait(timeout)


def operate(args, *, guarded=False):
    verb = args.command
    if verb == "plan":
        return graph.structural() | {"code": budget.code()}
    require(args.private is not None, "private root required")
    root = private_dir(args.private)
    if verb == "status":
        return status(root)
    if verb == "matrix":
        result = material.matrix(root)
        require(
            args.output and args.output.resolve().is_relative_to(root), "private output"
        )
        atomic(args.output, json.dumps(result, indent=2).encode(), new=True)
        return result["accessible_builds"]
    if verb == "storage":
        return storage.inventory({"controller": root})
    if verb == "capacity":
        if args.input:
            return budget.preview(read(args.input), graph.compile_plan())
        now = time.time_ns()
        info = status(root)
        started = None
        if (root / "n03/production/clock").is_file():
            journal = Journal(root, "production")
            contents = (journal.base / "clock").read_bytes()
            require(journal.sign(contents[32:]) == contents[:32], "clock identity")
            started = json.loads(contents[32:])["start_ns"]
        return graph.structural() | {
            "unmeasured": list(budget.PHASES)
            + list(budget.OVERHEAD)
            + ["approval", "combined trials", "eligible slots"],
            "course_headroom_ns": budget.COURSE_END - now,
            "part_b_planning_slack_ns_after_full_A": budget.COURSE_END
            - (started or now)
            - (120 + 72) * 3600 * 10**9,
            "part_a_start_ns": started,
            "status": info,
        }
    require(args.development or args.production, "explicit namespace required")
    dev = args.development
    ns = "development" if dev else "production"
    if verb == "rehearse":
        from .rehearsal import rehearse

        require(dev, "generated namespace only")
        return rehearse(root)
    if verb == "start":
        require(not dev and args.activate, "explicit activation required")
        return start(root, args.profile)
    if (
        not dev
        and not guarded
        and verb
        in (
            "stage",
            "dispatch",
            "reduce",
            "assess",
            "recover",
            "import-host",
            "enroll",
            "retire",
        )
    ):
        if verb in ("stage", "import-host", "enroll"):
            stop, end = deadline.preparation(root, staging=verb == "stage")
        else:
            clock = campaign.require_clock(root)
            end = campaign.limit(clock)
            stop = end - clock["close_ns"]
        require(
            verb != "dispatch" or args.until_ns, "explicit dispatch deadline required"
        )
        if args.until_ns is not None:
            now = time.time_ns()
            require(now < args.until_ns < stop, "explicit deadline before safe close")
            end = args.until_ns + (end - stop)
            stop = args.until_ns
            if verb == "dispatch":
                args.until_ns -= min(end - stop, (stop - now) // 4)
        return deadline.guarded(lambda: operate(args, guarded=True), stop, end)
    if verb == "reduce":
        from ..recovery.report import issue

        require(args.output, "new controlled directory required")
        return issue(Store(root, ns), args.output)
    if verb == "worker":
        from .agent import Agent

        return Agent(root, dev).serve()
    if verb in ("pause", "resume", "close"):
        require(status(root).get("namespace") == ns, "namespace")
        control(root, verb)
        return status(root)
    if not dev and verb not in ("recover", "cut", "retire"):
        campaign.require_clock(root)
    if verb == "stage":
        require(
            not dev and args.activate and args.source and args.priority is not None,
            "controlled stage",
        )

        def active():
            deadline.check_write()
            campaign.require_clock(root)

        return material.stage(root, args.source, args.priority, active)
    if verb == "enroll":
        return enroll(root, args.lane, dev)
    if verb == "import-host":
        config = budget.approved(root / "fleet", "lanes")
        from .preparation import check_lanes

        require(not dev, "production host only")
        check_lanes(root, config["slots"])
        with transport.mounted(Path(config["slots"][args.lane]["root"]), ns) as lane:
            return transport.qualification(root, lane, ns, args.stratum)
    if verb == "cut":
        # A separate pricing process may read a consistent cut during dispatch.
        c = Controller(root, dev)
        try:
            c.db.execute("begin")
            cut = c.cut()
            return {"cut": cut, "cut_id": digest(cut), "code": c.version}
        finally:
            c.db.close()
    with (root / "fleet/controller.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        c = Controller(root, dev, create=verb == "init")
        if verb == "retire":
            require(
                c.row()["mode"] in ("paused", "closed"), "drain before retiring a lane"
            )
            with transport.mounted(Path(c.slots[args.lane]["root"]), ns) as lane:
                atomic(lane / "stop", b"")
            with c.db:
                c.log("retired", lane=args.lane)
        if verb == "assess":
            c.assess()
        if verb == "recover":
            c.reader_refused = True
            c.reconcile()
        if verb == "dispatch":
            require(
                args.until_ns and time.time_ns() < args.until_ns,
                "explicit future supervision cutoff",
            )
            c.supervise_until = args.until_ns
            from . import capture

            try:
                dispatch(c, args.until_ns)
            finally:
                capture.shutdown(c)
        return status(root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        nargs="?",
        default="plan",
        choices=[
            "plan",
            "status",
            "matrix",
            "capacity",
            "storage",
            "rehearse",
            "start",
            "stage",
            "init",
            "enroll",
            "retire",
            "worker",
            "dispatch",
            "assess",
            "cut",
            "import-host",
            "pause",
            "resume",
            "recover",
            "close",
            "reduce",
        ],
    )
    for name in ("private", "input", "output", "source"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--until-ns", type=int)
    parser.add_argument("--lane")
    parser.add_argument("--stratum")
    parser.add_argument("--priority", type=int, choices=range(3))
    parser.add_argument("--profile", choices=[authority.PROFILE])
    parser.add_argument("--activate", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--development", action="store_true")
    mode.add_argument("--production", action="store_true")
    os.umask(0o077)
    print(json.dumps(operate(parser.parse_args()), indent=2))


if __name__ == "__main__":
    main()
