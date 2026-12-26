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
from . import budget, graph, material, transport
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
    slot = config["slots"][name]
    lane = private_dir(Path(slot["root"]))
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
    return {"enrolled": name}


def start(root):
    permit = budget.approved(root / "fleet", "activation")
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
    return campaign.start(root)


def operate(args):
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
    if verb == "capacity":
        if args.input:
            return budget.preview(read(args.input), graph.compile_plan())
        return graph.structural() | {
            "unmeasured": list(budget.PHASES)
            + list(budget.OVERHEAD)
            + ["combined trials", "eligible slots"],
            "course_headroom_ns": budget.COURSE_END - time.time_ns(),
            "status": status(root),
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
        return start(root)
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
        return material.stage(
            root, args.source, args.priority, lambda: campaign.require_clock(root)
        )
    if verb == "enroll":
        return enroll(root, args.lane, dev)
    if verb == "import-host":
        config = budget.approved(root / "fleet", "lanes")
        require(not dev, "production host only")
        return transport.qualification(
            root, Path(config["slots"][args.lane]["root"]), ns, args.stratum
        )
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
            atomic(Path(c.slots[args.lane]["root"]) / "stop", b"")
            with c.db:
                c.log("retired", lane=args.lane)
        if verb == "assess":
            c.assess()
        if verb == "recover":
            c.reconcile()
        if verb == "dispatch":
            from contextlib import closing

            from .events import Changes

            with closing(Changes()) as events:
                events.watch([root / "fleet"])
                fenced = None
                while c.row()["mode"] in ("running", "drain"):
                    events.watch([root / "fleet/notices" / k for k in c.slots])
                    try:
                        c.step()
                        fenced = None
                    except (ValueError, FileNotFoundError) as error:
                        if not c.db.execute(
                            "select 1 from attempts where ended is null"
                        ).fetchone():
                            raise
                        if str(error) != fenced:
                            fenced = str(error)
                            with c.db:
                                c.log("fenced", reason=fenced)
                    if (
                        not c.db.execute(
                            "select 1 from attempts where ended is null"
                        ).fetchone()
                        and not c.db.execute(
                            "select 1 from tasks where state='ready'"
                        ).fetchone()
                    ):
                        break
                    events.wait(1)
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
    parser.add_argument("--lane")
    parser.add_argument("--stratum")
    parser.add_argument("--priority", type=int, choices=range(3))
    parser.add_argument("--activate", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--development", action="store_true")
    mode.add_argument("--production", action="store_true")
    os.umask(0o077)
    print(json.dumps(operate(parser.parse_args()), indent=2))


if __name__ == "__main__":
    main()
