"""Plan by default. Acquisition requires a named member, condition and explicit mode."""

import argparse
import json
import os
import time
from pathlib import Path

from .design import read_design, require
from .journal import Journal, atomic, encode, private_dir
from .plan import plan


def start(private, permit):
    """Call once immediately before the first authorized input preparation."""
    root = private_dir(private)
    require(
        not (root / "n03" / "production").exists()
        and not (root / "admissions").exists(),
        "clock or prior experimental material already exists",
    )
    from .fleet import authority
    from .lineage import digest

    require("continuation" not in permit, "continuation cannot start a second clock")
    extra = {}
    if "profile" in permit:
        require(permit == authority.activation(root / "fleet"), "changed activation")
        if "google_controller" in permit:
            ledger = root / "fleet/control.sqlite"
            require(not os.path.lexists(ledger), "existing controller ledger")
            authority.controller_ledger(permit, ledger.parent)
        extra = {k: permit[k] for k in ("profile", "policy", "run", "hard_ns")}
    now = time.time_ns()
    require(permit["from_ns"] <= now < permit["until_ns"], "expired activation")
    store = Journal(root, "production", True)
    body = encode(
        {
            **extra,
            "design": "AAI-A-1.0",
            "start_ns": now,
            "activation": digest(permit),
            "close_ns": permit["close_ns"],
            "deadline_ns": now + 120 * 3600 * 10**9,
        }
    )
    atomic(store.base / "clock", store.sign(body) + body, new=True)
    return require_clock(root)


def limit(clock):
    """Effective closure of an authenticated clock. Earlier clocks stay bounded."""
    from .fleet.budget import COURSE_END

    hard = clock.get("hard_ns", COURSE_END)
    if "continuation" in clock:
        require(
            clock.get("profile") == "single-operator-v1" and "hard_ns" in clock,
            "unsigned continuation",
        )
        return min(COURSE_END, hard)
    return min(COURSE_END, hard, clock["deadline_ns"])


def require_clock(private):
    store = Journal(private, "production")
    data = (store.base / "clock").read_bytes()
    require(store.sign(data[32:]) == data[:32], "clock identity")
    clock = json.loads(data[32:])
    if "profile" in clock:
        from .fleet import authority

        permit = authority.activation(private / "fleet")
        authority.check_clock(clock, permit)
        if "continuation" in clock:
            require(
                time.time_ns() >= permit["continuation"]["issued_ns"],
                "continuation not yet effective",
            )
    require(
        clock["design"] == "AAI-A-1.0"
        and time.time_ns() < limit(clock)
        and not (store.base / "closed").exists()
        and clock["start_ns"] <= time.time_ns()
        and clock["deadline_ns"] == clock["start_ns"] + 120 * 3600 * 10**9,
        "experiment outside authorized window",
    )
    return clock


def worker(study, root, u, development):
    from .admission import consume, decision_path, generated
    from .worker import Worker

    if development:
        case = generated(u.model, u.dataset, u.training_seed)
    else:
        require_clock(root)
        path = decision_path(root, (u.dataset, u.model, u.training_seed))
        case = consume(root, json.loads(path.read_text()))
    return Worker(study, case, Journal(root, case.namespace, create=development))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=("plan", "start", "execute", "reduce", "ready"),
        default="plan",
        nargs="?",
    )
    parser.add_argument("--private", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--unit")
    parser.add_argument("--children", type=int, nargs="+")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--development", action="store_true")
    mode.add_argument("--production", action="store_true")
    args = parser.parse_args(argv)
    os.umask(0o077)
    study = read_design()
    units = plan(study)
    if args.action == "plan":
        from .publication import design_edition

        if args.output:
            design_edition(study, units, args.output, args.private)
        print(json.dumps({"units": len(units), "streams": list(study.workloads())}))
        return
    if not args.private or not (args.production or args.development):
        parser.error("Choose an external private root and explicit namespace")
    root = private_dir(args.private)
    if args.action == "start":
        require(args.production, "clock is only for authorized preparation")
        parser.error("Use aai.fleet start with the signed activation decision")
    else:
        from .recovery.host import shared

        with shared(root):
            _run(study, units, root, args)


def _run(study, units, root, args):
    if args.action == "execute":
        require(args.development, "production grants require aai.fleet dispatch")
        require(args.unit in units, "one exact issued unit key required")
        unit = units[args.unit]
        w = worker(study, root, unit, args.development)
        print(
            w.journal.namespace,
            unit.key,
            "committed groups or searches",
            w.execute(unit, args.children),
        )
    else:
        from .publication import reduce_store

        if args.action == "ready":
            if args.production:
                require_clock(root)
            if args.unit:
                from .publication import frontier
                from .sealed import open_case
                from .worker import Worker

                require(args.unit in units, "unknown diagnostic unit")
                u = units[args.unit]
                if args.development:
                    w = worker(study, root, u, True)
                else:
                    case = open_case(root, (u.dataset, u.model, u.training_seed))
                    w = Worker(study, case, Journal(root, "production"), readonly=True)
                print(json.dumps(frontier(w, [u.key])))
                return

        require(
            not args.development or args.unit in units,
            "select one development member by unit",
        )
        require(args.action == "ready" or args.output, "output required")
        result = reduce_store(
            study,
            units,
            root,
            args.development,
            args.output,
            args.unit,
            args.action == "ready",
        )
        print(json.dumps(result))


if __name__ == "__main__":
    main()
