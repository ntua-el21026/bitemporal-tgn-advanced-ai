"""Plan offline by default. Every command with data requires an explicit namespace."""

import argparse
import json
import os
from pathlib import Path

from ..design import require
from ..journal import private_dir
from . import workload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        nargs="?",
        default="plan",
        choices=(
            "plan",
            "prepare",
            "assess",
            "qualify",
            "scope",
            "release",
            "execute",
            "verify",
            "reduce",
            "report",
            "restore-inputs",
            "exercise",
        ),
    )
    parser.add_argument("--private", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--model", choices=("M1", "M2"))
    parser.add_argument("--cpu", type=int)
    parser.add_argument("--key")
    parser.add_argument("--independent", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--development", action="store_true")
    mode.add_argument("--production", action="store_true")
    a = parser.parse_args()
    action = a.action
    if action == "plan":
        print(json.dumps(workload.inventory()))
        return
    if action == "report":
        from .report import open_report, render

        view = open_report()
        print(json.dumps(view["coverage"]))
        render(view)
        return
    if a.private is None or not (a.production or a.development):
        parser.error("Choose an external private root and namespace")
    os.umask(0o077)
    from . import commands, gates, host, inputs
    from .store import Store

    root = private_dir(a.private)
    ns = "production" if a.production else "development"
    if a.independent:
        require(
            a.production
            and action in ("restore-inputs", "exercise", "scope", "qualify", "release"),
            "independent branch",
        )
    if action in ("prepare", "release", "scope") and not a.model:
        parser.error("Choose a designated model")
    store = Store(
        root, ns, create=action in ("qualify", "prepare"), exercise=a.independent
    )
    if action == "execute":
        require(
            a.key in commands.batches(), "one matched block or separate comparison key"
        )
        commands.execute(store, a.key)
        print("Closed attempt ledger", a.key)
        return
    if action == "qualify":
        require(a.cpu is not None, "one fixed CPU")
        print(gates.qualify(store, (a.cpu,), a.model))
        return
    if action in ("restore-inputs", "exercise"):
        from . import independent

        require(a.independent, "restored physical copy required")
        print(
            independent.prepare(root)
            if action == "restore-inputs"
            else independent.run(root)
        )
        return
    with host.shared(root):
        if action == "prepare":
            result = inputs.prepare(store, a.model)
        elif action == "assess":
            result = gates.assess(store)
        elif action == "scope":
            result = gates.review_inputs(store, a.model)
        elif action == "release":
            result = gates.release(store, a.model)
        elif action == "verify":
            rows = commands.verify(store, a.key)
            result = [
                {k: r[k] for k in ("slot", "status", "eligible", "reason", "verified")}
                for r in rows
            ]
        else:
            from .report import issue

            require(
                not a.key and a.output and a.output.resolve().is_relative_to(root),
                "protected reduction directory",
            )
            result = issue(store, a.output)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
