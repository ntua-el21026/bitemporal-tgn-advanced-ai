"""Private integration control. Use a fresh owner-only directory outside the checkout."""

import os
import sys
from pathlib import Path
from unittest.mock import patch

from aai.design import read_design, require
from aai.recovery import commands, gates, host, inputs, report
from aai.recovery.store import Store


def acquire(store):
    for model, schedule in (("M1", "R02"), ("M2", "R06")):
        gates.qualify(store, (min(os.sched_getaffinity(0)),), model)
        with host.shared(store.root):
            inputs.prepare(store, model)
            gates.release(store, model)
        for suffix in ("2", "profile/D", "diagnostic", "native"):
            commands.execute(store, schedule + "/" + suffix)
    report.issue(store, store.root / "tables")


def inspect(store):
    from aai.recovery.figures import panels

    folder = store.root / "tables"
    v = report.open_report(folder, development=True)
    require(
        v["coverage"]["minimal"]["eligible"] == 8
        and v["coverage"]["audit"]["verified"] == 10
        and len(v["profiles"]) == 2
        and len(v["resources"]) == 8
        and v["coverage"]["diagnostic"]["eligible"] == 2
        and v["coverage"]["native"]["attempted"] == 2,
        "development coverage",
    )
    for number in ("F22", "F23", "F24"):
        ((name, fig, title),) = panels(v, number)
        fig.savefig(folder / (name + ".png"), dpi=90, bbox_inches="tight")
        fig.savefig(
            folder / (name + ".svg"), bbox_inches="tight", metadata={"Title": title}
        )
    print(
        "Both routes, four policies, separate profiles and comparisons, all three panels"
    )

    # Perturb one authenticated B observation after decoding, before verification.
    # A rank-only check would accept this unaltered reciprocal rank.
    get = store.get

    def changed(key, **kwargs):
        data = get(key, **kwargs)
        if key == "attempts/R02/2/0/3/answers":
            groups = data["result"]["groups"]

            class Changed:
                record = groups.record

                def __len__(self):
                    return len(groups)

                def __iter__(self):
                    for i, group in enumerate(groups):
                        if i == 1:
                            group["answers"][0]["outcome"]["ties"].append(-1)
                        yield group

            data["result"]["groups"] = Changed()
        return data

    with patch.object(store, "get", side_effect=changed):
        rows = commands.verify(store, "R02/2")
    require(len(rows) == 4 and sum(r["eligible"] for r in rows) == 3, "local exclusion")
    study = read_design()
    edition = report.open_edition(study, folder / "n03", development=True)
    view, files = report._tables(study, list(report._project(rows)), edition)
    require(b"R02,B," in files["F22.csv"], "lost planned pair")
    require(
        all(r["delta_seconds"] is None for r in view["pairs"] if r["policy"] == "B")
        and all(r["speedup"] is None for r in view["summary"] if r["policy"] == "B")
        and not any(r["policy"] == "B" for r in view["resources"]),
        "leaked invalid comparison",
    )
    ((_, fig, _),) = panels(view | {"namespace": store.namespace}, "F22")
    require("0/5" in fig.axes[0].get_yticklabels()[-1].get_text(), "B visible in F22")
    try:
        report.open_report(folder)
    except ValueError:
        pass
    else:
        raise AssertionError("development release")
    print(
        "Changed tie rejected at fixed rank, B withdrawn through plots, public scope closed"
    )


if __name__ == "__main__":
    os.umask(0o077)
    store = Store(Path(sys.argv[1]), "development", create=True)
    if len(sys.argv) == 2:
        acquire(store)
    else:
        require(sys.argv[2:] == ["--inspect"], "unexpected option")
    inspect(store)
