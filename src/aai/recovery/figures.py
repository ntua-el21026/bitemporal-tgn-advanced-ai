"""One panel per matched context, with explicit support and observed ranges."""

from collections import defaultdict
from statistics import median

from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

_COLORS = {"A": "#3E4554", "B": "#006E85", "C": "#AE4613", "D": "#6455A5"}
_MARKS = {"A": "o", "B": "s", "C": "^", "D": "D"}


def _canvas(view, name, title, subtitle, height):
    fig = Figure(figsize=(10.4, height))
    fig.text(
        0.035,
        1 - 0.34 / height,
        name + "   " + title,
        size=15,
        weight="bold",
        color="#152D42",
    )
    if view["namespace"] == "development":
        subtitle = "Generated inputs only   ·   " + subtitle
    fig.text(0.035, 1 - 0.63 / height, subtitle, size=10, color="#334C62")
    return fig


def _axes(fig, n):
    axes = fig.subplots(n, 1, squeeze=False)[:, 0]
    h = fig.get_figheight()
    fig.subplots_adjust(
        left=0.17, right=0.96, top=1 - 1.08 / h, bottom=0.59 / h, hspace=0.95
    )
    for ax in axes:
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, pad=7, labelsize=10, colors="#23394B")
        ax.xaxis.set_major_locator(MaxNLocator(6))
        ax.grid(axis="x", color="#E2E9F0")
        ax.set_axisbelow(True)
    return axes


def _label(schedule):
    return schedule + (
        "   TGN on CollegeMsg" if schedule < "R05" else "   JODIE on MOOC"
    )


def _differences(ax, rows):
    ax.axvline(0, color="#485C71", lw=1)
    labels = []
    for y, p in enumerate("DCB"):
        values = [r["delta_seconds"] for r in rows if r["policy"] == p]
        labels.append(f"{p} − A    {len(values)}/5")
        if values:
            ax.hlines(y, min(values), max(values), color=_COLORS[p], lw=2)
            ax.scatter(
                values,
                [y] * len(values),
                color=_COLORS[p],
                marker=_MARKS[p],
                s=42,
                zorder=3,
            )
            ax.scatter(median(values), y, marker="|", s=235, color="#162532", zorder=4)
    ax.set_yticks(range(3), labels)
    ax.set_ylim(-0.5, 2.5)
    ax.margins(x=0.08)
    ax.set_xlabel(
        "Paired service difference (s per schedule)    ·    Negative favors the policy",
        labelpad=9,
    )


def _cost(ax, rows):
    for p in "ABCD":
        seq = [r for r in rows if r["policy"] == p]
        if seq:
            ax.scatter(
                [r["peak_pool_bytes"] / 2**20 for r in seq],
                [r["service_seconds"] for r in seq],
                s=75,
                marker=_MARKS[p],
                color=_COLORS[p],
                edgecolors="white",
                linewidths=0.7,
                label=f"{p}   {len(seq)}/5",
            )
    ax.grid(axis="y", color="#E2E9F0")
    ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1.04), frameon=False, fontsize=10)
    ax.set_ylabel("Service (s)")
    ax.set_xlabel("Peak retained checkpoint storage (MiB)", labelpad=8)
    ax.set_xlim(
        left=-max(r["pool_bytes"] for r in rows) / 2**20 * 0.06,
        right=max(r["pool_bytes"] for r in rows) / 2**20 * 1.07,
    )
    ax.margins(y=0.16)


def _cadence(view):
    rows = [r for r in view["schedules"] if r["eligible"]]
    if not rows:
        return
    height = 2.1 + 0.60 * len(rows)
    fig = _canvas(
        view,
        "F24",
        "Gaps between consecutive decisions",
        "Minimum, median, maximum   ·   Selected attempts   ·   ≥ denotes a lower bound",
        height,
    )
    ax = _axes(fig, 1)[0]
    fig.subplots_adjust(left=0.235, right=0.64, top=1 - 1.12 / height)
    labels = []
    for i, r in enumerate(reversed(rows)):
        gaps = [x / r["ticks_per_second"] for x in r["gaps"]]
        labels.append(_label(r["schedule"]))
        if gaps:
            ax.hlines(i, min(gaps), max(gaps), color=_COLORS["B"], lw=2)
            ax.scatter(median(gaps), i, s=55, marker="D", color=_COLORS["B"])
        else:
            ax.text(
                0.5, i, "Single cut", transform=ax.get_yaxis_transform(), ha="center"
            )

        def count(field, r=r):
            n = r[field + "_queries"]
            if n is None:
                return "?"
            lower = r[field + "_unknown"] or r.get(field + "_partial")
            return ("≥" if lower else "") + f"{n:,}"

        for x, value in zip(
            (1.1, 1.35, 1.71),
            (
                len(gaps),
                r["eligible"],
                count("served") + " / " + count("offered"),
            ),
            strict=True,
        ):
            ax.text(
                x,
                i,
                str(value),
                transform=ax.get_yaxis_transform(),
                ha="center",
                va="center",
                size=10,
            )
    for x, label in zip(
        (1.1, 1.35, 1.71), ("Gaps", "Valid / 20", "Served / offered"), strict=True
    ):
        ax.text(
            x, 1.08, label, transform=ax.transAxes, ha="center", size=10, weight="bold"
        )
    ax.set_yticks(range(len(labels)), labels)
    ax.set_ylim(-0.5, len(labels) - 0.5)
    ax.set_xlabel("Realized gap (stream seconds)", labelpad=8)
    yield "F24", fig, "Actual decision gaps in seconds and timing support by schedule."


def panels(view, identifier):
    if identifier == "F24":
        yield from _cadence(view)
        return
    difference = identifier == "F22"
    by_context = defaultdict(list)
    for r in view["pairs" if difference else "resources"]:
        if r["eligible"]:
            by_context[r["schedule"], r["stratum"]].append(r)
    if difference:
        title = "Service time relative to full replay"
        subtitle = "One symbol per matched pair   ·   Bar marks the median   ·   Line spans the observed range"
    else:
        title = "Service time and checkpoint occupancy"
        subtitle = (
            "Software example with a shortened checkpoint stride"
            if view["namespace"] == "development"
            else "One symbol per matched slot   ·   B can create at most one checkpoint and cannot test FIFO eviction"
        )
    groups = sorted(by_context.items())
    for i in range(0, len(groups), 3):
        part = groups[i : i + 3]
        fig = _canvas(
            view,
            identifier,
            title,
            subtitle,
            (2.75 if difference else 3.9) * len(part) + 0.85,
        )
        axes = _axes(fig, len(part))
        if not difference:
            fig.subplots_adjust(right=0.82, left=0.12)
        for ax, ((schedule, stratum), rows) in zip(axes, part, strict=True):
            heading = _label(schedule) + "    ·    Stratum " + stratum
            b = [r for r in rows if r["policy"] == "B"]
            if not difference and b:
                created = sum(r["checkpoints"] for r in b)
                kept = sum(r["retained"] for r in b)
                restores = sum(r["checkpoint_restores"] for r in b)
                heading += f"    ·    B created {created}, retained {kept}, restored {restores}"
            ax.set_title(
                heading,
                loc="left",
                size=11,
                weight="bold",
                pad=9,
            )
            (_differences if difference else _cost)(ax, rows)
        name = identifier if i == 0 else f"{identifier}-{i // 3 + 1}"
        yield (
            name,
            fig,
            title + ". " + subtitle + ". Support uses five scheduled repetitions.",
        )
