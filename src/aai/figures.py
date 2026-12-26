"""Static exhibits. All empirical marks use the supplied compact tables."""

from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.patches import FancyBboxPatch, Patch
from matplotlib.ticker import PercentFormatter

from .design import NAMES

INK, BLUE, TEAL, GOLD = "#172F46", "#30669B", "#007669", "#AD480D"
PALE, RULE = "#E8F0F6", "#D1DFE8"


def _sheet(title, subtitle, height):
    fig = Figure(figsize=(10.5, height), facecolor="white")
    fig.text(
        0.02, 1 - 0.22 / height, title, size=15, color=INK, weight="bold", va="top"
    )
    fig.text(0.02, 1 - 0.55 / height, subtitle, size=10.4, color=INK, va="top")
    return fig


def _axes(fig, rows, split=0.56):
    left, right = fig.subplots(1, 2, gridspec_kw={"width_ratios": [split, 1 - split]})
    fig.subplots_adjust(left=0.17, right=0.97, top=0.73, bottom=0.22, wspace=0.23)
    for ax in (left, right):
        ax.set_ylim(len(rows) - 0.5, -0.5)
        ax.set_yticks(
            range(len(rows)), [NAMES[r["dataset"]] for r in rows] if ax is left else []
        )
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, pad=6, labelsize=10, colors=INK)
        ax.grid(axis="x", color=RULE, linewidth=0.7)
        ax.set_axisbelow(True)
    return left, right


def _legend(fig, handles):
    fig.legend(
        handles=handles,
        loc="lower center",
        ncols=len(handles),
        frameon=False,
        bbox_to_anchor=(0.50, 0.006),
        fontsize=10,
        labelcolor=INK,
    )


def partitions(rows):
    fig = _sheet(
        "F01   Physical streams and split boundaries",
        "One bar per release. Each stack ends at 100% of retained events. Points show the corresponding count.",
        4.7,
    )
    a, b = _axes(fig, rows)
    a.set_title("Chronological shares", color=INK, fontsize=11)
    b.set_title("Physical events · logarithmic scale", color=INK, fontsize=11)
    colors = [BLUE, TEAL, GOLD]
    for i, r in enumerate(rows):
        n = int(r["events"])
        left = 0
        for color, k, hatch in zip(
            colors, ("train", "validation", "test"), ("", "//", "..")
        ):
            width = int(r[k]) / n
            a.barh(
                i,
                width,
                left=left,
                color=color,
                height=0.57,
                hatch=hatch,
                edgecolor="white",
            )
            left += width
        b.plot(n, i, "o", color=BLUE)
        b.annotate(
            f"{n:,}",
            (n, i),
            xytext=(8, 0),
            textcoords="offset points",
            va="center",
            color=INK,
            fontsize=10,
        )
    a.set_xlim(0, 1)
    a.xaxis.set_major_formatter(PercentFormatter(1))
    b.set_xscale("log")
    b.set_xlim(3e4, 8e6)
    b.tick_params(which="minor", length=0)
    _legend(
        fig,
        [
            Patch(facecolor=c, edgecolor="white", hatch=h, label=s)
            for c, h, s in zip(
                colors, ("", "//", ".."), ("Training", "Validation", "Test")
            )
        ],
    )
    return fig


def spacing(rows, ties):
    fig = _sheet(
        "F02   Gaps between ticks and multiplicity within ticks",
        "Gaps use consecutive distinct ticks in each release. Each bar partitions all timestamp groups by physical size.",
        4.9,
    )
    a, b = _axes(fig, rows, 0.48)
    a.set_title("Gap in seconds · logarithmic scale", fontsize=11, color=INK)
    b.set_title("Group size distribution", fontsize=11, color=INK)
    bins = [(1, 1), (2, 2), (3, 9), (10, float("inf"))]
    colors = [PALE, BLUE, TEAL, GOLD]
    textures = ["", "", "///", ".."]
    for i, r in enumerate(rows):
        x = [int(r[f"gap_p{p}"]) / int(r["ticks_per_second"]) for p in (10, 50, 90, 99)]
        a.plot([x[0], x[2]], [i, i], color=BLUE, linewidth=2, marker="|", ms=10)
        a.plot(x[3], i, "^", mfc="white", mec=GOLD, ms=8)
        a.plot(x[1], i, "o", color=INK, ms=5)
        left = 0
        for color, hatch, (low, high) in zip(colors, textures, bins):
            count = sum(
                int(t["groups"])
                for t in ties
                if t["dataset"] == r["dataset"] and low <= int(t["size"]) <= high
            )
            width = count / int(r["groups"])
            b.barh(
                i,
                width,
                left=left,
                height=0.55,
                color=color,
                hatch=hatch,
                edgecolor="white",
                linewidth=0,
            )
            left += width
    a.set_xscale("log")
    a.tick_params(which="minor", length=0)
    b.set_xlim(0, 1)
    b.xaxis.set_major_formatter(PercentFormatter(1))
    _legend(
        fig,
        [
            Line2D([], [], c=BLUE, marker="|", label="P10–P90"),
            Line2D([], [], c=INK, marker="o", ls="", label="P50"),
            Line2D([], [], c=GOLD, marker="^", mfc="white", ls="", label="P99"),
            *[
                Patch(facecolor=c, edgecolor="white", hatch=h, label=s)
                for c, h, s in zip(colors, textures, ("1", "2", "3–9", "10+ events"))
            ],
        ],
    )
    return fig


def exposure(rows):
    fig = _sheet(
        "F03   Source concentration and repeated interactions",
        "Top 1% of sources (rounded up) by orientation count. Repeat share uses physical events across the whole release.",
        4.5,
    )
    axes = _axes(fig, rows, 0.5)
    for ax, field, base, title, color, marker in zip(
        axes,
        ("top_events", "repeats"),
        ("source_exposures", "events"),
        ("Share of source exposures", "Share after first pair occurrence"),
        (BLUE, TEAL),
        ("o", "D"),
    ):
        ax.set_title(title, fontsize=11, color=INK)
        for i, r in enumerate(rows):
            x = int(r[field]) / int(r[base])
            ax.hlines(i, 0, x, color=color, linewidth=1.6)
            ax.plot(x, i, marker, color=color, clip_on=False)
            ax.annotate(
                f"{x:.1%}",
                (x, i),
                xytext=(-9 if x > 0.8 else 9, 7 if x > 0.8 else 0),
                textcoords="offset points",
                va="center",
                ha="right" if x > 0.8 else "left",
                fontsize=10,
                color=INK,
            )
        ax.set_xlim(0, 1)
        ax.xaxis.set_major_formatter(PercentFormatter(1))
    fig.text(
        0.17,
        0.04,
        "HighSchool2013 contributes two source orientations and one physical contact per row.",
        color=INK,
        fontsize=10,
    )
    return fig


def clocks(events, decisions):
    fig = _sheet(
        "S01   When can an event enter the state?",
        "Illustrative point stream · each segment spans occurrence to arrival. Dashed lines mark group reads.",
        4.5,
    )
    ax = fig.add_axes((0.09, 0.24, 0.87, 0.53))
    for r in decisions:
        ax.axvline(r.tick, ls="--", color=INK, lw=1)
        ax.text(
            r.tick,
            1.04,
            f"r = {r.tick}",
            transform=ax.get_xaxis_transform(),
            ha="center",
            color=INK,
        )
    for i, e in enumerate(events):
        ax.plot([e.tick, e.available], [i, i], color=BLUE, lw=2)
        ax.plot(e.tick, i, "o", mec=BLUE, mfc="white", ms=10, mew=2)
        ax.plot(e.available, i, "D", color=GOLD, ms=4)
    ax.set_yticks(range(len(events)), [e.event_id for e in events])
    ax.set_ylim(len(events) - 0.4, -0.6)
    ax.set_xticks(range(10, 25))
    ax.set_xlabel("Illustrative tick")
    ax.spines[:].set_visible(False)
    ax.grid(axis="x", color=RULE, lw=0.6)
    ax.set_axisbelow(True)
    _legend(
        fig,
        [
            Line2D([], [], c=BLUE, mfc="white", marker="o", ls="", label="Event time"),
            Line2D([], [], c=GOLD, marker="D", ls="", label="Availability"),
            Line2D([], [], c=INK, ls="--", label="Decision"),
        ],
    )
    return fig


def diagram(rows, model=False):
    if model:
        title = "S02   What the chronological predictor reads"
        subtitle = "State → representation → ranking head. The last column identifies the training loss."
        keys = ("model", "variant", "store", "read", "head", "objective")
        labels = ("ID", "Variant", "Mutable state", "Read path", "Score", "Loss")
        centers = (0.04, 0.15, 0.35, 0.57, 0.76, 0.92)
    else:
        title = "S05   From physical rows to a comparison"
        subtitle = (
            "Study design · each check limits what can be inferred from the next step."
        )
        keys = ("stage", "input", "operation", "check")
        labels = ("Step", "Evidence", "Transformation", "Required check")
        centers = (0.055, 0.23, 0.525, 0.84)
    fig = _sheet(title, subtitle, 5.1)
    ax = fig.add_axes((0.01, 0.04, 0.98, 0.79))
    ax.set_xlim(0, 1)
    ax.set_ylim(len(rows) + 0.05, -1)
    ax.axis("off")
    for x, label in zip(centers, labels):
        ax.text(
            x,
            -0.53,
            label,
            weight="bold",
            ha="center",
            va="center",
            color=INK,
            fontsize=10,
        )
    for i, r in enumerate(rows):
        if i % 2 == 0:
            ax.axhspan(i + 0.03, i + 0.97, color=PALE, linewidth=0)
        ax.add_patch(
            FancyBboxPatch(
                (centers[0] - 0.028, i + 0.16),
                0.056,
                0.68,
                boxstyle="round,pad=0.002,rounding_size=0.01",
                linewidth=0,
                facecolor=INK,
            )
        )
        if not model and i + 1 < len(rows):
            ax.plot([centers[0]] * 2, [i + 0.8, i + 1.2], color=INK, lw=1)
        for j, (x, k) in enumerate(zip(centers, keys)):
            ax.text(
                x,
                i + 0.5,
                r[k],
                va="center",
                ha="center",
                size=10.4 if model else 11,
                color="white" if j == 0 else TEAL if j == len(keys) - 1 else INK,
            )
        if model:
            for x in (0.46, 0.68):
                ax.text(x, i + 0.5, "→", ha="center", va="center", color=BLUE)
    return fig


def baselines(pairs):
    fig = _sheet(
        "F04   Chronological P-core test results",
        "One point per supported predictor. Each label gives the number of usable seeds out of five. Higher MRR is better.",
        12.5,
    )
    axes = fig.subplots(3, 2)
    fig.subplots_adjust(
        left=0.125, right=0.97, top=0.90, bottom=0.095, wspace=0.40, hspace=0.34
    )
    for ax, ds in zip(axes.flat, NAMES):
        group = [r for r in pairs if r["dataset"] == ds]
        ax.set_title(
            NAMES[ds], fontsize=12, weight="bold", color=INK, loc="left", pad=6
        )
        ax.set_ylim(len(group) - 0.4, -0.6)
        ax.set_yticks(range(len(group)), [f"{r['model']}   {r['n']}/5" for r in group])
        ax.set_xlim(-0.015, 1.015)
        ax.set_xticks([0, 0.25, 0.5, 0.75, 1])
        ax.set_axisbelow(True)
        ax.grid(axis="x", color=RULE, lw=0.7)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, pad=5, labelsize=9.6, colors=INK)
        for i, row in enumerate(group):
            ax.axhline(i, color=PALE, zorder=0, lw=1)
            if not row["n"]:
                ax.text(
                    0.5,
                    i,
                    "unavailable",
                    color="#505D6A",
                    ha="center",
                    va="center",
                    fontsize=9.5,
                    bbox={"facecolor": "white", "edgecolor": "none", "pad": 1},
                )
            for j, value in enumerate(row["seeds"]):
                if value is not None:
                    ax.plot(value, i + 0.15 * (j - 2.8), "o", ms=3.9, color=BLUE)
            if row["mean"] is not None:
                ax.plot(
                    row["mean"], i + 0.39, "D", ms=5.5, color=GOLD, mec="white", mew=0.7
                )
    fig.text(
        0.53,
        0.065,
        "Weighted mean reciprocal rank (MRR) per seed",
        ha="center",
        color=INK,
    )
    _legend(
        fig,
        [
            Line2D(
                [],
                [],
                c=BLUE,
                ls="",
                marker="o",
                label="Seed 27611 to 27615, top to bottom",
            ),
            Line2D(
                [],
                [],
                c=GOLD,
                ls="",
                marker="D",
                label="Mean in bottom lane (5/5 only)",
            ),
        ],
    )
    return fig
