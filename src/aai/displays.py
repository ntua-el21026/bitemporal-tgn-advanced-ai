"""Offline diagnostic displays. A figure accepts one intact reviewed edition."""

from collections import Counter

from matplotlib.lines import Line2D
from matplotlib.patches import FancyBboxPatch
from matplotlib.ticker import MaxNLocator

from .design import NAMES, require
from .exposure import controls
from .figures import BLUE, GOLD, INK, PALE, RULE, TEAL, _legend, _sheet
from .publication import Edition, open_edition
from .report import execution_note, exhibit, note, table, withdraw
from .statistics import control_issue


def sequence():
    example = controls()
    fig = _sheet(
        "S03   When does order matter?",
        "Constructed example   /   Both owners start at zero. Double the current value and add the event number.",
        4.2,
    )
    for i, (name, caption, owners) in enumerate(
        (
            ("independent", "Different owners", ("x", "y")),
            ("noncommuting", "Same owner", ("x", "x")),
        )
    ):
        y = 0.69 - 0.27 * i
        color = TEAL if i == 0 else GOLD
        fig.text(0.025, y, caption, color=color, weight="bold", size=12)
        fig.text(
            0.025,
            y - 0.07,
            "Disjoint stores" if not i else "Shared read and write",
            color=INK,
            size=10,
        )
        for j, k in enumerate(("before", "after")):
            x = 0.29 + 0.335 * j
            message = "    →    ".join(
                f"{owners[a - 1]} · {a}" for a in ((1, 2) if j == 0 else (2, 1))
            )
            fig.add_artist(
                FancyBboxPatch(
                    (x, y - 0.095),
                    0.29,
                    0.17,
                    boxstyle="round,pad=0.01",
                    fc=PALE,
                    ec="none",
                    transform=fig.transFigure,
                )
            )
            fig.text(x + 0.016, y - 0.025, message, color=INK, size=11)
            fig.text(
                x + 0.27,
                y - 0.025,
                str(example[name][k]),
                ha="right",
                weight="bold",
                color=color,
                size=12,
            )
    d = example["discarded"]
    fig.text(
        0.025,
        0.107,
        f"Discard the branch at {d['child']}. The parent stays at {d['before']}. Its next update, x · 3, gives {d['after']}.",
        color=INK,
        size=11,
    )
    fig.text(
        0.025,
        0.038,
        "A later reset can erase a difference between two observations. Equal endpoints alone do not prove independence.",
        color=INK,
        size=10,
    )
    return fig


def crossed_design(study):
    d = study.spec["diagnosis"]
    training = study.spec["cohort"]["training_seeds"]
    arrivals = d["arrival_seeds"]
    fig = _sheet(
        "S04   A crossed comparison within one stream and predictor family",
        "Design only   /   Each intersection contains two assignments at each intensity. Match on both seeds.",
        4.8,
    )
    ax = fig.add_axes([0.11, 0.20, 0.43, 0.53])
    for i in range(len(training)):
        for j in range(len(arrivals)):
            ax.plot([j - 0.1, j + 0.1], [i, i], color=INK, lw=1)
            ax.plot(j - 0.1, i, "o", color=BLUE, ms=6)
            ax.plot(j + 0.1, i, "D", color=GOLD, ms=5)
    ax.set_xticks(range(len(arrivals)), arrivals)
    ax.set_yticks(range(len(training)), training)
    ax.set_ylim(len(training) - 0.5, -0.5)
    ax.set_xlim(-0.5, len(arrivals) - 0.5)
    ax.set_ylabel("Training seed")
    ax.set_xlabel("Arrival seed")
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors=INK)
    for i, ds in enumerate(study.spec["streams"]):
        pairs = sum(1 for c in study.cells if c["dataset"] == ds and c["diagnosis"])
        fig.text(0.61, 0.675 - 0.177 * i, NAMES[ds], color=INK, size=12, weight="bold")
        fig.text(
            0.61,
            0.61 - 0.177 * i,
            f"{pairs} routes × 4 regimes × 25 pairs  =  {100 * pairs} traces",
            color=INK,
        )
    _legend(
        fig,
        [
            Line2D([], [], c=BLUE, marker="o", ls="", label="Independent"),
            Line2D([], [], c=GOLD, marker="D", ls="", label="Node-correlated"),
        ],
    )
    return fig


def _ratio(y, x):
    return y / x if x else None


# Encode a label within its scientific comparison, independently of other axes
# and of which levels happen to have defined observations.
_DOMAINS = (
    ("M1", "M2", "M3", "M4", "M5"),
    ("Actual", "Canonical"),
    ("Independent", "Node-Correlated"),
    ("Half", "Double", "Shuffle"),
    ("Left", "Right", "Both ends", "Interior", "Gap"),
    ("MOOC · shared", "MOOC · disjoint", "Wikipedia · shared", "Wikipedia · disjoint"),
    ("Lower", "Higher"),
    ("Order", "Backlog", "Absence"),
    ("repeated", "novel", "mixed"),
    ("D", "CA"),
    ("Original · horizon", "Isolated · horizon", "Isolated · tail"),
    ("Union", "Incidence only", "Other", "Overlap", "Lookup"),
)
_STYLES = ((BLUE, "o"), (GOLD, "D"), (TEAL, "^"), ("#663B82", "s"), ("#333333", "X"))


def _panel(title, subtitle, panels, dev, *, planned=None):
    observed = []
    for x, y, rows in panels:
        labels = {t for a, b, t in rows if a is not None and b is not None}
        if labels:
            domain = next((d for d in _DOMAINS if labels <= set(d)), None)
            require(
                domain is not None and len(domain) <= len(_STYLES),
                "unknown scientific legend",
            )
            observed.append((x, y, rows, domain))
    if not observed:
        return None
    cols = min(len(observed), 2)
    height = (len(observed) + 1) // 2
    fig = _sheet(
        title, ("GENERATED · " if dev else "") + subtitle, 2.15 + 3.35 * height
    )
    axes = list(fig.subplots(height, cols, squeeze=False).flat)
    fig.subplots_adjust(
        left=0.105,
        right=0.963,
        top=1 - 1.22 / fig.get_figheight(),
        bottom=1.22 / fig.get_figheight(),
        wspace=0.36,
        hspace=0.68,
    )
    legends = {}
    for ax, (xl, yl, rows, domain) in zip(axes, observed):
        ax.set_axisbelow(True)
        ax.grid(color=RULE, lw=0.6)
        ax.spines[:].set_visible(False)
        ax.set_xlabel(xl, color=INK, size=10)
        ax.set_ylabel(yl, color=INK, size=10)
        ax.tick_params(length=0, pad=5, labelsize=9, colors=INK)
        n = 0
        for t, (color, marker) in zip(domain, _STYLES):
            points = [
                (a, b)
                for a, b, label in rows
                if a is not None and b is not None and label == t
            ]
            if points:
                x, y = zip(*points)
                if xl == "Swap checkpoint":
                    cuts = ["immediate", "after8", "decision"]
                    x = [cuts.index(cut) + 0.09 * (domain.index(t) - 1.5) for cut in x]
                    ax.set_xticks(range(3), ["Immediate", "After 8", "Decision"])
                    ax.set_xlim(-0.25, 2.25)
                    ax.yaxis.set_major_locator(MaxNLocator(integer=True, min_n_ticks=1))
                if xl in (
                    "Group index",
                    "Consecutive observations",
                    "Intervening events",
                    "Changed reads (owners)",
                    "Eligible decisions",
                ) or xl.startswith("Δ inversions"):
                    ax.xaxis.set_major_locator(MaxNLocator(integer=True, min_n_ticks=1))
                ax.scatter(x, y, color=color, marker=marker, s=26, alpha=0.72)
                legends.setdefault(domain, {})[t] = Line2D(
                    [], [], ls="", color=color, marker=marker, label=t
                )
                n += len(points)
        if xl == "State field":
            ax.tick_params(axis="x", labelsize=8)
            for label in ax.get_xticklabels():
                label.set_rotation(32)
                label.set_horizontalalignment("right")
        count = (
            f"{n:,} of {len(rows):,} defined"
            if planned is None
            else f"{len(rows):,} of {planned:,} available · {n:,} defined"
        )
        ax.set_title(count, loc="left", color=INK, size=10)
        if "Δ" in yl or "minus" in yl:
            ax.axhline(0, color=INK, lw=0.8, ls="--")
    for ax in axes[len(observed) :]:
        fig.delaxes(ax)
    for i, (domain, active) in enumerate(legends.items()):
        handles = [active[t] for t in domain if t in active]
        fig.legend(
            handles=handles,
            loc="lower center",
            ncols=len(handles),
            frameon=False,
            bbox_to_anchor=((i + 0.5) / len(legends), 0.006),
            fontsize=9.5,
            handletextpad=0.35,
            columnspacing=0.75,
            labelcolor=INK,
        )
    return fig


def _series(tables, family):
    return [t for t in tables.values() if t["family"] == family]


def _factor(tables, letter):
    for t in _series(tables, "one_factor"):
        v = t["variant"]
        if not (
            v.startswith(letter) or (letter == "L" and v == "within_window_shuffle")
        ):
            continue
        a = tables[t["parents"][0]]
        yield (
            t,
            a,
            (
                "Shuffle"
                if v == "within_window_shuffle"
                else ("Half" if v.endswith("/2") else "Double")
            ),
        )


def _paired(tables):
    by_key = {
        (
            t["dataset"],
            t["model"],
            t["training_seed"],
            t["arrival_seed"],
            t["regime"],
        ): t
        for t in _series(tables, "original")
    }
    for (*key, r), t in by_key.items():
        if r.startswith("node-correlated/"):
            level = r.split("/")[1]
            a = by_key.get((*key, "independent/" + level))
            if a:
                yield t, a, level.title()


def _panels(tables, fragments=None):
    primary = _series(tables, "original")
    mappings = {(t["dataset"], t["arrival_seed"], t["regime"]): t for t in primary}
    data = [
        (t["disorder"], t["regime"].split("/")[0].title()) for t in mappings.values()
    ]
    yield (
        "F05",
        "Disorder in the assigned suffix",
        "One point per shared mapping. Inversions include permutations at equal event time.",
        [
            (
                "Marked / assigned",
                "Arriving behind later events / assigned",
                [(d["fraction"], _ratio(d["late"], d["n"]), t) for d, t in data],
            ),
            (
                "Inversions (pairs)",
                "Mean absolute displacement (positions)",
                [(d["inversions"], d["mean_displacement"], t) for d, t in data],
            ),
        ],
    )
    for label, letter, title in (
        ("F06", "p", "Mark probability"),
        ("F07", "d", "Delay depth"),
        ("F14", "L", "Window width and within-window shuffle"),
    ):
        contrasts = list(_factor(tables, letter))
        key = {"p": "fraction", "d": "mean_displacement", "L": "concentration"}[letter]
        x = {
            "p": "Δ marked fraction",
            "d": "Δ mean displacement (positions)",
            "L": "Δ concentration among marked events",
        }[letter]
        points = []
        for t, a, tag in contrasts:
            f, b = t["disorder"][key], a["disorder"][key]
            val = None if f is None or b is None else f - b
            points.append((val, t["trace"]["state"] - a["trace"]["state"], tag))
        yield (
            label,
            title,
            "TGN on MOOC and Wikipedia · variant minus lower node-correlated anchor · seeds 27611 and 7611.",
            [
                (x, "Δ affected node fraction", points),
                (
                    "Δ inversions (pairs)",
                    "Δ shared-endpoint inversions (pairs)",
                    [
                        (
                            t["disorder"]["inversions"] - a["disorder"]["inversions"],
                            t["disorder"]["shared"] - a["disorder"]["shared"],
                            tag,
                        )
                        for t, a, tag in contrasts
                    ],
                ),
            ],
        )
    components = [
        (g["field"], _ratio(g["count"], g["applicable"]), t["model"])
        for t in primary
        for g in t["components"]
    ]
    groups = [(g, t["model"]) for t in primary for g in t["groups"]]
    yield (
        "F08",
        "State differences by owner",
        "Fields use applicable owners. The union and its partition use all nodes. Lookups use queried owners.",
        [
            ("State field", "Count / applicable owners", components),
            (
                "Group index",
                "Union / all nodes",
                [(g["group"], g["state"], m) for g, m in groups],
            ),
            (
                "Group index",
                "Owners / all nodes",
                [
                    (g["group"], g[key] / g["nodes"], label)
                    for g, _ in groups
                    for key, label in (
                        ("incidence_only", "Incidence only"),
                        ("other", "Other"),
                        ("overlap", "Overlap"),
                    )
                ],
            ),
            (
                "Group index",
                "Changed / queried owners",
                [
                    (
                        g["group"],
                        _ratio(g["lookup_count"], g["lookup_support"]),
                        "Lookup",
                    )
                    for g, _ in groups
                ],
            ),
        ],
    )
    runs = [
        (
            r,
            (
                "Gap"
                if r["missing_before"] or r["missing_after"]
                else "Both ends"
                if r["left_censored"] and r["right_censored"]
                else "Left"
                if r["left_censored"]
                else "Right"
                if r["right_censored"]
                else "Interior"
            ),
        )
        for t in (tables | (fragments or {})).values()
        if t["family"] in ("original", "controls")
        for r in t["runs"]
    ]
    yield (
        "F09",
        "Runs of observed disagreement",
        "Original requests and controls, including verified prefixes. A gap or an unobserved lookup ends a run.",
        [
            (
                "Consecutive observations",
                title + " · duration (s)",
                [
                    (r["decisions"], r["seconds"], k)
                    for r, k in runs
                    if r["measure"] == metric
                ],
            )
            for metric, title in (
                ("union", "Union"),
                ("incidence_only", "Incidence only"),
                ("other", "Other fields"),
                ("overlap", "Overlap"),
                ("lookup", "Ordered lookup"),
            )
        ]
        + [
            (
                "Intervening events",
                "Observed reads + writes",
                [
                    (r["events"], r["reads"] + r["writes"], k)
                    for r, k in runs
                    if r["measure"] == "union"
                ],
            )
        ],
    )
    interventions = [
        (e, NAMES[e["dataset"]] + (" · shared" if e["shared"] else " · disjoint"))
        for t in _series(tables, "intervention")
        for e in t["extra"]
    ]
    for num, name, axes in (
        (
            "F10",
            "First changed read",
            (
                ("first_position", "First input · branch position"),
                ("first_affected_owners", "Affected owners at that step"),
                ("first_read_after", "Operations to first changed input"),
                ("first_global_after", "Operations to first differing cursor"),
                ("first_maintenance_after", "Operations to first differing row read"),
                ("first_owner_after", "Operations to first owner read"),
            ),
        ),
        (
            "F11",
            "Propagation after one swap",
            (
                ("affected", "Changed owners"),
                ("retrieval_changes", "Changed retrievals (owners)"),
                ("score_changed", "Changed vectors (queries)"),
                ("rank_changed", "Changed ranks (eligible queries)"),
            ),
        ),
        (
            "F12",
            "Changes to recent history",
            (
                ("ordered_changed", "Different ordered rows (owners)"),
                ("reordered", "Retained order changed (owners)"),
                ("removals", "Missing incidences at the cut"),
                ("evictions", "Cumulative branch evictions"),
                ("source_messages", "Source stores changed (owners)"),
                ("destination_messages", "Destination stores changed (owners)"),
            ),
        ),
    ):
        yield (
            num,
            name,
            {
                "F10": "Positions 1 and 2 form the swap. Both have lag zero. No latency is assigned without an observed read.",
                "F11": "Owners and queries have different denominators. A changed vector can preserve the rank.",
                "F12": "Compare stored rows at each cut. Evictions count losses along the swapped path.",
            }[num],
            [
                (
                    "Swap checkpoint",
                    label,
                    [
                        (
                            e["checkpoint"],
                            None
                            if field == "rank_changed" and not e["eligible"]
                            else e[field],
                            k,
                        )
                        for e, k in interventions
                    ],
                )
                for field, label in axes
            ],
        )
    pairs = list(_paired(tables))
    yield (
        "F13",
        "Matched assignment differences",
        "Node-correlated minus independent · one mark per training and arrival seed pair within each cell.",
        [
            (
                "Δ inversions (pairs)",
                "Δ affected node fraction",
                [
                    (
                        t["disorder"]["inversions"] - a["disorder"]["inversions"],
                        t["trace"]["state"] - a["trace"]["state"],
                        k,
                    )
                    for t, a, k in pairs
                ],
            ),
            (
                "Δ shared-endpoint inversions",
                "Δ changed reads (owners)",
                [
                    (
                        t["disorder"]["shared"] - a["disorder"]["shared"],
                        t["trace"]["changed_reads"] - a["trace"]["changed_reads"],
                        k,
                    )
                    for t, a, k in pairs
                ],
            ),
            *[
                (
                    "Δ inversions (pairs)",
                    label,
                    [
                        (
                            t["disorder"]["inversions"] - a["disorder"]["inversions"],
                            t["trace"][key] - a["trace"][key],
                            k,
                        )
                        for t, a, k in pairs
                    ],
                )
                for key, label in (
                    ("incidence_only_fraction", "Δ incidence only / all nodes"),
                    ("other_fraction", "Δ other fields / all nodes"),
                )
            ],
            (
                "Δ changed score fraction",
                "Δ changed rank fraction",
                [
                    (
                        t["trace"]["score_changed_fraction"]
                        - a["trace"]["score_changed_fraction"],
                        t["trace"]["rank_changed_fraction"]
                        - a["trace"]["rank_changed_fraction"],
                        k,
                    )
                    if t["trace"]["eligible"] and a["trace"]["eligible"]
                    else (None, None, k)
                    for t, a, k in pairs
                ],
            ),
            (
                "Δ lookup discrepancy rate",
                "Δ changed score fraction",
                [
                    (
                        t["trace"]["lookup_fraction"] - a["trace"]["lookup_fraction"],
                        t["trace"]["score_changed_fraction"]
                        - a["trace"]["score_changed_fraction"],
                        k,
                    )
                    if all(
                        row["trace"]["lookup_support"] and row["trace"]["eligible"]
                        for row in (t, a)
                    )
                    else (None, None, k)
                    for t, a, k in pairs
                ],
            ),
        ],
    )
    yield (
        "F15",
        "Order, backlog and missing information",
        "Within-decision signed mean RR differences on the same eligible queries, before and after ingestion.",
        [
            (
                "Group index",
                caption,
                [
                    (g["group"], g[prefix + field], field.title())
                    for g, _ in groups
                    for field in ("order", "backlog", "absence")
                ],
            )
            for prefix, caption in (
                ("pre_", "Pre-ingestion ΔMRR"),
                ("", "Post-score ΔMRR"),
            )
        ],
    )
    yield (
        "F16",
        "Target separation and ties",
        "Eligible decision means. Margin is the target score minus the strongest unmasked competitor.",
        [
            (
                "Mean margin (score units)",
                "Mean target tie share",
                [
                    (g[k + "margin"], g[k + "tie_mass"], arm)
                    for g, _ in groups
                    for k, arm in (("", "Actual"), ("ca_", "Canonical"))
                ],
            ),
            (
                "Mean Δ inclusion at 1",
                "Mean Δ inclusion at 10",
                [(g["top1_delta"], g["top10_delta"], m) for g, m in groups],
            ),
        ],
    )
    yield (
        "F17",
        "Signed prediction change",
        "Positive values favor actual order. Each mark represents one eligible trace.",
        [
            (
                "Mean absolute ΔRR",
                "ΔMRR",
                [
                    (t["trace"]["absolute"], t["trace"]["delta"], t["model"])
                    for t in primary
                ],
            ),
            (
                "Gains (queries)",
                "Losses (queries)",
                [
                    (t["trace"]["gains"], t["trace"]["losses"], t["model"])
                    for t in primary
                    if t["trace"]["weight"]
                ],
            ),
        ],
    )
    yield (
        "F18",
        "Changed reads and rank movement",
        "Each decision contributes one observation. Within-trace correlations use average tie ranks and require variation.",
        [
            (
                "Changed reads (owners)",
                "Changed / eligible queries",
                [
                    (g["changed_reads"], _ratio(g["rank_changed"], g["eligible"]), m)
                    for g, m in groups
                ],
            ),
            (
                "Eligible decisions",
                "Spearman correlation",
                [
                    (
                        t["trace"]["read_association"]["n"],
                        t["trace"]["read_association"]["rho"],
                        t["model"],
                    )
                    for t in primary
                ],
            ),
        ],
    )
    strata = [r for t in primary for r in t["strata"] if r["stratum"] == "composition"]
    yield (
        "F19",
        "Support and effect by group composition",
        "One mark per trace and composition. Mixed groups contain both new and repeated edges.",
        [
            (
                "Offered queries",
                "Eligible weight",
                [(r["offered"], r["weight"], r["level"]) for r in strata],
            ),
            (
                "Eligible weight",
                "ΔMRR",
                [(r["weight"], r["delta"], r["level"]) for r in strata],
            ),
        ],
    )
    catalog = [r for t in _series(tables, "catalog") for r in t["extra"]]
    yield (
        "F20",
        "Candidate layout and competition",
        "First and last requests. Restricted ranks use full scores on sampled IDs. Lower rank is better.",
        [
            (
                "Sampled rank",
                "Restricted rank",
                [(r["sampled_rank"], r["restricted_rank"], r["arm"]) for r in catalog],
            ),
            (
                "Restricted rank",
                "Full rank",
                [(r["restricted_rank"], r["full_rank"], r["arm"]) for r in catalog],
            ),
        ],
    )


def _calendar(study, tables, fragments, *, development=False, checks=None):
    """Join verified positions only. Missing children never occupy a calendar row."""
    require(not tables.keys() & fragments.keys(), "duplicate calendar evidence")
    extension = (
        {r["group_index"]: r for r in study.extension} if not development else {}
    )
    primary = (
        {0, 12, 20}
        if development
        else {i for i, r in extension.items() if r["role"] == "original"}
    )
    union = tuple(range(24)) if development else tuple(extension)
    family = ("original", "controls", "isolated", "dense")
    keys = ("dataset", "model", "regime", "training_seed", "arrival_seed")
    paths = {}
    for unit, t in (tables | fragments).items():
        if t["family"] not in family[2:]:
            continue
        (parent,) = t["parents"]
        p = tables[parent]
        kind = t["family"]
        signature = tuple(t[k] for k in keys)
        require(
            p["family"] in family[:2]
            and signature[:2] == ("collegemsg", "M1")
            and signature == tuple(p[k] for k in keys)
            and (parent, kind) not in paths,
            "ambiguous calendar parent",
        )
        expected = tuple(i for i in union if kind == "dense" or i not in primary)
        groups = {g["group"]: g for g in t["groups"]}
        order = tuple(groups)
        require(
            groups
            and len(groups) == len(t["groups"])
            and (
                order == expected
                if unit in tables
                else len(groups) < len(expected)
                and order
                == (
                    expected[: len(groups)]
                    if kind == "dense"
                    else tuple(i for i in expected if i in groups)
                )
            ),
            "calendar sequence or duplicate",
        )
        paths[parent, kind] = groups
    for (key, kind), dense in paths.items():
        if kind != "dense":
            continue
        p = tables[key]
        original = {g["group"]: g for g in p["groups"]}
        require(
            len(p["groups"]) == len(primary)
            and tuple(original) == tuple(sorted(primary)),
            "incomplete calendar parent",
        )
        extra = paths.get((key, "isolated"), {})
        for i, g in dense.items():
            ref = original[i] if i in primary else extra.get(i)
            if ref is None:
                continue
            reg = extension.get(i, {})
            require(
                all(
                    ref[k] == g[k]
                    for k in (
                        "eligible",
                        "weight",
                        "offered",
                        "nodes",
                        "historical",
                        "available",
                        "absent",
                    )
                )
                and (development or reg["queries"] == g["offered"]),
                "calendar support",
            )
            issue = None
            if checks is not None and p["family"] == "original":
                member = f"{p['dataset']}/{p['model']}/{p['training_seed']}"
                issues = {control_issue(checks, member, "dense", i)}
                if i not in primary:
                    issues.add(control_issue(checks, member, "isolated", i))
                issue = (
                    "control_failed"
                    if "control_failed" in issues
                    else "control_pending"
                    if "control_pending" in issues
                    else None
                )
            yield {
                "condition": key,
                "offered": g["offered"],
                "withheld": issue,
                "insertion_changed": g.get("insertion_changed") if not issue else None,
                "family": p["family"],
                "group": i,
                "domain": "Original horizon" if i <= max(primary) else "Tail",
                "reference": "Original" if i in primary else "Isolated",
                "window": reg.get("window", ""),
                "role": reg.get("role", "development"),
                "inclusion_probability": reg.get("inclusion_probability") or None,
                "weight": g["weight"],
                "dense_gap": g["gap_seconds"],
                "reference_gap": ref["gap_seconds"],
                "effect": g["delta"] - ref["delta"]
                if g["weight"] and not issue
                else None,
                "state": g["state"] - ref["state"] if not issue else None,
            }


def schedules(edition, study):
    """Align the dense response to the appropriate sparse response at each position."""
    require(type(edition) is Edition, "unverified schedule")
    edition.validate()
    yield from _calendar(
        study,
        edition.tables,
        edition.fragments,
        development=edition.namespace == "development",
        checks=edition.controls,
    )


def _calendar_table(rows, study):
    """Give each supported visit a denominator from the fixed calendar."""
    stop = max(r["group_index"] for r in study.extension if r["role"] == "original")
    counts = Counter(
        ("Original horizon" if r["group_index"] <= stop else "Tail", r["role"])
        for r in study.extension
    )
    offered = Counter()
    for r in study.extension:
        domain = "Original horizon" if r["group_index"] <= stop else "Tail"
        offered[domain, r["role"]] += r["queries"]
    design = study.spec["diagnosis"]
    n = len(study.spec["cohort"]["training_seeds"])
    arms = (
        ("original", n * len(design["arrival_seeds"]) * len(design["regimes"])),
        ("controls", n * len(design["baseline_controls"])),
    )

    def gaps(items, k):
        observed = [r[k] for r in items if r[k] is not None]
        return f"{min(observed):g} to {max(observed):g}" if observed else "—"

    data, exposure = [], []
    for family, paths in arms:
        for (domain, role), count in counts.items():
            subset = [
                r
                for r in rows
                if (r["family"], r["domain"], r["role"]) == (family, domain, role)
            ]
            identity = [
                "Delayed" if family == "original" else "Controls",
                domain,
                role.replace("_", " ").title(),
            ]
            order = [
                r["insertion_changed"]
                for r in subset
                if r["insertion_changed"] is not None
            ]
            data.append(
                identity
                + [
                    f"{len(subset):,} / {paths * count:,}",
                    f"{sum(r['effect'] is not None for r in subset):,}",
                    f"{sum(r['state'] is not None and r['dense_gap'] is not None for r in subset):,}",
                    f"{sum(r['offered'] for r in subset):,} / {offered[domain, role] * paths:,}",
                    sum(r["withheld"] == "control_pending" for r in subset),
                    sum(r["withheld"] == "control_failed" for r in subset),
                ]
            )
            if subset:
                exposure.append(
                    identity
                    + [
                        f"{sum(order):,} / {len(order):,}" if order else "—",
                        f"{sum(r['weight'] for r in subset):,}",
                        gaps(subset, "reference_gap"),
                        gaps(subset, "dense_gap"),
                        sum(bool(r["window"]) for r in subset),
                    ]
                )
    columns = ["Paths", "Domain", "Role"]
    table(
        columns
        + [
            "Available / planned",
            "ΔMRR defined",
            "State vs. gap defined",
            "Offered / planned",
            "Pending",
            "Failed",
        ],
        data,
        "All registered paths. Available visits have two verified responses. Offered counts queries at those visits. "
        "The last two columns count visits withheld for controls. A failure takes precedence.",
    )
    table(
        columns
        + [
            "Order changed / checked",
            "Weight",
            "Reference gaps (s)",
            "Dense gaps (s)",
            "In window",
        ],
        exposure,
        "Insertion order compares the complete processed sequence at supported visits. Weight counts eligible queries "
        "at available visits. Window membership preserves the sampling role.",
    )


def figures(edition, study):
    require(type(edition) is Edition, "unverified exhibit")
    tables = edition.validate().tables
    dev = edition.namespace == "development"
    if not tables and not edition.fragments:
        return
    for name, title, caption, panels in _panels(tables, edition.fragments):
        fig = _panel(name + "   " + title, caption, panels, dev)
        if fig is not None:
            yield name, fig, caption
    data = list(schedules(edition, study))
    if data:
        paths = {
            t["parents"][0]
            for t in (tables | edition.fragments).values()
            if t["family"] in ("isolated", "dense")
        }
        n = len(paths)
        represented = sum(r["offered"] for r in data)
        planned = n * (24 if dev else len(study.extension))
        offered = n * sum(r["queries"] for r in study.extension)
        queries = (
            f"{represented:,} offered queries represented"
            if dev
            else f"{represented:,} of {offered:,} offered queries represented"
        )
        subtitle = f"Dense minus original or isolated · {n:,} observed path{'s' if n != 1 else ''} · {queries}"

        def tag(r):
            return (
                r["reference"]
                + " · "
                + ("horizon" if r["domain"] == "Original horizon" else "tail")
            )

        fig = _panel(
            "Schedule   Changing the sequence of requests",
            subtitle,
            [
                (
                    "Group index",
                    "Δ in operational ΔMRR",
                    [(r["group"], r["effect"], tag(r)) for r in data],
                ),
                (
                    "Dense gap (s)",
                    "Δ affected node fraction",
                    [(r["dense_gap"], r["state"], tag(r)) for r in data],
                ),
            ],
            dev,
            planned=planned,
        )
        if fig is not None:
            ax = fig.axes[0]
            if ax.get_xlabel() != "Group index":
                yield "Schedule", fig, subtitle
                return
            for i in sorted({r["group"] for r in data if r["window"]}):
                ax.axvline(i, ls=":", color=TEAL, lw=0.75, zorder=0)
            overlap = {
                r["group"] for r in data if r["window"] and r["role"] != "window_only"
            }
            for i in overlap:
                ax.axvline(i, color=INK, lw=1, ls="--")
                ax.text(
                    i,
                    0.98,
                    f"  {i}",
                    transform=ax.get_xaxis_transform(),
                    va="top",
                    fontsize=9,
                )
            yield "Schedule", fig, subtitle


def _export(items, folder):
    """Withdraw obsolete derivatives even if the generator or an export fails."""
    pending = {f"F{i:02}" for i in range(5, 21)} | {"Schedule"}
    try:
        for name, fig, description in items:
            require(name in pending, "duplicate exhibit")
            exhibit(fig, folder, name, description)
            pending.remove(name)
    finally:
        for name in sorted(pending):
            withdraw(folder, name)


def report_edition(study, folder):
    """Do not leave an empirical export attached to a rejected input edition."""
    try:
        return open_edition(study, folder)
    except Exception:
        _export((), folder)
        raise


def render(edition, study, folder):
    require(
        type(edition) is Edition and edition.validate().namespace != "development",
        "academic release only",
    )
    if edition.execution:
        execution_note()
    _export(figures(edition, study), folder)
    if unverified := [v for v in edition.progress.values() if "ledger" in v]:
        table(
            [
                "Unverified units",
                "Group files",
                "Known starts",
                "Known failures",
                "Missing commits",
                "Units with unknown starts",
            ],
            [
                [
                    len(unverified),
                    sum(
                        r["acquired"]
                        for r in edition.plan
                        if r["disposition"] == "unverified"
                    ),
                    *(
                        sum(v[k] for v in unverified if v[k] is not None)
                        for k in ("starts", "failures", "lost")
                    ),
                    sum(v["starts"] is None for v in unverified),
                ]
            ],
            "Predictor admission could not be verified. Ledger counts are lower bounds. No group in these units supplies an outcome.",
        )
    if edition.fragments:
        table(
            [
                "Schedule",
                "Verified fragments",
                "Observed groups",
                "Runs ending at a gap",
            ],
            [
                [
                    family,
                    len(rows),
                    sum(len(t["groups"]) for t in rows),
                    sum(
                        r["owners"]
                        for t in rows
                        for r in t["runs"]
                        if r["measure"] == "union" and r["missing_after"]
                    )
                    if family != "isolated"
                    else "Inapplicable",
                ]
                for family in sorted({t["family"] for t in edition.fragments.values()})
                if (rows := _series(edition.fragments, family))
            ],
            "Partial observations only. Each continuous fragment ends before the scheduled terminal request.",
        )
    if edition.tables or edition.fragments:
        note(
            "Marks show the observed units, including repeated positions where they coincide. "
            "The supplement retains every denominator and all exclusions."
        )
        details(edition, study)
        measures = _series(edition.tables, "controls")
        table(
            ["Control", "Verified traces", "With changed state", "With changed rank"],
            [
                [
                    r,
                    len(rows),
                    sum(t["trace"]["affected"] > 0 for t in rows),
                    sum(t["trace"]["rank_changed"] > 0 for t in rows),
                ]
                for r in ("no_delay", "tie_only")
                if (rows := [t for t in measures if t["regime"] == r])
            ],
        )
    if edition.grids:

        def fmt(x):
            return "—" if x is None else f"{x:.5g}"

        def interval(row):
            return (
                "—"
                if not row.get("interval")
                else " to ".join(map(fmt, row["interval"]))
            )

        def reason(row):
            counts = Counter(v["reason"] for v in row["grid"])
            issues = [
                f"{counts[k]} {k.removeprefix('control_')}"
                for k in ("control_failed", "control_pending")
                if counts[k]
            ]
            return " · ".join(issues) or row["reason"].replace("_", " ").capitalize()

        for schedule in ("original", "isolated", "dense"):
            table(
                [
                    "Route",
                    "Regime",
                    "Endpoint",
                    "Domain",
                    "Mean",
                    "Defined / attempted",
                    "95% range",
                    "Design variance",
                ],
                [
                    [
                        r["model"] + " · " + NAMES[r["dataset"]],
                        r["regime"],
                        r["endpoint"],
                        r.get("domain") or "—",
                        fmt(r["point"]),
                        f"{r['defined']} / {r['attempted']}"
                        if r.get("attempted")
                        else "—",
                        interval(r),
                        fmt(r.get("variance")),
                    ]
                    for r in edition.grids
                    if r["schedule"] == schedule and r["point"] is not None
                ],
                schedule.title()
                + " · complete estimates only. Supplemental fractions have no resampled interval.",
            )

            table(
                [
                    "Route",
                    "Regime",
                    "Endpoint",
                    "Domain",
                    "Complete / 25",
                    "Reason",
                    "Missing mass",
                    "Mean bounds",
                ],
                [
                    [
                        r["model"] + " · " + NAMES[r["dataset"]],
                        r["regime"],
                        r["endpoint"],
                        r.get("domain") or "—",
                        sum(v["reason"] is None for v in r["grid"]),
                        reason(r),
                        fmt(sum(v["missing_mass"] for v in r["grid"]))
                        if r["bounds"]
                        else "Unknown",
                        " to ".join(map(fmt, r["bounds"]))
                        if r["bounds"]
                        else "Withheld",
                    ]
                    for r in edition.grids
                    if r["schedule"] == schedule and r["point"] is None
                ],
                schedule.title()
                + " · incomplete cells. Control failures and pending checks count seed pairs, with failures first. "
                "Missing mass sums across seed pairs. Bounds apply to the mean.",
            )


def coverage(edition):
    edition.validate()
    names = {
        "original": "Original",
        "controls": "Chronology and ties",
        "one_factor": "Factors and shuffle",
        "intervention": "Order interventions",
        "catalog": "Candidate sensitivity",
        "isolated": "Next request",
        "dense": "Dense",
    }
    counts = Counter(r["family"] for r in edition.plan)
    for family, label in names.items():
        subset = [r for r in edition.plan if r["family"] == family]
        c = Counter(r["disposition"] for r in subset)
        reason = (
            "Unverified progress"
            if c["unverified"]
            else "No admitted predictor"
            if not any(r["admitted"] for r in edition.members)
            else (
                "Incomplete observations"
                if c["partial"] or c["missing"]
                else "Failed checks"
                if c["failed"]
                else "See support by endpoint"
            )
        )
        yield [
            label,
            counts[family],
            sum(r["acquired"] > 0 for r in subset),
            c["valid"],
            c["failed"] + c["unverified"],
            c["missing"] + c["partial"],
            c["undefined"] + c["absent"],
            reason,
        ]


def details(edition, study):
    """Supply the exposure denominators behind F05 and the calendar comparison."""
    require(type(edition) is Edition, "unverified tables")
    tables = edition.validate().tables
    primary = _series(tables, "original")
    coverage_rows = []
    for ds, model in sorted({(t["dataset"], t["model"]) for t in primary}):
        rows = [
            t["trace"] for t in primary if (t["dataset"], t["model"]) == (ds, model)
        ]
        totals = Counter()
        for row in rows:
            totals.update(
                {
                    k: row[k] or 0
                    for k in (
                        "nodes",
                        "affected",
                        "incidence_only",
                        "other",
                        "overlap",
                        "lookup_support",
                        "lookup_count",
                        "score_changed",
                        "rank_changed",
                        "eligible",
                    )
                }
            )
        coverage_rows.append(
            [
                NAMES[ds],
                model,
                len(rows),
                totals["nodes"],
                totals["affected"],
                totals["incidence_only"],
                totals["other"],
                totals["overlap"],
                f"{totals['lookup_count']} / {totals['lookup_support']}"
                if totals["lookup_support"]
                else "N/A",
                f"{totals['score_changed']} / {totals['rank_changed']} / {totals['eligible']}",
            ]
        )
    table(
        [
            "Stream",
            "Model",
            "Traces",
            "Node visits",
            "Union",
            "Incidence only",
            "Other",
            "Overlap",
            "Lookup",
            "Scores / ranks / eligible",
        ],
        coverage_rows,
        "Complete original traces. Counts describe support. Lookup gives changed / queried owners by decision.",
    )
    by_mapping = {
        (t["dataset"], t["regime"], t["arrival_seed"]): t
        for t in _series(tables, "original")
    }
    for dataset in study.spec["streams"]:
        rows = []
        for (ds, regime, seed), t in sorted(by_mapping.items()):
            if ds != dataset:
                continue
            d = t["disorder"]
            quantiles = " / ".join(
                f"{d[k] / t['ticks_per_second']:g}"
                for k in ("median_ticks", "p95_ticks", "max_ticks")
            )
            rows.append(
                [
                    regime,
                    seed,
                    f"{d['marked']} / {d['n']}",
                    quantiles,
                    d["late"],
                    d["beyond"],
                    f"{d['shared']} / {d['inversions']}",
                    d["tie_inversions"],
                    d["clustered"],
                    f"{d['peak_marked_count']} / {d['marked']}"
                    if d["marked"]
                    else "Undefined",
                ]
            )
        table(
            [
                "Assignment",
                "Seed",
                "Marked / n",
                "Delay 50 / 95 / max (s)",
                "Late",
                "Beyond",
                "Shared / inv.",
                "Tied inv.",
                "Clustered",
                "Largest source / marked",
            ],
            rows,
            f"{NAMES[dataset]} · full assigned suffix. Clustered marks share a source and window.",
        )
    matched = [
        g
        for t in (tables | edition.fragments).values()
        if t["family"] == "controls" and t["regime"] == "no_delay"
        for g in t["groups"]
    ]
    if matched:
        note(
            f"**Historical agreement.** The original chronological controls matched "
            f"{sum(g['historical_queries'] for g in matched):,} stored queries in "
            f"{len(matched):,} observed groups, including {sum(g['historical_terminal'] for g in matched):,} "
            "final comparable groups. These counts include verified prefixes and exclude repeat comparisons on the dense calendar."
        )
    for label in ("one_factor", "intervention", "catalog"):
        rows = _series(tables, label)
        if label == "intervention":
            table(
                [
                    "Stream",
                    "Group",
                    "Shared",
                    "Position / lag",
                    "Read / affected owners",
                    "First inputs",
                    "First global read",
                    "First owner read",
                    "First score change",
                    "First rank change",
                ],
                [
                    [
                        NAMES[r["dataset"]],
                        r["group"],
                        r["shared"],
                        f"{r['first_position']} / {r['first_read_after']}"
                        if r["first_read"]
                        else "—",
                        f"{r['first_read_owners']} / {r['first_affected_owners']}"
                        if r["first_read"]
                        else "—",
                        ", ".join(r["first_read"]) or "None",
                        ", ".join(r["first_global_read"]) or "None",
                        ", ".join(r["first_owner_read"]) or "None",
                        r["first_score"] or "None",
                        r["first_rank"] or "None",
                    ]
                    for t in rows
                    for r in t["extra"]
                    if r["checkpoint"] == "decision"
                ],
                "The first differing input fixes the branch position. Owner counts exclude the global cursor. Scores and ranks give the first observed cut.",
            )
            table(
                [
                    "Stream",
                    "Shared",
                    "Overwritten roles",
                    "Retained / selected",
                    "Potential / observed conflicts",
                    "Changed writes",
                    "Owners losing entries",
                    "Lost incidences",
                    "Lost peers",
                ],
                [
                    [
                        NAMES[r["dataset"]],
                        r["shared"],
                        r["overwritten"],
                        f"{r['retained_messages']} / {r['selected_retained']}",
                        f"{r['potential_conflicts']} / {r['conflicts']}",
                        r["changed_writes"],
                        r["removed"],
                        r["removals"],
                        r["peer_removals"],
                    ]
                    for t in rows
                    for r in t["extra"]
                    if r["checkpoint"] == "decision"
                ],
                "Swap through the decision. Disjoint role maps preclude retained opposite-role messages. Losses compare final rows.",
            )
        if label == "catalog":
            table(
                [
                    "Stream",
                    "Model",
                    "Group",
                    "Arm",
                    "Eligible",
                    "Common",
                    "Changed scores",
                    "Beyond band",
                    "Changed ranks",
                ],
                [
                    [
                        NAMES[r["dataset"]],
                        r["model"],
                        r["group"],
                        r["arm"],
                        r["eligible"],
                        r["common_positions"],
                        r["changed_scores"],
                        r["outside_band"],
                        r["changed_ranks"],
                    ]
                    for t in rows
                    for r in t["extra"]
                ],
                "Common scores and rank checks by layout",
            )
        if label == "one_factor":
            table(
                [
                    "Stream",
                    "Variant",
                    "Probability",
                    "Depth (ticks)",
                    "Window (ticks)",
                    "Node observations",
                    "Eligible weight",
                ],
                [
                    [
                        NAMES[t["dataset"]],
                        t["variant"],
                        t["nominal"]["p"],
                        t["nominal"]["depth"],
                        t["nominal"]["window"],
                        t["trace"]["nodes"],
                        t["trace"]["weight"],
                    ]
                    for t in rows
                ],
            )
    rows = list(schedules(edition, study))
    if rows:
        _calendar_table(rows, study)
