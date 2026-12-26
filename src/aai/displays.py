"""Offline diagnostic displays. A figure accepts one intact reviewed edition."""

from collections import Counter

from matplotlib.lines import Line2D
from matplotlib.patches import FancyBboxPatch

from .design import NAMES, require
from .exposure import controls
from .figures import BLUE, GOLD, INK, PALE, RULE, TEAL, _legend, _sheet
from .publication import Edition
from .report import exhibit, note, table, withdraw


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


def _panel(title, subtitle, panels, dev):
    observed = [
        (x, y, rows)
        for x, y, rows in panels
        if any(a is not None and b is not None for a, b, _ in rows)
    ]
    if not observed:
        return None
    tags = sorted(
        {
            t
            for _, _, rows in observed
            for a, b, t in rows
            if a is not None and b is not None
        }
    )
    colors = [BLUE, GOLD, TEAL, "#663B82", "#333333", "#953A5E"]
    symbols = ["o", "D", "^", "s", "+", "x"]
    fig = _sheet(title, ("GENERATED · " if dev else "") + subtitle, 5.25)
    axes = fig.subplots(1, len(observed), squeeze=False)[0]
    fig.subplots_adjust(left=0.1, right=0.96, top=0.76, bottom=0.245, wspace=0.36)
    for ax, (xl, yl, rows) in zip(axes, observed, strict=True):
        ax.set_axisbelow(True)
        ax.grid(color=RULE, lw=0.6)
        ax.spines[:].set_visible(False)
        if any(isinstance(a, str) for a, b, _ in rows):
            ax.tick_params(axis="x", labelrotation=30, labelsize=8)
        ax.set_xlabel(xl, color=INK, size=10)
        ax.set_ylabel(yl, color=INK, size=10)
        ax.tick_params(length=0, pad=5, labelsize=9, colors=INK)
        n = 0
        for i, t in enumerate(tags):
            points = [
                (a, b)
                for a, b, label in rows
                if a is not None and b is not None and label == t
            ]
            if points:
                x, y = zip(*points)
                ax.scatter(x, y, color=colors[i], marker=symbols[i], s=24, alpha=0.72)
                n += len(points)
        ax.set_title(f"{n:,} of {len(rows):,} defined", loc="left", color=INK, size=10)
        if "Δ" in yl or "minus" in yl:
            ax.axhline(0, color=INK, lw=0.8, ls="--")
    _legend(
        fig,
        [
            Line2D([], [], ls="", color=colors[i], marker=symbols[i], label=t)
            for i, t in enumerate(tags)
        ],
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


def _panels(tables):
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
            "L": "Δ source concentration",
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
        "One mark per decision and field. Components use applicable owners. The union counts each node once.",
        [
            ("State field", "Count / applicable owners", components),
            (
                "Group index",
                "Union / all nodes",
                [(g["group"], g["state"], m) for g, m in groups],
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
        for t in primary + _series(tables, "controls")
        for r in t["runs"]
    ]
    yield (
        "F09",
        "Runs of observed disagreement",
        "Distinct run records for original traces and controls. Gaps interrupt runs.",
        [
            (
                "Consecutive observations",
                "Elapsed time (s)",
                [(r["decisions"], r["seconds"], k) for r, k in runs],
            ),
            (
                "Intervening events",
                "Observed reads + writes",
                [(r["events"], r["reads"] + r["writes"], k) for r, k in runs],
            ),
        ],
    )
    interventions = [
        (e, "Shared" if e["shared"] else "Disjoint")
        for t in _series(tables, "intervention")
        for e in t["extra"]
    ]
    for num, name, axes in (
        (
            "F10",
            "First changed read",
            (
                ("first_read_after", "Operations to first read"),
                ("first_owner_after", "Operations to first owner read"),
            ),
        ),
        (
            "F11",
            "Propagation after one swap",
            (
                ("affected", "Changed owners"),
                ("rank_changed", "Changed ranks (queries)"),
            ),
        ),
        (
            "F12",
            "Changes to recent history",
            (
                ("displaced_neighbors", "Displaced neighbors"),
                ("message_changes", "Changed message stores"),
            ),
        ),
    ):
        yield (
            num,
            name,
            "One mark per endpoint class and checkpoint. A missing first read has no assigned latency.",
            [
                (
                    "Swap checkpoint",
                    label,
                    [(e["checkpoint"], e[field], k) for e, k in interventions],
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
        "Decision observations at left. Right shows within-trace correlations where defined, using average tie ranks.",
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


def schedules(edition, study):
    """Align the dense response to the appropriate sparse response at each position."""
    require(type(edition) is Edition, "unverified schedule")
    tables = edition.validate().tables
    extension = (
        {r["group_index"]: r for r in study.extension}
        if edition.namespace != "development"
        else {}
    )
    isolated = {t["parents"][0]: t for t in _series(tables, "isolated")}
    for dense in _series(tables, "dense"):
        key = dense["parents"][0]
        original = {g["group"]: g for g in tables[key]["groups"]}
        extra = {g["group"]: g for g in isolated.get(key, {}).get("groups", [])}
        for g in dense["groups"]:
            i = g["group"]
            ref = original.get(i, extra.get(i))
            if ref is None:
                continue
            require(
                (ref["eligible"], ref["weight"], ref["offered"])
                == (g["eligible"], g["weight"], g["offered"]),
                "calendar support",
            )
            yield {
                "condition": key,
                "group": i,
                "domain": "Original horizon" if i <= max(original) else "Tail",
                "reference": "Original" if i in original else "Isolated",
                "window": extension.get(i, {}).get("window", ""),
                "role": extension.get(i, {}).get("role", "development"),
                "weight": g["weight"],
                "dense_gap": g["gap_seconds"],
                "reference_gap": ref["gap_seconds"],
                "effect": g["delta"] - ref["delta"] if g["weight"] else None,
                "state": g["state"] - ref["state"],
            }


def figures(edition, study):
    require(type(edition) is Edition, "unverified exhibit")
    tables = edition.validate().tables
    dev = edition.namespace == "development"
    if not tables:
        return
    for name, title, caption, panels in _panels(tables):
        fig = _panel(name + "   " + title, caption, panels, dev)
        if fig is not None:
            yield name, fig, caption
    data = list(schedules(edition, study))
    if data:
        subtitle = "Dense minus the original or isolated response at each shared decision. All gaps use physical time."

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
        )
        if fig is not None:
            ax = fig.axes[0]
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


def render(edition, study, folder):
    require(
        type(edition) is Edition and edition.validate().namespace != "development",
        "academic release only",
    )
    used = set()
    for name, fig, description in sorted(figures(edition, study)):
        used.add(name)
        exhibit(fig, folder, name, description)
    for name in [f"F{i:02}" for i in range(5, 21)] + ["Schedule"]:
        if name not in used:
            withdraw(folder, name)
    if edition.tables:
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
                    if r["schedule"] == schedule
                ],
                schedule.title() + " · complete estimates only",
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
            "No admitted predictor"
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
            c["failed"],
            c["missing"] + c["partial"],
            c["undefined"] + c["absent"],
            reason,
        ]


def details(edition, study):
    """Supply the exposure denominators behind F05 and the calendar comparison."""
    require(type(edition) is Edition, "unverified tables")
    tables = edition.validate().tables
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
            ],
            rows,
            f"{NAMES[dataset]} · full assigned suffix. Clustered marks share a source and window.",
        )
    for label in ("one_factor", "intervention", "catalog"):
        rows = _series(tables, label)
        if label == "intervention":
            table(
                [
                    "Stream",
                    "Group",
                    "Shared",
                    "First field",
                    "First owner read",
                    "First score change",
                    "First rank change",
                ],
                [
                    [
                        NAMES[r["dataset"]],
                        r["group"],
                        r["shared"],
                        r["first_read"],
                        r["first_owner_read"],
                        r["first_score"] or "None",
                        r["first_rank"] or "None",
                    ]
                    for t in rows
                    for r in t["extra"]
                    if r["checkpoint"] == "decision"
                ],
                "Order intervention · checkpoint of first change",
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

        def gaps(items, k):
            observed = [r[k] for r in items if r[k] is not None]
            return f"{min(observed):g} to {max(observed):g}" if observed else "—"

        table(
            [
                "Domain",
                "Reference",
                "Matched groups",
                "Weight",
                "Reference gaps (s)",
                "Dense gaps (s)",
                "Window positions",
            ],
            [
                [
                    domain,
                    ref,
                    len(group),
                    sum(r["weight"] for r in group),
                    gaps(group, "reference_gap"),
                    gaps(group, "dense_gap"),
                    len({r["group"] for r in group if r["window"]}),
                ]
                for domain, ref in sorted({(r["domain"], r["reference"]) for r in rows})
                if (
                    group := [
                        r
                        for r in rows
                        if (r["domain"], r["reference"]) == (domain, ref)
                    ]
                )
            ],
            "Matches across trajectories. Dotted lines mark window positions. A dashed line marks overlap.",
        )
