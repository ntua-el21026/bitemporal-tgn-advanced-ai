# Design register

[Study overview](../README.md) · [Study history](../docs/HISTORY.md)

**AAI-A-1.0** fixes the scientific membership, schedules, and analysis settings of the course study. JSON supplies the parameters. CSV supplies the exact rows selected for each calendar or cohort. The [protocol](../docs/PROTOCOL.md) defines their interpretation. Resolve any discrepancy in a dated correction before using the affected comparison.

All files use UTF-8. CSV columns are comma-separated. A space separates seed values within a field. Group indices and request indices start at zero. Counts are ordinary cardinalities. Calendar positions refer to complete timestamp groups within the chronological test partition.

## File dictionary

| File | Row or object | Interpretation |
|---|---|---|
| [part-a.json](part-a.json) | Study definition | Seeds, time scales, exact probability pairs, tolerances, fixed regimes, interventions, analysis plan, and recovery settings |
| [cohort.csv](cohort.csv) | One of 36 model–dataset cells | Historical eligibility and the two nested experimental cohorts |
| [primary.csv](primary.csv) | One of 48 original requested groups | The observed group index, physical position, and query multiplicity |
| [college-extension.csv](college-extension.csv) | One of 293 TGN/CollegeMsg groups | Fixed selection for the isolated and dense schedules |
| [recovery.csv](recovery.csv) | One of eight policy workloads | Frozen schedule parameters, expected offered work, and five policy orders |

### Cohort

`trained_seeds` records completed training. `complete_seeds` is the intersection of training, initial-state construction, and full chronological evaluation. An empty field denotes no completed member under that definition. Read `baseline_status` to distinguish the reason.

| Status | Meaning |
|---|---|
| `included` | Five complete seeds, eligible for the baseline comparison |
| `incomplete` | Eligible model and stream, fewer than five complete seeds |
| `excluded_roles` | The released model requires different endpoint roles |
| `excluded_capacity` | The released model head exceeds the predeclared capacity envelope |

`diagnosis` and `recovery` are membership flags, with 1 for inclusion. Diagnosis takes all five complete predictors of each selected pair. Recovery uses only training seed 27611 for its two selected pairs.

### Primary and extended calendars

In `primary.csv`, `through_event` counts all test events up to and including the entire target group. Subtract `contacts` to obtain the number of earlier events before applying availability. All three streams have one direction per contact. `queries` gives the number offered before the evaluator mask. Positions do not identify individual users or carry interaction features.

In `college-extension.csv`, `role` gives the exclusive selection class. `original` and `terminal` are certainty positions. `sample` denotes a random draw. `window_only` contributes to the continuous schedule and local descriptions only. `window` is an independent label for one of the two centered and two busiest windows. Group 2211 belongs to both the random sample and a window. `inclusion_probability` is an exact fraction or 1 for the inference set. A blank means exclusion from the weighted estimator. The 288 rows other than the original five each specify one child per parent trajectory.

In `part-a.json`, `p` gives numerator and denominator, `d` a delay depth, `L` a window width, and `t0` the first training tick. All time parameters refer to the stream's own integer scale. `primary_cap` is the upper bound on the number of test events. `through_event` is the actual complete-group limit. `midpoint_group` is the original post-observation audit location. The other cold check is the terminal post-score boundary.

### Recovery schedules

The spacing equals `quarter_units` times `delay_ticks` divided by four. Use integer bucket arithmetic as specified in [Exact recovery](../docs/RECOVERY.md). `horizon_events` includes the terminal target group. `groups`, `queries`, and `positions` count required decision groups, offered queries, and candidate positions before masking for one policy run. Positions equal 101 per CollegeMsg query and 97 per MOOC query.

The characters in each `order_1` through `order_5` field are read left to right. A denotes full replay, B checkpoint replay, C query-time repair, and D bounded buffering. The first four orders place each policy once in every position. The fifth order was fixed before service measurements.

## Workload accounting

| Stage | Derivation | Planning units |
|---|---|---:|
| Original diagnostic assignments | 10 pairs × 5 predictors × 5 arrival seeds × 4 regimes | 1,000 |
| Original controls | 50 predictors × 2 controls | 100 |
| One-factor and shuffle interventions | 2 pairs × 7 variants | 14 |
| Trained swap searches | 2 fixed streams × 1 TGN predictor | 2 |
| Candidate sensitivity | 2 streams × 3 model variants | 6 |
| Isolated next requests | 100 primary plus 10 control parent trajectories | 110 |
| Dense trajectories | Same 110 conditions, each from its own initial state | 110 |
| **N03** | **Logical diagnostic rows** | **1,342** |
| Recovery timing | 8 schedules × 4 policies × 5 repetitions | 160 |
| Detailed profiles | 8 schedules × 4 policies | 32 |
| Untimed comparisons | 8 schedules × 2 roles | 16 |
| **N04** | **Planned process slots** | **208** |

The 1,550 planning units have different costs and meanings. For example, 110 isolated rows require 31,680 child requests at the group level. Each child may serve more than one query. The 192 private verification traversals belong to their corresponding timing or profile. Neither children nor verification traversals add independent scientific replicates.

The design tables report intended membership and historical completion only. No column certifies a new measurement, actual resource availability, or a successful recovery.
