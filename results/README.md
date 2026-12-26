# Course tables and exhibit sources

[Regeneration](../docs/REPRODUCTION.md) · [Study population](../docs/DATA.md) · [Prespecified settings](../design/README.md)

These are compact course tables for AAI-A-1.0. The retrospective records come from the author's earlier Part A preparation and the December 25, 2026 suspension. The historical registry records 461 completed and 30 outstanding tasks. This edition reconciles a restricted cohort without certifying the original full-population handoff. Figures use these tables and the [issued calendars](../design/). No table contains a new acquisition under delayed availability.

CSV is UTF-8 with headers. Integers count events, groups, orientations or seeds as indicated. Tick values retain the source scale. Probabilities are exact fractions. Stored metric values retain their original numerical precision. Fractions shown in plots and notebooks may be rounded. Empty metric cells have no supported value. Population counts of zero are genuine counts.

## N01 · Physical streams and design

| Table | Grain, evidence and interpretation | Display |
|---|---|---|
| [sources](n01/sources.csv) | One full prepared variant per stream. Release, member, terms, origin, roles, raw quality, catalog sizes and released attribute width come from preparation manifests. The controlled reader scans physical IDs and ticks, counts groups and actor activity and verifies partition masks. | [F01](n01/F01.svg), [F02](n01/F02.svg), [F03](n01/F03.svg) |
| [splits](n01/splits.csv) | One partition per variant. Both endpoint ticks are inclusive. Tied events include every member of each group larger than one. | F01 boundaries and F02 support |
| [ties](n01/ties.csv) | Number of timestamp groups at each observed physical size. The histogram covers the entire retained release. | F02 |
| [labels](n01/labels.csv) | Preparation audit for the excluded MOOC dropout labels. These keys play no role in the feature join. | N01 §4 |
| [calibration](n01/calibration.csv) | One diagnostic stream. Training groups give the lower median 16-group event count, two rational probabilities, depths, window and origin. Panel coverage is separate. | N01 §12 |
| [panels](n01/panels.csv) | One historical validation panel and regime at seed 7611. The frozen annex supplies measurements after verification of group membership. Offsets are zero-based. The denominator is physical events in 16 groups. | N01 §12 |
| [schedules](n01/schedules.csv) | One diagnostic stream. Counts reconcile the issued positions with the actual test frame. Extension fields apply only to CollegeMsg. | N01 §13 |
| [illustration](n01/illustration.csv) | Six constructed events in arbitrary ticks, checked against the immutable example in the temporal reference. | [S01](n01/S01.svg) |
| [lineage](n01/lineage.csv) | Required transformations and checks from the protocol. This diagram makes no claim of completion. | [S05](n01/S05.svg) |

In the source table, missing and invalid refer to required fields and endpoints. Exclusions count removed self-contacts and out-of-scope prefix rows. Duplicates count additional literal copies, while repeats count occurrences after the first interaction of a directed pair or unordered contact. The top sources are the most active 1% of the source catalog rounded up. Their event count uses the same oriented exposure unit as the denominator, twice the physical count for HighSchool2013. Gap percentiles use nearest ranks on consecutive distinct ticks across the release. GoogleLocal's source width is 172 and its observed model input width is zero.

In the panel table, delayed and late arrivals count events. Inversions count reversed pairs including ties. Displacement uses positions in the event sequence. Delay quantiles are in native ticks. Maximum tie size counts events. The historical `max_actor_share` is the largest count for a single source divided by `n`, the total number of directed events in the panel. This value can be positive with zero delays. The separate diagnostic `max_marked_source_share` is `peak_marked_count` divided by `marked` in the available history and is undefined when `marked` is zero. Absent annexes are identified in the calibration table and cannot supply measurements.

The controlled reconstruction matched six full streams, 18 partitions and 36 panel observations. It checked the 48 original positions, all 293 extended positions including the single window overlap, and the counts for eight recovery schedules. The schedules define planned work only.

## N02 · Selection and evaluation

| Table | Grain, evidence and interpretation | Display |
|---|---|---|
| [components](n02/components.csv) | One variant. Component descriptions follow the author's frozen operator definitions and the [architecture references](../docs/REFERENCES.md). | [S02](n02/S02.svg) |
| [recipes](n02/recipes.csv) | One eligible route from the production freeze. Phase devices, optimizer, learning rate, decay, transformation and any dedicated PCA fit prefix. Post-PCA optimization count applies only to M0/Wikipedia. | N02 §§3, 7, 9 |
| [targets](n02/targets.csv) | One row per eligible dataset, model and training seed. The 160 rows link frozen stage status, selection, metric support, file access and admission. | [F04](n02/F04.svg), matrix and seed supplement |
| [pairs](n02/pairs.csv) | One cell per model and stream. Derived from the 160 rows and design exclusions. Counts preserve incomplete pairs. A mean requires all five qualified baseline members. | F04 support and means |
| [epochs](n02/epochs.csv) | One completed validation epoch in each locally qualified selection history. Step counts all completed Adam updates through that epoch, including the last partial window of each epoch. Selected marks the earliest maximum. The first tie or decrease terminates the history, subject to the ten-epoch limit. | N02 §§10–11 |
| [heuristics](n02/heuristics.csv) | Two methods in each of six separate P-core heuristic evaluations. No training seed is implied. | N02 §13 |
| [native](n02/native.csv) | One native test metric per completed track, with one pending row for Wiki-v2 DyGFormer. Best and pending-message epochs are native indices. The latter is specific to BenchTemp. | N02 §13 |

Binary flags use 1 for yes. Baseline, diagnosis and recovery are nested design memberships. Trained, S0 and P-core record historical task completion. Complete is their intersection. The 152 training completions yield 150 intersections, including ten members outside the 140-member baseline. The 239 epoch rows cover 73 selected predictors, 71 in the baseline.

For P-core the weighted sum is the sum of eligible reciprocal ranks times orientation weights. The denominator is eligible weight. Offered queries equal eligible plus no-valid-negative exclusions. Each point has weight one. School contact orientations have weight one half. Mean MRR is the arithmetic mean across five supported seeds. The common layout is verified by its retained identity. Native AP and ROC AUC are unweighted means of batch metrics. Native Wiki-v2 MRR uses the benchmark's query vectors and float32 reduction. No native metric is pooled with P-core.

The metric status distinguishes supported, missing, invalid, undefined, not completed and inventory only. Blank selection fields indicate no inspectable selection for that target. Pair status distinguishes design exclusions, incomplete intersections and insufficient metric support. File flags ending in `_local` report the prepared source, training and selection set, weights, warm-state records, snapshot, evaluation records and row payload. Accessible requires the complete file set and successful compact checks. Bulk files were probed at the recorded length and endpoints. Historical receipts do not certify a fresh restore. A failed source refresh withholds the affected stream's epochs, metrics, heuristics, and means across all seeds and models, including those outside a selective reassessment. Historical MRR support, authentication of the complete stored vectors, and agreement of a live predictor at original no-delay decisions are [distinct checks](../docs/DATA.md#6-scope-of-chronological-agreement).

| Population | Declared | Complete | Supported MRR | Accessible | Admitted |
|---|---:|---:|---:|---:|---:|
| Baseline | 140 | 140 | 67 | 66 | 0 |
| Diagnosis | 50 | 50 | 27 | 27 | 0 |
| M1/CollegeMsg · 27611 | 1 | 1 | 1 | 1 | 0 |
| M2/MOOC · 27611 | 1 | 1 | 0 | 0 | 0 |

Ten baseline pairs have all five values. Thirteen have partial coverage and five have none. M3/Email-EU at seed 27611 retains an accepted compact metric without local query rows. The input status separates missing or invalid evidence, unfinished stages and pending live checks. No target is admitted by this retrospective report. Private source locators, input indexes, actual per-request operands, snapshots and weights remain outside Git.

## N03 · Delayed availability

The [diagnostic dictionary](n03/README.md) describes the 50 predictor positions, 1,342 conditions, 18,800 offered primary queries, and the distinction between an authenticated boundary and a complete outcome. The design edition includes the crossed layout and a constructed dependence example. Historical file access confers no authority to run a trained predictor.

## N04 · Exact recovery

The [recovery dictionary](n04/README.md) identifies the design operands, slot dispositions and figure tables for the [fourth report](../notebooks/04_recovery_and_synthesis.ipynb). The eight schedules offer 6,431 queries before policy and repetition expansion. None of the 160 timing slots, 32 profiles or 16 untimed comparisons has a trained observation. All 120 policy versus full-replay pairs lack support.
