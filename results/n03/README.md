# State and prediction under delayed availability

[Report](../../notebooks/03_failure_modes.ipynb) · [Scientific definitions](../../docs/DIAGNOSIS.md) · [Estimands](../../docs/ANALYSIS.md) · [Reproduction](../../docs/REPRODUCTION.md)

This is the pre-acquisition edition of AAI-A-1.0. It records the issued experimental positions and the December 2026 historical inventory. All 50 diagnostic members have historical completion records. Of these, 27 have a supported chronological scalar and locally accessible file sets. No course decision has admitted a trained predictor. No delayed prediction, uncertainty interval or recovery estimate is available.

## Provenance and units

| File | Meaning |
|---|---|
| [members.csv](members.csv) | One prescribed predictor. The key is dataset, model and training seed. Complete, supported and accessible are binary indicators from the corresponding [historical record](../n02/targets.csv). Admitted records a separate course decision. |
| [plan.csv](plan.csv) | One scientific condition. The key fixes member, family, regime, arrival seed and variant. A dash means the axis does not apply. Assignment omits the model and training seed. Parents are space-separated unit keys. |
| [estimates.json](estimates.json) | Empty tables and grids in this edition. An observed edition contains the compact derivatives described below. An absent value never means a measured zero. |
| [edition.json](edition.json) | Namespace, identity of the parsed [design](../../design/) and SHA-256 identities of the three tables. The reviewed Git revision supplies the trusted offline manifest. |

The plan distinguishes positions to inspect from observations. A position is a complete request group, including an isolated child, or a request eligible for a swap search. The search stops at its first qualifying case. The compact interventions and the two-endpoint catalog experiment each commit one result per unit. Other units commit one boundary per group. Acquired and verified count boundaries. Dispositions distinguish missing, partial, failed, absent exposure, undefined eligible mass and valid outcomes. A partially acquired trajectory does not supply a complete estimate.

Only original traces contribute to `primary_offered`. Their 18,800 queries exclude all controls, pre-ingestion probes, auxiliary comparisons and schedule sensitivities. The 110 isolated rows cover 31,680 child requests. Elapsed time, attempted work, retries, restores and audit operations have separate controlled records. A design count is not a forecast of throughput.

[S03](S03.svg) illustrates a constructed integer update and a discarded branch. [S04](S04.svg) shows the crossed seed design. Neither figure uses observations from a trained model. F21 is reserved for interval contacts and does not apply to the point streams.

## Observed edition schema

`tables` is keyed by scientific unit. Each entry binds its verified boundary chain, condition, parent keys and the following applicable summaries. All estimates retain the denominators of their own support. The [display reader](../../src/aai/displays.py) combines only identified records.

| Fields | Interpretation | Displays |
|---|---|---|
| `nominal`, `disorder`, `groups[].exposure` | Exact probability, depth and window in native ticks. Full suffix and per-request counts, nearest-rank delay quantiles, lateness, displacement in positions, inverted pairs including ties, shared endpoints, marked-source concentration and clustering. Concentration is the sum of squared shares. | F05–F07, F13–F14 |
| `trace`, `groups`, `components`, `patterns`, `intersections`, `ownerless` | Affected and applicable owners, full-node and reference-exposed denominators, current reads, component overlap, numeric errors and global violations. A group is identified by its zero-based position. Gaps use seconds. | F08 |
| `runs` | Counts of owners with matching observed run descriptors, elapsed seconds, interventions between observations, read and write counts, censoring and missing neighbors. Isolated requests have no durations. | F09 |
| `extra` for interventions | Matched branches, shared endpoints, operation counts to first changed reads, writes, message changes, displacements, evictions and changed scores or ranks. A search without a qualifying pair has no effect estimate. | F10–F12 |
| `membership` | Intersection and exclusive counts in the correlated and independent available histories at matched requests. | F13 |
| `groups`, `trace` | Offered queries, eligible queries and weights, exclusion counts, matched reciprocal-rank sums and means, direct actual-minus-canonical effect, order, backlog, absence, gains, losses and absolute changes. Pre-ingestion fields use the prefix `pre_`. Also includes score margins, tie mass, top-k changes and paired heuristic-minus-C(A) differences. | F15–F17 |
| `trace.read_association`, `strata` | Spearman association over matched decisions, explicit reasons for undefined correlations, descriptive partition counts, weighted totals and means. | F18–F19 |
| `extra` for catalogs | Sampled, restricted and full ranks by arm at both endpoints. Comparisons at common positions separate layout changes from additional competition. | F20 |
| `groups` with the [extension register](../../design/college-extension.csv) | Dense minus original at shared decisions, dense minus isolated elsewhere, gaps from each appropriate parent, windows, overlap, eligible weight and horizon. | Schedule |

`grids` preserves all 25 crossed positions, missing groups, ratio operands and the equal-weight estimate by model, dataset, regime, endpoint, schedule and domain. Primary uncertainty uses 2,000 draws at seed 27611, including defined and undefined counts, synchronized and seed-only sensitivity and omission diagnostics. Incomplete mandatory grids withhold estimates. An undefined draw withholds the interval. The isolated analysis uses inverse inclusion probabilities and reports sampling variance separately. The dense schedule is fixed.

Series with missing evidence retain only their verified contributions to eligible bounds or partial accounting. The acquisition journal holds the original physical histories, per-query scores and masks, candidate comparison signs, tied IDs, restored states, clock, access witnesses and authenticated decisions. These operands remain restricted. The public reader checks the released derivatives against their manifest. Independent verification of the operands requires controlled readback.
