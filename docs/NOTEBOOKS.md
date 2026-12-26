# Notebook specifications

[Study overview](../README.md) · [Research protocol](PROTOCOL.md) · [Reproduction requirements](EXECUTION.md)

The four notebooks form one scientific report. The following tables define the planned contents and evidence requirements. Figure identifiers denote intended displays. A figure is ready for interpretation only when its underlying measurements qualify.

## N01 · Data, temporal semantics, and experimental design

**Source** — `notebooks/01_data_and_oracle.ipynb`

Explain what is observable at a prediction time and what is inherited from each dataset. The primary table gives the three diagnostic sources. A separate table characterizes the additional historical streams.

| Blocks | Content | Evidence and displays |
|---|---|---|
| 01–04 | Source versions, access, event keys, quality, duplicate policy, and exclusion counts | One row per source and transformation |
| 05–07 | Time resolution, physical ties, cutoffs, partitions, and exposure | F01 stream size and partition boundaries, F02 gap and tie distributions, F03 concentration and repeated interactions |
| 08–11 | Candidate eligibility, warmup, read-only scoring, independent replay, and controlled order changes | S01 event and availability clocks, plus a worked timing example and a state inventory |
| 12–14 | Calibration from training, validation panels, resource assumptions, and lineage | Parameter table and S05 source-to-measurement diagram |

**Completion criterion.** The source tables reproduce the exact counts in [Data and predictors](DATA.md). A reader can determine which records enter each decision in the worked example. Reference fixtures cannot supply learned-model performance.

## N02 · Model selection and chronological baselines

**Source** — `notebooks/02_models_and_validation.ipynb`

Explain which trained predictors can enter the study. Read completed records only. Show the difference between training completion and a usable predictor with its matching initial state and evaluation.

| Blocks | Content | Evidence and displays |
|---|---|---|
| 01–04 | Six-by-six eligibility matrix, state and head definitions, training-only transforms, and restoration | S02 model components and the complete cohort table |
| 05–08 | Chronological scoring, tie masks, model-specific objectives, candidate layouts, and native task boundaries | Evaluation contracts and distinct denominators |
| 09–12 | Numerical class, cumulative optimizer steps, stopping at the first nonimproving epoch, checkpoint selection, and warm-state lineage | Five-seed records, historical exceptions, and missing inputs |
| 13–14 | Common P-core performance, native and heuristic comparisons, and restricted study membership | F04 per-pair baseline distributions and the input index for N03 |
| 15 | Scope of chronological agreement | Separate historical score readback and rank reconstruction from live agreement at the original no-delay decisions |

**Completion criterion.** Reconcile 36 cells, four design exclusions, 32 eligible pairs, 28 complete pairs, 140 historical targets, and 50 selected diagnostic targets. Show absent cells and preserve each seed. State how many entries have passed actual input admission.

## N03 · State and prediction under delayed availability

**Source** — `notebooks/03_failure_modes.ipynb`

Address RQ1–RQ3. Present the original requests first. Show isolated and dense results for TGN/CollegeMsg as separate sensitivity analyses.

| Blocks | Content | Evidence and displays |
|---|---|---|
| 01–04 | Assignment, calendar, measured disorder, no-delay and tie controls, and dependence examples | F05 realized disorder, S03 controlled interaction sequence, S04 crossed design |
| 05–06 | Single-factor changes in frequency and depth | F06 frequency contrasts and F07 displacement by delay depth |
| 07–08 | Union and intersection of state discrepancies, exposure and censored observations | F08 incidence-only and other fields, F09 observed runs and censored prefixes |
| 09–11 | Trained swaps, dependency tracing, changing neighborhoods, clustering, window and shuffle controls | F10 joint changes at first use, branch position, lag, and distinct owners by stream, F11 owners, retrievals, scores, and ranks, F12 retained order, removals, and messages, F13 paired assignments and their decomposition, F14 window experiments |
| 12–14 | Order, backlog, information absence, rank predicates, and signed effects | F15 decomposition, F16 margins and ties by arm and inclusion changes by model, F17 signed MRR changes with separate gains, losses, and mean absolute change |
| 15–17 | Associations, repeat and novelty strata, leverage, and candidate sensitivity | F18 changed reads versus rank changes, F19 support by stratum, F20 sampled and complete catalogs |
| 18–19 | Applicability, crossed uncertainty, design weights, coverage, and reproducible estimates | F21 is reserved for the historical interval-contact check and inapplicable to the point-only delay cohort. Show coverage in a table. |

Add a schedule panel for the original versus dense trajectory at shared points and for isolated versus dense answers at added points. Separate the original horizon from the remaining tail. Match verified positions within each parent, including those in partial calendars. Mark window overlaps, denominators, and irregular time gaps. A design-weighted estimate belongs only to the isolated question.

**Completion criterion.** Account for the 1,000 primary traces and every additional obligation in the [design register](../design/README.md). Every reported cell has its original paired operands, control status, and valid denominator. A failed equal-history comparison is withheld at every downstream display.

## N04 · Exact recovery and computational cost

**Source** — [Exact recovery and computational cost](../notebooks/04_recovery_and_synthesis.ipynb) · [Results and support](../results/n04/README.md)

Address RQ4 under the [matched timing design](RECOVERY.md). Keep the two case studies separate.

| Blocks | Content | Evidence and displays |
|---|---|---|
| 01–04 | Eight schedules, four policies, identical obligations, prefix validity, rollback, and terminal state | Policy table and an insertion example showing checkpoint invalidation |
| 05–07 | Order, isolation, sentinel evidence, synchronized service, replay counts, bytes, and peaks | F22 paired service differences and F23 observed time–storage trade-offs |
| 08–09 | Realized cadence, common decisions, severity, and support | F24 actual gaps and served requests. F25 covers the parent length and later-window studies and is outside this scope. |
| 10–11 | Per-answer correctness, repeated work, failures, valid pairs, and ratios of sums | Coverage by policy and repetition, with failed attempts visible |
| 12–14 | Display provenance, regeneration, independent recovery, limitations, and synthesis | Evidence index and a four-question summary with the supported scope of each answer |

**Completion criterion.** Reconcile 160 planned clean timings, 32 profiles, 16 untimed comparisons, and the 192 associated private audits. State the observed counts separately. Conclude with the measured trade-offs and limits of inference. Leave a question unresolved if its required evidence is absent.

## Editorial and reporting standard

- Write in academic English. Begin each section with its question and comparison unit. Explain what the evidence establishes and where it stops. Keep procedural notes, development history, and infrastructure logs outside the academic narrative.
- Use small, readable computations in the notebook and reusable routines for model execution. A report reader works from identified evidence without starting experiments. Keep canonical notebook outputs empty and execution counts null.
- Retain one reviewed executed report per notebook in controlled storage. Use the same stem with `_report.ipynb` under `notebooks/executed/` for reports cleared for public release. Keep intermediate executions separate.
- Label each figure with the population, metric, units, denominator, direction of comparison, and uncertainty. Use accessible colors plus marker or line distinctions. Check the rendered figure at final page size. Preserve a vector export and a source table.
- Keep stable figure identifiers across pages. An inapplicable panel carries a reason. Add a clearly identified supplement for an uncovered scientific distinction. Never reuse an excluded figure number for a different finding.
- Show a reported effect alongside its coverage and limitations. Retain null, unfavorable, and mixed outcomes. A blank cell must distinguish inapplicability, missing evidence, invalid measurements, and an undefined statistic.
