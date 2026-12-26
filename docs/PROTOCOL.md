# Research protocol

**Bitemporal Correctness and Exact State Recovery in Temporal Graph Networks**

Advanced Topics in Artificial Intelligence · Part A · AAI-A-1.0 · December 26, 2026

Michail Athanasios Peppas · National Technical University of Athens

## 1. Purpose

This study examines a temporal link predictor whose weights stay fixed while its internal state evolves. An event has two clocks. Event time records when the interaction occurred. Availability time records when the system could first use it. A model can process every available event and still answer differently from a model that processed those same events in historical order.

We separate three possible sources of disagreement. The process may have inserted events out of order, it may still have work in its queue, or it may never have received part of the relevant history by the decision time. Identifying which discrepancy occurred determines what a recovery policy can correct.

The study covers insertion of point events, a fixed catalog of known identities, observed evaluation requests, and controlled synthetic delays. The predictor receives no new training. Deletions, unseen-identity generalization, online parameter updates, and estimation of real network delays lie outside the study.

## 2. Research questions

| ID | Question | Comparison and unit | Primary outcome |
|---|---|---|---|
| RQ1 | How often does processing order change state, which components change, and how long can we observe a discrepancy? | Actual and chronological executions on identical available history, paired at a decision | Fraction of node–decision observations with at least one discrepant applicable field, summarized per trace |
| RQ2 | Which controlled changes in insertion order alter the information read by a model? How does clustering delays by actor affect divergence? | Single swaps with the same continuation, plus correlated minus independent assignments at fixed nominal intensity | First changed read and affected owners for each swap, alongside the paired difference in the RQ1 fraction |
| RQ3 | When do state discrepancies change predictive scores, ties, and ranks? | The same eligible prediction under actual and chronological processing, with identical candidates and cutoff | Signed change in mean reciprocal rank (MRR) per trace |
| RQ4 | What time, repeated computation, and storage does each policy require to return every chronological answer? | A complete policy execution against full replay, paired by workload, machine, and repetition | Difference in elapsed service seconds, with repeated applications and storage in bytes |

These questions allow zero effects, effects in either direction, and a change of state without a change of rank. A correct chronological reconstruction can rank a target lower than a system using a different order. Predictive utility and agreement with the reference are distinct outcomes.

## 3. Population and prior exposure

The original study design, version 1.3, supplies the temporal rules, selected weights, sampling design, and verification standards. This course protocol defines a separate, smaller population. The [study history](HISTORY.md) records the changes. The present design follows inspection of completion status, dataset structure, baseline outputs, and earlier runtime measurements. It is prospective for the new delay and recovery comparisons. Historical comparisons are descriptive.

| Population | Inclusion rule | Planned use |
|---|---|---|
| Historical baseline | All 28 model–dataset pairs with a complete training, warm-state, and chronological evaluation record for all five seeds | 140 fixed predictors from six datasets |
| Diagnostic cohort | Ten complete pairs, chosen for coverage of memory, history-based controls, source roles, and feasible CPU replay | 50 fixed predictors from three datasets |
| Schedule sensitivity | TGN on CollegeMsg, all five training seeds and the same arrival assignments | A separate comparison of original, isolated, and dense decisions |
| Recovery | TGN on CollegeMsg and JODIE on MOOC, one fixed seed pair | Four exact policies, two intensities, and two request spacings |

The public [cohort](../design/cohort.csv) fixes membership before the new acquisition. Stage completion is an inventory criterion. Actual eligibility also requires the matching predictor, state, evaluator, and provenance described in [Data and predictors](DATA.md). An unavailable member retains its declared status. No replacement is selected from performance on the test set.

## 4. Decision semantics

For a point event $e$, let $t_e$ denote event time, $a_e$ availability time, and $r$ the decision time. Earlier training and validation history is already present in the initial state $S_0$. For test events define

$$
H_r=\{e:t_e<r\},\qquad A_r=\{e\in H_r:a_e\leq r\},\qquad P_r\subseteq A_r.
$$

$P_r$ is the set already incorporated at the observed phase. An arrival exactly at $r$ can be used if the interaction itself occurred earlier. Every query at the same tick is scored before its target group can enter state. Delayed arrivals can leave holes in an otherwise chronological history. A count or a final timestamp cannot establish membership.

Let $C(X)$ reconstruct the events in $X$ from $S_0$ in increasing order of event time and stable event ID. Let $D(P_r)$ denote the actual state under the observed insertion sequence. Both executions use the same weights, feature policy, initial random state, and query layout. At the primary post-ingestion comparison, require $P_r=A_r$ and independently establish the agreement of $C(P_r)$ and $C(A_r)$. The hindsight execution $C(H_r)$ is a retrospective diagnostic only.

### Worked example

Consider two interactions involving the same user. Event 1 occurs at tick 10 and arrives at 18. Event 2 occurs at 12 and arrives at 12.

| Decision | Chronological history available to the system | Actual insertion order by the decision | Interpretation |
|---|---|---|---|
| 15 | 2 | 2 | Event 1 is absent from both lawful answers. Its absence cannot establish an order effect. |
| 20 | 1, 2 | 2, 1 | After ingestion both executions contain the same events. Any discrepancy can now be studied under equal membership. |

A repair at tick 20 cannot silently revise the information set at tick 15. Wall time spent computing an answer never moves the decision cutoff.

## 5. Experimental sequence

1. **N01 — Data and experimental design.** Reconstruct the frozen source, split, time scale, catalog, and query definitions. Check visibility with small controlled examples.
2. **N02 — Model selection and chronological baselines.** Read the completed outputs and account for every eligible and excluded pair. Bind each selected predictor to its own warm state and chronological evaluation.
3. **N03 — State and prediction under delayed availability.** Use the [diagnostic design](DIAGNOSIS.md) and [analysis plan](ANALYSIS.md) to address RQ1–RQ3. Preserve all assignment outcomes, including traces with no realized inversion.
4. **N04 — Exact state recovery.** Apply the [recovery design](RECOVERY.md) to the two prespecified cases. Establish equality at every required answer before interpreting the cost of a policy as exact recovery.

The [design register](../design/README.md) fixes the scope. Schedule changes can change model behavior, so the three diagnostic schedules have separate estimands. A successful auxiliary check cannot replace a missing main comparison.

## 6. Interpretation and completion

Results apply to the selected adapters, sources, checkpoints, request schedules, and measured systems. TGN and DyRep share all three diagnostic datasets. Other comparisons have narrower overlap. The recovery cases differ in both model and dataset, so their difference cannot isolate an architecture effect.

A complete report connects every stated estimate to the eligible inputs, exact denominator, and observed outcomes. Incomplete grids remain visible. A validity failure withholds the affected estimate even if a numerical value is available. The [execution requirements](EXECUTION.md) distinguish a complete attempt record from a complete scientific comparison.

Any material change to the cohort, delay process, query set, endpoint, or comparison rule requires a dated amendment before collecting affected outcomes. A change suggested by observed outcomes is labeled exploratory. The original definition and its evidence remain recoverable.
