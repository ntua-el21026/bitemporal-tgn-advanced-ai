# Bitemporal Correctness and Exact State Recovery in Temporal Graph Networks

**Advanced Topics in Artificial Intelligence · Part A**

Michail Athanasios Peppas · School of Electrical and Computer Engineering · National Technical University of Athens

An interaction can occur before a prediction and reach the model after it. Even when two systems have received the same interactions by the next prediction, they may have applied them in different orders. This study asks when the order changes a model's state, when the difference reaches a ranking, and how much work it takes to recover the chronological answer.

**Study status — December 26, 2026.** This release specifies the study and its sampling plan. The baseline inventory records completed work from an earlier training campaign. The delayed predictions and recovery measurements are prospective. The repository contains no claims about their outcomes.

## Research questions

| Question | Comparison | Primary quantity |
|---|---|---|
| RQ1 · State | Actual insertion order versus chronological replay of the same available events | Fraction of node observations with a state discrepancy |
| RQ2 · Mechanism | Matched delay assignments and controlled changes to event order | Paired exposure differences and the first changed read |
| RQ3 · Prediction | Rankings at the same decision, with the same candidates and history membership | Signed change in mean reciprocal rank |
| RQ4 · Recovery | Four exact policies serving the same requests under matched conditions | Paired service time, repeated work, and storage |

## Study populations

| Stage | Scope | Unit |
|---|---|---|
| Historical comparison | 28 complete model–dataset pairs across six datasets | 140 trained predictors with five seeds per pair |
| Diagnosis | 10 of those pairs across CollegeMsg, MOOC, and Wikipedia | 50 fixed predictors × 5 arrival seeds × 4 delay regimes |
| Query schedule sensitivity | TGN on CollegeMsg | One fixed calendar, analyzed as isolated requests and as a continuous trajectory |
| Exact recovery | TGN on CollegeMsg and JODIE on MOOC | 8 schedules × 4 policies × 5 repetitions |

The 50 predictors are a subset of the 140. The 1,000 primary diagnostic conditions share predictors and arrival traces. They do not form 1,000 independent samples.

## Reading guide

1. [Research protocol](docs/PROTOCOL.md) defines the scientific questions, populations, and temporal semantics.
2. [Data and predictors](docs/DATA.md) documents the completed cohort, source releases, model variants, and input requirements.
3. [Diagnostic methods](docs/DIAGNOSIS.md) specifies delay generation, interventions, and the three observation schedules.
4. [Statistical analysis](docs/ANALYSIS.md) defines the estimators, uncertainty, exclusions, and interpretation.
5. [Exact recovery](docs/RECOVERY.md) specifies the policies, workload, timing, and correctness criteria.
6. [Experimental execution](docs/EXECUTION.md) describes the runtime budget, resource isolation, and reproducibility requirements.
7. [Notebook specifications](docs/NOTEBOOKS.md) maps each question to its evidence and planned displays.

The [design files](design/README.md) give the exact cohort and calendar selections in CSV and JSON. [References](docs/REFERENCES.md) identify the source publications. [Study history](docs/HISTORY.md) distinguishes inherited evidence from prospective decisions.

## Access and reproducibility

The public design can be inspected with a text editor or a CSV reader. Reproducing the empirical comparisons also requires the original datasets under their respective terms, selected weights, warm states, and matching evaluation records. The public tables contain study parameters and aggregate eligibility information. They contain no interaction rows, weights, or system credentials. Implementation and executed reports are outside the scope of this release.
