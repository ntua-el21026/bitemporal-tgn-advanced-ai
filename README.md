# Bitemporal Correctness and Exact State Recovery in Temporal Graph Networks

**Advanced Topics in Artificial Intelligence · Part A**

Michail Athanasios Peppas · School of Electrical and Computer Engineering · National Technical University of Athens

An interaction can occur before a prediction and reach the model after it. Even when two systems have received the same interactions by the next prediction, they may have applied them in different orders. This study asks when the order changes a model's state, when the difference reaches a ranking, and how much work it takes to recover the chronological answer.

**Study status · December 26, 2026.** The first two notebooks reconstruct the six historical streams and the chronological baseline inventory. The retained evidence supports 67 of 140 P-core test results and ten of 28 five-seed means. The 50 diagnostic predictors remain designated, with none admitted to trained execution. The third notebook reports the original delay design, evidence coverage and a constructed example. The fourth notebook accounts for all 208 recovery slots and the 192 associated audits. No trained delay or recovery comparison has been acquired.

- [01 · Data and decision semantics](notebooks/01_data_and_oracle.ipynb) follows a decision through both clocks and reconciles the historical calibration and issued calendars.
- [02 · Model selection and chronological baselines](notebooks/02_models_and_validation.ipynb) distinguishes completion, metric support, file access and admission. See the [pair table](results/n02/pairs.csv) and [F04](results/n02/F04.svg).
- [03 · State and prediction under delayed availability](notebooks/03_failure_modes.ipynb) connects the original calendar to the two schedule sensitivities. The [diagnostic register](results/n03/README.md) keeps planned queries separate from observed outcomes.
- [04 · Exact recovery and computational cost](notebooks/04_recovery_and_synthesis.ipynb) compares the four policies, explains prefix validity and distinguishes [scheduled work](results/n04/README.md) from verified timing pairs.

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
6. [Experimental execution](docs/EXECUTION.md) describes the runtime budget, resource isolation, and reproducibility requirements. The [prospective amendment](docs/EXECUTION.md#prospective-amendment-to-study-oversight) distinguishes single-operator supervision from external review. The [operator guide](docs/FLEET.md) connects offline planning, controlled execution, and readback.
7. [Notebook specifications](docs/NOTEBOOKS.md) maps each question to its evidence and planned displays.

The [design files](design/README.md) give the exact cohort and calendar selections in CSV and JSON. [References](docs/REFERENCES.md) identify the source publications. [Study history](docs/HISTORY.md) distinguishes inherited evidence from prospective decisions.

## Access and reproducibility

Follow the [storage policy](docs/STORAGE_POLICY.md) for both course parts.
Use the laptop for development, approved remote hosts for experiments,
and private SLICES S3 for durable research artifacts. Prepare a
[remote course workspace](docs/COURSE_WORKSPACE.md) before running a report
or reconstructing historical inputs.

Run the four notebooks from the repository root with the [offline reporting instructions](docs/REPRODUCTION.md). The [results dictionary](results/README.md) connects each vector figure to its compact tables and identifies the available evidence. Canonical notebooks have empty outputs. Executed reports remain in controlled storage pending review.

The [course package](src/aai/) also reads the original evidence in place under explicit access controls. Full predictor reconstruction requires the prepared releases, selected parameters, transforms, states and matching evaluation records. The public tables contain no source interactions, per-query predictions or model payloads.

## Storage commands

Use the [remote storage commands](docs/REMOTE_STORAGE.md) for footprint checks,
version-pinned transfer and remote execution. Run the staged guard before
committing. Keep private adapters, grants and recovery keys outside Git.
