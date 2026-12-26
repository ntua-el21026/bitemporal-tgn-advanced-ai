# Data and predictors

[Study overview](../README.md) · [Research protocol](PROTOCOL.md) · [Source publications](REFERENCES.md)

## 1. Cohort definition

One target is a model variant, a dataset variant, and a training seed. A complete target has a finished training run with the selected weights, a recorded initial state $S_0$, and the corresponding full chronological evaluation. We call the common custom evaluation **P-core**. Its catalog, split, sampled candidates, and masks belong to the study. Native benchmarks use their own conventions.

The inventory was closed to new training on December 26, 2026, for this study. It contains 152 completed training runs out of 160 targets. The intersection with both later stages contains 150 targets. The primary baseline comparison requires all five complete training seeds, 27611 through 27615, for a model–dataset pair.

| Source | M0 | M1 | M2 | M3 | M4 | M5 | Complete pairs |
|---|---:|---:|---:|---:|---:|---:|---:|
| CollegeMsg | 5 | 5 | Roles | 5 | 5 | 5 | 5 |
| Email-EU | 5 | 5 | Roles | 5 | 5 | 5 | 5 |
| GoogleLocal | 5 | 5 | Capacity | 5 | 0 | 4 | 3 |
| HighSchool2013 | 5 | 5 | Roles | 5 | 3 | 5 | 4 |
| MOOC | 5 | 5 | 5 | 5 | 3 | 5 | 5 |
| Wikipedia | 5 | 5 | 5 | 5 | 5 | 5 | 6 |
| **Complete pairs** | **6** | **6** | **2** | **6** | **3** | **5** | **28** |

Numbers inside the matrix count complete targets. A zero is an observed absence of a complete target. “Roles” identifies an incompatible user–item role contract. “Capacity” identifies the prespecified resource exclusion for the released one-hot JODIE head. Both are design exclusions. The four incomplete pairs contribute ten complete targets to the inventory only. Training alone does not qualify the other two trained targets. The [seed roster](../design/cohort.csv) makes these distinctions explicit.

The historical comparison retains 140 targets. Completion may depend on computational difficulty. The cohort describes the available pairs and cannot support an unrestricted six-model ranking across all six sources. Report each pair on its own support. Restrict head-to-head comparisons to shared datasets and eligible queries.

## 2. Source preparation

Each event retains the source release, the member within that release, and its one-based physical data-row index. A repeated row is a separate occurrence. Order events by integer event tick and stable event ID. Preserve tied groups intact. Retain the source-specific role namespace, destination catalog, and map to model indices. Record source terms, version, raw-to-processed correspondence, missing fields, exclusions, repetitions, ties, and split boundaries.

For each point stream, end training and validation at the last complete group whose cumulative size does not exceed 70% and 85% of the physical stream, respectively. All earlier retained events form the chronological warmup. The study is transductive. Knowing an identity is in the catalog conveys no information about its future interactions.

| Diagnostic stream | Training | Validation | Test events | Test groups | Eligible destinations | Ticks per second |
|---|---:|---:|---:|---:|---:|---:|
| CollegeMsg | 41,884 | 8,975 | 8,976 | 8,832 | 1,899 | 1 |
| MOOC | 288,224 | 61,762 | 61,763 | 50,455 | 97 | 1,000,000 |
| Wikipedia | 110,231 | 23,620 | 23,623 | 22,973 | 1,000 | 1,000,000 |

- **CollegeMsg.** Keep directed messages within one person namespace. There are no observed edge attributes. The adapter's constant carrier adds no event information.
- **MOOC.** Preserve separate user and activity roles. Join the four action attributes by action ID. Activity zero is a valid target. Exclude dropout labels from model input and feature linkage.
- **Wikipedia.** Use the interaction stream from tgbl-wiki-v2 with editor and page roles. Retain the 172 edit attributes. Exclude state labels and the native benchmark's negative samples from P-core.
- **Email-EU.** Preserve each directed recipient interaction in the historical communication stream.
- **GoogleLocal.** Use the complete historical variant with released features withheld because their availability at decision time is uncertain. A development prefix defines a different population.
- **HighSchool2013.** Use recording days 1–3, 4, and 5 in local Paris time for training, validation, and testing. An undirected contact completing at $t$ is evaluated at $t-20$ seconds. The earlier completed history can include equality at the decision boundary. Two directions carry weight one half each, with one physical update. This rule applies only to the historical comparison.

The validation panels for the three diagnostic streams retain the Part A v1.3 definition of maximum actor share. The historical workload counts each directed event once for its source. For source counts $n_s$ across all 16 groups, the share is $\max_s n_s / \sum_s n_s$. It is independent of the marking rule. In a diagnostic history, the maximum marked source share uses delayed events only. Its denominator is the number of events with $a>t$ in the available history, and the share is undefined when the count is zero.

## 3. Model roles

| ID | Variant | State to inspect | New diagnostic streams |
|---|---|---|---|
| M0 | Study GRU reference | Recurrent bank, clocks, history | Historical comparison only |
| M1 | TGN, TGB/PyG variant | Memory, messages, timestamps, recent-neighbor structure | CollegeMsg, MOOC, Wikipedia |
| M2 | JODIE | Coupled user and item banks, previous item, role-specific clocks and scale | MOOC, Wikipedia |
| M3 | DyRep, TGB variant | Memory, messages, timestamps, neighbor selection and indexing | CollegeMsg, MOOC, Wikipedia |
| M4 | TGAT | Ordered interaction history and temporal sampling inputs | CollegeMsg |
| M5 | DyGFormer | Ordered interaction history, sampled sequences and features | CollegeMsg |

TGAT and DyGFormer control for a different use of history. Their recurrent-memory fields are inapplicable. They can still show discrepancies in stored history, retrieval, or prediction. The study identifies the implemented variants explicitly because an adapter can differ from a paper's original task or head.

## 4. Historical training and selection

Consume the recorded training configuration for each target, including architecture, feature policy, transforms, negative sampler, numerical precision, and optimizer settings. The training unit was a window of four complete timestamp groups, with the final partial window retained. Each epoch reset temporal state and retained model weights and Adam state. Validation covered its full chronological partition. The selected checkpoint was the earliest maximum of validation MRR within at most ten epochs, with stopping after one full epoch without improvement. Each reported history must therefore increase strictly until selection. It ends one epoch later with a tie or decrease, unless the tenth epoch itself improves on the ninth. The public split and route tables determine cumulative steps after removing the training groups reserved for PCA on M0/Wikipedia. The masks, layouts, and selected replay require controlled records.

For M1, M3, M4, and M5 the recorded objective is weighted binary cross-entropy over labeled candidate logits. M2 uses the detached item target and temporal smoothness penalties for both roles. Retain the fitted training transforms, including the M0/Wikipedia training-only PCA projection, under their original selection records. M2/Wikipedia used GPU training and CPU inference. All ten new diagnostic pairs use their registered CPU replay paths.

Reconstruct $S_0$ conceptually by replaying the complete training and validation history in canonical order under the selected weights. Use the existing recorded state for acquisition. Bind the state to ordered warmup membership, the feature projection, model parameters, all mutable stores, clocks, outstanding messages, neighborhood indexes, and random generators. A training-end memory image under evolving parameters cannot substitute for this state.

## 5. Evidence required before use

For each included target, join the five records below under one study identifier.

1. Source release, prepared variant, split masks, node roles, feature transform, and time scale.
2. Training seed, epoch scores and denominators, selected checkpoint, optimizer recipe, and producer.
3. Full warmup membership, typed state, restoration evidence, and phase-specific numerical environment.
4. Chronological predictions, candidate and mask identities, eligible weights, and evaluation receipt.
5. The intended study role and the reason for any missing, incompatible, invalid, or inapplicable field.

Use the same frozen predictor for every associated schedule. No new optimization, checkpoint substitution, imputation, or replacement seed enters this study. If a target fails admission, retain the original inventory count and disclose the smaller verified count.

Report chronological P-core MRR and the five seed values by pair. Present the six existing heuristic evaluations separately. Retain the completed native TGN benchmarks on BenchTemp MOOC, BenchTemp Wikipedia, and Wiki-v2 under their own tasks. The unfinished native Wiki-v2 DyGFormer benchmark supplies no result. Its status does not invalidate the completed P-core DyGFormer/Wikipedia pair. No native score replaces a missing P-core score.

## 6. Scope of chronological agreement

A new assessment starts from the successful streams in the current N01 source index. For every stream represented in a selective assessment, reconcile the source and split tables with the freeze, design, prepared manifest identity, and summary commitment when available. The original index records successful names. Its agreement with the published tables supports those observations. A digest calculated now binds subsequent assessments and cannot retrospectively establish the original file identity.

For a requested stream, a contradictory physical identity or a SQLite journal invalidates the entire stream in the new edition, including its validation histories, heuristics, individual estimates, and pair means. A missing or inaccessible projection removes current access while preserving otherwise supported historical observations. A failed predictor or an unavailable heuristic layout witness limits the claims that depend on that evidence. The other streams retain their own support.

Preserve the reviewed edition. Physical identity includes the path, byte count, modification time, status change time, and inode. Even a byte-identical copy can change this identity. Within the authorized preparation window, the [selective reader](../src/aai/retrieval.py) accepts `--prepared-root` for one relocated stream in a separate working edition. It authenticates the bytes against the frozen digest and repeats the N01 scan for that stream alone. Every field except the physical file identity must agree, including warmup order and the first test group’s event count. Reassess each named predictor against the new binding. Withhold the remaining members until reassessed. Resume any interrupted operation with the same arguments before using the edition. Historical support alone cannot qualify a new execution.

The [chronological reader](../src/aai/readback.py) authenticates the complete historical payload and verifies the offered queries, candidate layouts, and masks against the physical test groups. It recalculates ranks, exclusions, eligible weight, and MRR from the stored vectors. This computation does not evaluate a neural model. The same pass retains the response operands for each original scheduled group together with the identity of the strictly earlier ordered test prefix. The private references belong to the same frozen member, initial state, and numerical path as the [restoration check](../src/aai/admission.py).

Restoration compares $S_0$, the first group's scores, and the first post-update state with the historical evidence. Agreement with a detached scoring copy on the next group establishes internal consistency only. The [no-delay control](../src/aai/acquire.py) then compares each original post-ingestion response through the last registered decision, conditional on the same chronological history. Check exact query and event identities, source and decision tick, ordered candidates and chunks, target, mask, score words, eligible tie identities, ranks, reciprocal ranks, and exclusion reasons. Any disagreement invalidates the control. Retain the scheduled comparisons privately for independent readback without another full inference pass. No claim of historical operator equivalence follows for other decisions, counterfactual histories, or numerical environments.
