# Experimental execution and reproducibility

[Protocol](PROTOCOL.md) · [Study design](../design/README.md) · [Notebook deliverables](NOTEBOOKS.md)

## 1. Stage dependencies

This design uses completed evidence as input to a new study. Historical training remains closed. Each materialized input has a version, an owner, its permitted use, and a record of the source and transformation that produced it. The public design identifies the expected population. Controlled records bind the physical inputs.

| Boundary | Required evidence | If a requirement fails |
|---|---|---|
| Source reconstruction | Exact time scales, catalog and roles, physical membership, complete-group boundaries, ordered split and feature mappings | Withhold affected stream comparisons and preserve unaffected sources |
| Predictor admission | Verified selection, weight, transform, warmup, complete state, chronological evaluation, and numerical environment for each target | Retain exclusions and missing records. Never fill gaps from another seed or run |
| Diagnostic release | Course-specific input index, verified trace and query construction, isolated state, independent references, eligible controls, and a feasible schedule | Keep design and generated controls distinct from trained observations |
| Recovery release | Completed diagnostic assessment and verified input lineage for the recovery cases, matched workloads, byte limits, and qualified timing hosts | Withhold timing claims until the affected cases qualify |
| Reporting | Per-request validity and exclusions, raw paired operands, coverage, analysis version, and figure provenance | Publish a partial disposition wherever mandatory evidence is missing |

The course index covers the 140 historical targets and explicitly designates the 50 selected for diagnosis. The 50 use the same parent evidence without duplication. Verify complete target joins for the claimed population before releasing it. Keep native and heuristic observations in distinct registers. A restricted cohort cannot certify an upstream experiment that required 160 targets.

## 2. Numerical and temporal validity

Use the original CPU inference class for every selected diagnostic and recovery route. Record interpreter, framework and dependency versions, dtype, device, deterministic settings, random states, model implementation, and serialization format. A change of architecture, kernel, backend, or numerical path needs evidence for the affected phase. Prior equivalence carries only its demonstrated scope.

Preserve a simple independent replay. Check actual live memory, queues, temporal indexes, random generators, and candidate reads before serialization can rebuild a corrupted structure. Compare the scored operator with an untouched twin whose predictions run on a detached copy. Advance both through the next legal transition and a terminal observation. Keep extra probes outside the primary owner.

| Risk | Decisive observation |
|---|---|
| Equal-history substitution | The direct contrast of 2/3 and 11/16 must be −1/48. A substituted intermediate arm, changed tied ID, or mismatched mask fails even if the final rank matches. |
| Temporal leakage | An earlier event arriving exactly at the cutoff enters. An event occurring at the cutoff stays hidden. An unavailable earlier event remains absent. |
| Invisible state change | A changed active neighbor, insertion ordinal, random state, or score-time write is detected before restoration can hide it. |
| Contaminated branch | An isolated request leaves its parent, continuation, original answers, and terminal state unchanged. |
| Invalid recovery | A prefix with the correct length and last tick but a different interior event fails. Expiry at arrival, overflow, oversized entries, eviction, and terminal scoring follow the policy rules. |
| Statistical leakage | A removed member, invalid denominator, or mixed schedule cannot enter the corresponding estimate or display through a cached summary. |

Recheck a changed computation or an affected assumption. Reuse unchanged evidence with its provenance. Generated examples demonstrate the behavior of the tested component. Real-state restoration, performance, and outcome claims need the corresponding real inputs.

## 3. Bounded execution

Part A has a **120-hour elapsed-time budget** for the experimental work. Start the clock with the first study-specific preparation of the released experimental inputs. Count staging, calibration, acquisition, waiting, private verification, retries, reductions, protection, and the selected recovery exercise. Track development and editorial work separately. The budget is a design constraint. Feasibility still depends on measured end-to-end performance.

| Stage | Planning units | Principal scheduling constraint |
|---|---:|---|
| N03 | 1,342 | Keep chronological state within a trajectory. Release independent assignments and child requests as soon as their parents are available. |
| N04 | 208 | Reserve the entire host for each clean matched block. Isolate profiles and untimed diagnostic work. |
| Combined | 1,550 | Units differ in cost. Calibration, reference construction, audits, failed attempts, and recovery also consume time. |

Estimate wall time from measured compatible workers, route-specific rates, the longest dependency chain, exclusive reservations, and observed data movement. Include a slower-host scenario and loss of a worker. Charge startup and memory pressure at the planned concurrency. Reprice after the first real observations and at a material change in throughput or resources. Do not book theoretical speedups or treat worker count as throughput.

If the remaining measured work exceeds the time left, first remove duplicated work and improve placement without altering scientific inputs. If the study still cannot finish, preserve completed evidence and publish the shortfall. Any scientific reduction requires a dated amendment with its effect on estimands and coverage. Selecting faster or more favorable outcomes retrospectively would change the population.

## 4. Parallel execution and reuse

- Split independent work by stream, predictor, assignment, and eligible child request. Keep a complete timestamp group together. Never split the stateful trajectory at an arbitrary row.
- Maintain a queue of ready tasks with explicit dependencies. Assign compatible free capacity immediately, prioritize long paths with few eligible hosts, and schedule independent work while another result is being reviewed. Record why a ready task could not run.
- Use small, bounded batches and stream sufficient statistics and lossless evaluation operands. Measure the combined memory and storage peaks of concurrent workers, including temporary copies. Increase concurrency only within the measured envelope.
- Share immutable source projections, mappings, and candidate contexts under identical definitions. Before mutation detach all writable state, backing storage, indexes, and random generators. Keep a private replay path for comparison.
- A reusable prefix requires the same ordered effective input, phase, state, code, numerical environment, and future behavior. Validate the first differing position. Count lookup, copy, verification, eviction, and recovery costs. Independent audits remain private.
- At each optimization compare live and continued state, score words, ranks, candidate-level ties, and masks on matched inputs. Record time, peak memory, bytes, and observed limitations. A faster implementation that changes required observations or checkpoint survival defines another experiment.

## 5. Interruption and recovery

Assign a stable key to each scientific condition and a separate identity to each attempt. A single writer publishes a complete boundary with parent identity, ordered answer set, cursor, pending work, state, random generators, and accumulated cost. Publish atomically. Reconcile a lost acknowledgement against committed outputs before retrying. Keep rejected attempts and charge their resource use.

Resume untimed work only from an authenticated complete boundary. A fresh process must reproduce the next transition with a nonempty pending history. A clean timing interrupted mid-block loses its paired status. Apply the replacement conditions in the [timing protocol](RECOVERY.md). Preserve slow or failed policy outcomes.

Distinguish three reproduction claims.

1. **Report regeneration.** Recompute estimates and render exhibits from recorded operands without running the predictors.
2. **Process restart.** Restore an untimed boundary in a new process and reproduce the continued trajectory.
3. **Independent recovery.** Restore required inputs from a separate physical copy without the primary store. Repeat the preselected TGN/MOOC original diagnostic trace with seeds 27611 and 7611 under higher node-correlated delay, and the R08 matched policy comparison for the first repetition. Keep recovery timings separate from the primary sample. Record any unavailable case without substituting an easier one.

## 6. Public and controlled evidence

The public release contains definitions, study parameters, aggregate eligibility, and calendar positions. A measurement release should identify its implementation, model and data versions, environment, commands, observed coverage, and access conditions. Each figure must trace back to its numerical table and the underlying measurement record.

Keep restricted input rows, features, weights, model states, individual prediction records, runtime inventories, and access details in controlled storage. Review compact outputs for distribution rights and privacy before release. State whether a reader can inspect a result, regenerate a figure, restore a predictor, or repeat the experiment. Those are different levels of reproducibility.

## Diagnostic worker and evidence ownership

The [reproduction guide](REPRODUCTION.md) separates planning, controlled admission, named execution, reduction and offline reporting. The [scientific register](../results/n03/plan.csv) is independent of host, attempt, audit and report identity. The course cohort designates 50 predictors. Designation preserves an obligation even if no local files can satisfy it.

- [Retrieval](../src/aai/retrieval.py) resolves only required references. [Admission](../src/aai/admission.py) checks accepted producer stages and parents, authenticates the bytes used for restoration, verifies live state and random generators, tests detached scoring and continuation, checks the numerical path, and reads the ordered P-core predictions. Weight and snapshot decoding uses the restricted tensor loader. A generated decision carries its own namespace. A decision cannot be promoted by editing the record.
- [Assignment](../src/aai/assignment.py) binds original actor strings and physical rows before request filtering. The [worker](../src/aai/worker.py) keeps a private live owner and untouched twin. The [acquisition path](../src/aai/acquire.py) scores temporary copies at pre-ingestion, advances the actual queue, compares continuations and scores the ordinary post-ingestion group. Each chronological comparison starts at an independent copy of the admitted warm state. The original midpoint indices are 2194, 13031 and 5726 in CollegeMsg, MOOC and Wikipedia. The dense midpoint follows from its own time-eligible frame. Midpoints include current-tick observations on private copies. The terminal witness stops after the answer.
- The [journal](../src/aai/journal.py) uses one writer per trajectory or child, a separate attempt ledger and authenticated atomic group files. A boundary includes ordered operands, prior pin, state, pending work, cursor, access counts, random state and work through capture. The attempt ledger also spans publication and failed attempts. An interrupted writer can leave an uncommitted temporary file. Only a complete authenticated boundary enters a chain. A new process restores the last accepted state on the same numerical path. Child requests are independent once their authentic parent has passed readback. The parent and its next answer remain unchanged.
- The trusted owner controls the private key for each namespace. A keyed digest detects substitution by a file supplier without that key. It does not defend against an operator with arbitrary execution as the owner. Preserve the journal and authority separately from untrusted inputs. The local locking and persistence protocol assumes a common POSIX filesystem. Distributed publication, placement, lease recovery, measured capacity and the campaign deadline remain separate operational requirements.
- [Sealed readback](../src/aai/sealed.py) supplies immutable physical projections for the original signed decisions without restoring Torch. [Reduction](../src/aai/publication.py) reconstructs the cursor, effective histories, layouts, support, activity and lawful heuristic inputs. It rechecks every arm against [the observation rules](../src/aai/outcomes.py) before releasing tables or [statistical inputs](../src/aai/statistics.py). It authenticates parents again in a new reduction. The offline notebook reads only the resulting reviewed edition.
- The recovery study requires separately qualified designated members, the appropriate diagnostic evidence, control status and a measured feasible execution plan. The course-specific decisions have no effect on the unresolved original N02-14 seal. No production recovery input is released by this edition.
