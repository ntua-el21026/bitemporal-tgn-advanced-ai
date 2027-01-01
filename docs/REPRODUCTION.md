# Reproducing the course reports

[Overview](../README.md) · [Results and provenance](../results/README.md) · [Execution boundaries](EXECUTION.md)

The four notebooks run offline. Use the root of this checkout as the working directory. The scientific definitions are those of [AAI-A-1.0](../design/README.md). Historical evidence comes from the author's earlier Part A work. The course readers and displays implement a separate analysis. They do not start a trained model.

## Execution location

Follow the [storage policy](STORAGE_POLICY.md). The offline commands below
run on a prepared remote host with verified inputs. Resolve filesystem paths
there, including sibling directories and private review output. Preserve
each release's expected layout. Keep the active controller and its database
on the designated volume. Archive closed reports separately.

## Regenerate the reports

Use Bash with an existing Python environment containing the reporting dependencies in [pyproject.toml](../pyproject.toml). The reviewed environment for rendering used CPython 3.12.14, Matplotlib 3.11.2, NumPy 2.5.5, ipykernel 7.4.0, nbclient 0.11.0 and nbformat 5.11.1. Use CPython 3.12.14 for the recorded sampling behavior. The retrospective readers use the standard library, including the Europe/Paris time zone database. The separate diagnostic worker requires the frozen operator environment described below. A separate environment can install the package with its report extra using `uv pip install '.[report]'` where the dependencies are available. An existing compatible environment requires no installation.

```bash
export PRIVATE="$(dirname "$PWD")/bitemporal-tgn-advanced-ai-storage"
export PYTHONPATH="$PWD/src"
export PYTHONDONTWRITEBYTECODE=1
export MPLBACKEND=Agg
umask 077
mkdir -p "$PRIVATE/review"
python -m aai.report --review "$PRIVATE/review"
```

This executes each cleared source in a fresh kernel. It writes `01_data_and_oracle_report.ipynb`, `02_models_and_validation_report.ipynb`, `03_failure_modes_report.ipynb` and `04_recovery_and_synthesis_report.ipynb` outside the checkout and updates changed SVG exports under `results/`. Use `--only 01`, `--only 02`, `--only 03` or `--only 04` for one report. Each kernel needs the course package, design and release tables. No network, other project, private dataset, scheduler or GPU is required. To work interactively, start a kernel from the same directory and environment.

A missing table is identified at the point of use. Sections without its operands cannot supply new observations. Other independent sections can still run. Incompatible records fail validation. Interpret the prose as describing the accompanying edition. Review coverage and commentary again before publishing any updated edition. A previously exported figure is not evidence for a new table.

## Reconstruct the compact tables with controlled access

The source and selection records are restricted. Supply the following existing directories in the shell environment.

| Variable | Required contents |
|---|---|
| `S` | Historical storage root with the prepared projections and accepted local object stores |
| `FREEZE` | Production freeze with its workload annexes, schedule and calibration records |
| `CUSTODY` | December 25 suspension directory containing the catalog, archive index, receipt and sealed registry |
| `PRIVATE` | Owner-only course storage outside the checkout and inherited inputs |

Use the same environment as above. The first command builds per-stream retrospective summaries. The second reads readiness without writing. To export both the private index and public tables, use the third command **instead of** the second.

```bash
python -m aai.sources --storage "$S" --freeze "$FREEZE" \
  --private "$PRIVATE/sources" --output results/n01

evidence=(python -m aai.evidence --storage "$S" --freeze "$FREEZE"
          --custody "$CUSTODY" --sources "$PRIVATE/sources")
"${evidence[@]}"
"${evidence[@]}" --private "$PRIVATE/evidence" --output results/n02
```

An optional repeatable `--store` argument adds a local read-only object directory using the same two-character prefix layout. Only referenced keys are inspected. Keep the two source roots immutable and do not point an output argument into them. A registry with unresolved journal state is rejected. All database access uses read-only connections. No restore, transfer, training, calibration run or release operation is performed.

The N01 reader checks the freeze and prepared manifests, scans time-ordered physical identities, reconciles split masks, derives calibration and verifies schedule positions. Retained metadata supply raw quality and feature contracts. Neither the original raw bytes nor every feature value was independently audited. An unchanged projection reuses its private summary if its file identity, manifest, design and calibration availability agree. A missing validation annex cannot generate observations. Failed sources remain in the private source index.

The N02 reader joins the exact frozen training target to the accepted training, selection, warm-state and P-core records. It verifies compact identities, dependencies, phase-specific devices, fitted transforms, validation histories, warmup membership, snapshot and continuation evidence, test scope and layout. The corresponding historical heuristic record provides the common test-layout witness. The native tracks have separate release, selection, test and reduction checks. Native and heuristic scores remain distinct from the learned common comparison.

On subsequent reads, locations and access are refreshed and unchanged target assessments are reused. Atomic per-source and per-target files allow continuation across interrupted reads. Keep the cache with its matching reader version. When the scientific checks change, invalidate only the affected cache entries or use a new controlled destination. No cache constitutes an admission decision.

## Inspect the index

The private source index is `sources/index.json`. In the private evidence directory, `inventory.json` holds 160 unique targets, accepted parent references, phase identities, access details and failures. The three arrays in `index.json` refer to the same records for baseline, diagnosis and recovery. The latter fixes arrival seed 7611. In `missing.csv`, role is the most specific designation. Join by dataset, model and seed for nested counts. Count each expected key once when estimating required bytes. Unfinished stages do not have a recoverable completed result.

The programmatic entry point `aai.evidence.report` returns the inventory in memory. Calling `aai.evidence.select(inventory, study, "diagnosis")` with `study = aai.design.read_design()` requires the entire designated population. Explicit requests use a nonempty sequence of distinct `(dataset, model, seed)` tuples within the role. The current index refuses all trained requests. A complete file set still needs full authentication, numerical compatibility, inspection of live mutable state, independent score and continuation checks and ordered prediction readback. The report reader cannot grant admission.

The public historical comparison is separate from the suspended upstream campaign. The 120-hour experimental window begins with study-specific preparation of released experimental inputs. This retrospective reading, reporting and illustrative verification did not stage those inputs.

## Focused checks

```bash
python -m unittest discover -s tests -p test_reporting.py -v
```

For another historical check, select the relevant module from test_methods.py, test_evidence.py and test_sources.py. These modules cover temporal cutoffs, delayed and tie-only assignments, score layouts, exact comparisons, masked support, complete-group boundaries and receipt joins. Synthetic checks establish behavior of these components only. The offline executions exercise the reports against the actual course tables.

## Diagnostic planning and a targeted inventory refresh

Use the repository root, an existing compatible environment and the variables above. Planning reads the issued registers. The retrieval command reconciles known missing keys, references and recorded sizes in place. It produces only a private catalog at `$PRIVATE/evidence/retrieval-plan.json`. Its priority order covers the missing recovery member first, the remaining diagnosis prerequisites second and incremental compact baseline evidence last. A key contributes bytes once across all its dependent roles. Unknown sizes, unusable inputs and unresolved parents remain distinct.

```bash
python -m aai.campaign plan
python -m aai.retrieval --private "$PRIVATE"
```

After authorized activation, use the [selective import procedure](FLEET.md#activation-and-inputs). It authenticates required objects from a read-only source and refreshes the affected members. A separate refresh of an already staged member uses `python -m aai.retrieval --private "$PRIVATE" --store "$EXTRA" --member mooc/M2/27611` under the same active clock and preparation authority. For single-operator execution, use only `$PRIVATE/objects` as `EXTRA` or omit the option for indexed objects. Keep the temporary custody mount separate from all registered stores and prepared databases. Finish an interrupted member refresh with identical arguments before staging or assessment. Both refresh routes close when the historical edition is fixed. The resulting N02 tables remain in the private evidence directory. Keep the prior public edition intact until a coordinated release of all dependent tables, manifests, and reports. The offline notebooks continue to read the reviewed edition.

## Exercise the worker with generated inputs

Use a dedicated Linux process with one CPU thread and a matching preexisting scientific environment. The `operators` extra records package versions. The specific Torch and torch-scatter builds, interpreter, deterministic execution, precision and devices must also match each producer receipt. Package versions alone do not qualify a numerical path. See the [operator notes](../src/aai/operators/NOTICE.md) for attribution and state semantics. A CUDA-enabled build can serve CPU inference. M2/Wikipedia retains a distinct CUDA training class.

This bounded example uses generated data and an owner-only development store. The example uses the same keys as the issued units within a separate namespace. It uses 24 artificial groups and three original observations. No private historical source is opened. Its files cannot supply the course report. Use a new development directory when the implementation changes.

```bash
export CUDA_VISIBLE_DEVICES="" OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
DEV="$(mktemp -d "$PRIVATE/review/generated.XXXXXXXX")"
unit='wikipedia/M2/27611:controls:no_delay:-:-'
python -m aai.campaign execute --development --private "$DEV" --unit "$unit"
python -m aai.campaign reduce --development --private "$DEV" --unit "$unit" --output "$DEV/tables"
```

The development reducer selects the predictor of the named unit and checks all its available boundaries. For focused software checks, select the relevant module in the same environment.

```bash
python -m unittest discover -s tests -p test_campaign.py -v
```

The other diagnostic modules are `test_admission.py`, `test_operators.py`, `test_interventions.py`, `test_outcomes.py` and `test_statistics.py`. They cover generated operators, historical schema obligations, counterexamples and exact small calculations. The frozen releases and trained checkpoints remain untested by these cases.

## Controlled operations after experimental release

The [operator guide](FLEET.md) specifies authority, clock start, enrollment, diagnostic admission, publication, and recovery. Use the fleet controller for production grants. Each role-specific admission checks source, accepted receipts, transformation, weight and snapshot identities, chronological query rows, numerical context, and live witnesses. Missing or changed dependencies withhold their descendants. Preserve the private authority, attempts, original decisions, and input stores together. The upstream population-wide handoff remains unresolved.

A separate partial reduction can expose missingness before the complete diagnostic assessment. Use a fresh private destination.

```bash
python -m aai.campaign reduce --private "$PRIVATE" --production --output "$PRIVATE/review/diagnostic-tables"
```

The reducer reads authenticated projections and lossless operands without installing a predictor. A later scientific review can read the stored evidence after acquisition closes. This does not authorize extending the experiment. Inspect the private `n03/production/withheld.json` for specific failures. Keep partial reductions private. After separate review of a coherent release use `python -m aai.report --only 03 --review "$PRIVATE/review/current"` for the offline report.

## Bounded diagnostic dispatch and restoration

Use the scoped frontier for a selected unit and its actual prerequisites. It reads a sealed production projection without installing a predictor. A continuous job receives the exact unit key. The worker discovers its first missing decision. Only isolated jobs take an explicit list of child positions.

```bash
python -m aai.campaign ready --private "$PRIVATE" --production --unit "$unit"
```

A compatible worker session may reuse one admitted owner and call `publication.frontier(worker, keys, batch=8, limit=32)` after a commit. Queue entries are suggestions. The writer authenticates the required prefix again. Keep the owner-only authority, immutable observation, periodic restart, delta chain and signed attempts together. An incompatible or failed prefix requires investigation. Replaying a failed condition as if it were an interruption would change the experiment.

## Recovery planning and offline reports

These commands read only the [course design](../design/README.md) and [reviewed recovery edition](../results/n04/README.md). Planning does not assign physical events. The report command validates the compact operands and regenerates supported figure exports. The notebook command writes a separate review copy.

```bash
python -m aai.recovery plan
python -m aai.recovery report
python -m aai.report --only 04 --review "$PRIVATE/review/current"
```

## Generated recovery checks

Use the existing compatible CPU environment and the same shell settings as for the diagnostic worker. Each example needs its own external directory. The first script compares the cold diagnostic writer with the bounded writer on the same small delayed trajectory and controls. It includes a fresh process restart. The second runs two small recovery blocks, their separate audits, two profiles, the untimed comparisons, private reduction and rendering. It also checks that changing tied identities at a fixed rank removes the affected comparison. These controls are computational work on generated inputs. They confer no host or predictor qualification.

```bash
export CUDA_VISIBLE_DEVICES="" OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
python tests/n03_storage.py "$(mktemp -d "$PRIVATE/review/storage.XXXXXXXX")"
DEV="$(mktemp -d "$PRIVATE/review/recovery.XXXXXXXX")"
python tests/n04_development.py "$DEV"
```

To inspect that same private development edition again, use `python tests/n04_development.py "$DEV" --inspect`. For individual operations choose a new directory. The following example retains every initial timing for one matched block. A newly generated fixture has 24 test groups and an explicit four-admission development stride. The clock, input role and signed records cannot cross namespaces. The host harness injects neutral calibration and disturbance readings for development while retaining actual operating system observations privately.

```bash
DEV="$(mktemp -d "$PRIVATE/review/block.XXXXXXXX")"
CPU="$(python -c 'import os; print(min(os.sched_getaffinity(0)))')"
dev=(--development --private "$DEV")
python -m aai.recovery prepare "${dev[@]}" --model M1
python -m aai.recovery qualify "${dev[@]}" --model M1 --cpu "$CPU"
python -m aai.recovery release "${dev[@]}" --model M1
python -m aai.recovery execute "${dev[@]}" --key R02/2
python -m aai.recovery verify "${dev[@]}" --key R02/2
python -m aai.recovery reduce "${dev[@]}" --output "$DEV/tables"
```

For a focused check, select one file with `python -m unittest discover -s tests -p test_recovery_service.py -v`. The related files are `test_n03_continuation.py`, `test_n03_frontier.py`, `test_n03_dependencies.py`, `test_recovery_host.py`, `test_recovery_attempts.py`, `test_n04_reduction.py` and `test_n04_independent.py`. The service test includes a fresh interpreter restoring retained checkpoints and a nonempty buffer. For untimed work, persist the bytes returned by `continuation.capture` and its separately authenticated receipt under the same workload, policy and pool limit. `continuation.resume` checks the contract, rederives the work and queue history, reinstalls the actual pool and checks the live boundary. A clean timing has no resume entry point.

## Controlled recovery after authorization

These are future operations within the original active clock. The current edition supplies no production inputs, qualification, exclusive reservation or execution decision. Use distinct private roots for the controller (`PRIVATE`), [trusted preparer](FLEET.md#trusted-cpu-preparation) (`PREP`), and each enrolled worker (`LANE`, with identifier `NAME`). Use the member’s admitted CPU runtime for preparation and worker operations. The controller verifies the resulting evidence without constructing the predictor.

1. Complete diagnosis. [Pause and drain the controller](FLEET.md#dispatch-inspection-and-closure), reconcile pending handoffs, and verify paused status with no active assignments. Keep it paused through placement approval. `python -m aai.fleet assess --production --private "$PRIVATE"` performs the controlled reduction after the diagnostic register closes. It requires the complete roster, authenticated units and no withheld evidence. It binds the edition and control seals.
2. Rebind the preparer to transfer the authenticated assessment. On the trusted host, issue the separate recovery role and size the pool across all four schedules for the model. The two designated members are `mooc/M2/27611` and `collegemsg/M1/27611`. Each needs its own recovery decision. The controller checks the diagnostic lineage, assessment, ready state, and sizing evidence before accepting each return.
3. On the enrolled host, drain other work, choose the actual CPU, and qualify the model for that placement. Save the stratum identity as `Q`. Inspect the preflight before committing resources. The launcher repeats it for each block.

```bash
# Controller after assessment
real=(--production --private "$PRIVATE")
python -m aai.fleet.preparation bind "${real[@]}"

# Trusted preparer
python -m aai.admission --private "$PREP" --role recovery --member mooc/M2/27611 --qualify
python -m aai.recovery prepare --production --private "$PREP" --model M2

# Controller
python -m aai.fleet.preparation accept "${real[@]}" --role recovery --member mooc/M2/27611

# Enrolled host
worker=(--production --private "$LANE" --model M2)
Q="$(python -m aai.recovery qualify "${worker[@]}" --cpu "$CPU")"
python -m aai.recovery preflight "${worker[@]}" --stratum "$Q"

# Controller, using the same Q
python -m aai.fleet import-host "${real[@]}" --lane "$NAME" --stratum "$Q"
python -m aai.recovery scope "${real[@]}" --model M2 --stratum "$Q"
```

For single-operator execution, include the exact scope digest in `scopes` and the qualified stratum in refreshed signed capacity before requesting `python -m aai.fleet.policy release --private "$PRIVATE" --model M2 --stratum "$Q"`. Use the same capacity when recording the release. Repeat for M1 with its own inputs. The boot, runtime, stratum, and single CPU must match the authenticated qualification at release and assignment. A change of CPU on the same host requires fresh qualification and authority. After recording the releases, update the signed slot maps and run `python -m aai.fleet.policy lanes --private "$PRIVATE"` while drained.

The primary release authority designated by the activation profile checks this exact scope and provides a signed decision with `purpose=release`, `namespace=production`, `approved=true`, `units=ns`, `code`, `plan`, `scope`, `issued_ns`, and `expires_ns`. Use the complete returned scope, including the clock, assessment and timing stratum. Store the JSON and its detached signature under the content digest under [external review](FLEET.md#independent-decisions) or use the [single-operator procedure](FLEET.md#single-operator-decisions). The release permits no execution. Use its content identity in `INITIAL`. Keep that decision, its signature and the immutable release. Record the returned release identity in the approved lane configuration before requesting the current dispatch decision. Each N04 assignment requires a separately approved bounded wave covering the current cut, release, placement, and costs. The [single-boot-loss rule](FLEET.md#resource-and-duration-evidence) precludes an ordinary priced grant even if a planning snapshot is finite. Choose the [supervision cutoff](FLEET.md#dispatch-inspection-and-closure) before dispatch. The [release reader](../src/aai/recovery/gates.py) authenticates the historical authorization separately. Keep the four arms of each matched block together, preserve attempts, and place a profile with an eligible minimal path for that policy in the same stratum.

```bash
python -m aai.recovery release "${real[@]}" --model M2 --stratum "$Q" --decision "$INITIAL"
# After recording both releases and approving the updated lanes
python -m aai.fleet resume "${real[@]}"
python -m aai.fleet dispatch "${real[@]}" --until-ns "$UNTIL_NS"
python -m aai.recovery verify "${real[@]}" --key R08/1
python -m aai.fleet reduce "${real[@]}" --until-ns "$REDUCE_UNTIL_NS" --output "$PRIVATE/review/recovery-tables"
```

Resolve a lost acknowledgment through controller recovery and the signed ledger. Once writers are fenced, `python -m aai.recovery reconcile "${real[@]}" --key R08/1` records a missing closure in that root. It never resumes or approves a partial comparison. Inspect retained receipts and audit support independently of worker exit status. Protect each private edition against replacement. A later offline inspection cannot extend the experimental deadline.

### Independent physical recovery

After drain, keep the full controller cut and the publication digest from the primary inventory. Before copying, save `python -m aai.recovery manifest "${real[@]}"` privately. Its contents identify the registered workloads, resolved logical paths, authenticated diagnostic capsule, recovery inputs and primary physical disks. Restore the required evidence on genuinely separate media at the same logical paths. Keep the original records read-only and the primary unavailable. The [exercise reader](../src/aai/recovery/independent.py) checks persistent device identities, restored paths, absence of primary devices, and the authority selected at activation. Identifiable, disjoint virtual disks support a claim about separate volumes. They cannot establish independence of the underlying hardware. Withhold a recovery claim when isolation or comparison evidence is incomplete.

Under external review, the custodian provides the reviewer-signed `fleet/isolation.json` and `fleet/isolation.sig` on the restored system. The `n04-physical-copy-v2` statement binds the independent branch, original clock, producer version, exercise keys, primary and restored disk identities, disconnection evidence digest, manifest digest, restored boot, primary unavailability, issue time and expiry. Keep this authority separate from each execution decision. Use the same restored root, boot and admitted numerical class for each route. `M1_PYTHON` and `M2_PYTHON` can select different interpreters.

Request two separate `purpose=independent` decisions, one for each returned scope. Include the same base fields as the release, the drained primary `cut` extended with `publication` from the restored inventory, its canonical `cut_id`, `stop_ns`, `reserve_ns`, and `overheads`. The cut must include the original assessment and accepted R08/1. Supply the measured `close` entry and an `independent` entry with `namespace=production`, `phase=independent`, positive `pending`, and the controlled execution budget `limit_ns`. Allow at least that budget and the close reserve between issue and stop. All operations must fit the separate custody window and the remaining study time. Keep the separately signed M2 release.

For the restored system alone, the designated authority signs `fleet/current.json` and `fleet/current.sig` for each new independent decision. The JSON names a positive advancing `sequence`, the same `cut_id`, and `decisions` mapping the returned stratum to the decision digest. Keep prior decisions readable for verification. The M1 trace runs under an external process-group deadline. Both procedures require an authenticated completion receipt after durable trace publication and before the work cutoff. The restored M2 exercise requires a current decision for R08/1 and the completed M1 trace before it may open or construct the cold reference. Its external supervisor covers the entire exercise, including workers in separate sessions, comparison, and durable publication. For each decision, stop work at the earlier of `issued_ns + limit_ns` and the earliest outer boundary less `reserve_ns`. The outer boundaries include the signed stop, decision expiry, isolation expiry, study deadline, course deadline, and any earlier operator cutoff. Keep this absolute work cutoff through restart, child execution, durable completion, and historical verification. For example, a 100-second window with a one-second work limit and a one-second close reserve allows one second of work from issue. Delayed delivery consumes that allowance. A release alone grants no time. Keep partial evidence on interruption. A local block closure or an unconfirmed comparison cannot establish completion. No independent observation can replace or repair the original sample.

#### Operator-attested restoration

Under `single-operator-v1`, the same operator supervises both runs and attests to storage isolation. No external party attests to the recovery. Keep the offline operator key off both systems. The policy process cannot authorize the restored branch. Transfer the public verification chain, signed decisions, archived capacity and placement statements, and authenticated approval measurements. The restored reader checks each distinct placement used by the controller, including superseded placements. Protect the original journal authentication material separately so the restored reader can verify the primary evidence.

The [operator checks](../src/aai/recovery/detached.py) reconstruct the drained cut from a consistent local SQLite snapshot and compare the entire inventory, including the publication digest. Verify the MOOC database and all original inputs on identifiable, read-only media. On media separate from the primary, precreate owner-only writable directories at `$RESTORED/n03-independent`, `$RESTORED/n04/production/independent`, and `$RESTORED/fleet/detached-decisions`. Leave the restored root, the `fleet` exchange area, and the `n04/production` staging parent writable. Mount the original records read-only, including `n03/production`, `n04/production/primary`, admission and source files, the MOOC database, controller ledger, primary decisions, placements, measurements, and public verification chain. Require a distinct boot and approved host, contemporaneous records of host and volume identity, disconnection and nonvisibility, and a signed isolation statement. Recheck the device view throughout the exercise.

Use the activation binding on every operator statement. Keep the original `fleet/decisions` read-only and install the new grants and release under `fleet/detached-decisions` by content identity. Each grant adds the pointer sequence. The M2 grant also names the installed release. Sign a separate `purpose=current` pointer for each grant. Bind it to the isolation digest, cut, stage, issue time, and preceding pointer digest. Sequence 1 starts the trace with a null predecessor. The reader archives each exact signed pointer at first use and checks the retained chain on readback. The M2 qualification must follow durable trace completion. The comparison remains separate from the primary estimates and requires explicit operator review before publication.

#### Restored commands for both profiles

Restoration, fresh qualification, and preflight use the original clock and the signed isolation window. Their supervisor stops work before the earliest applicable cutoff to preserve `close_ns`. Each step rechecks isolation before recording its result. These prerequisites precede their respective grants. Keep the final comparison under separate authorization and withhold the recovery claim after any late or incomplete operation.

```bash
exercise=(--production --independent --private "$RESTORED")
"$M1_PYTHON" -m aai.recovery restore-inputs "${exercise[@]}"
"$M1_PYTHON" -m aai.recovery trace-scope "${exercise[@]}"
# After signed approval of the M1 trace scope
"$M1_PYTHON" -m aai.recovery exercise-trace "${exercise[@]}" --decision "$TRACE_DECISION"
Q="$("$M2_PYTHON" -m aai.recovery qualify "${exercise[@]}" --model M2 --cpu "$CPU")"
"$M2_PYTHON" -m aai.recovery preflight "${exercise[@]}" --model M2 --stratum "$Q"
"$M2_PYTHON" -m aai.recovery scope "${exercise[@]}" --model M2 --stratum "$Q"
# After separate approval of the restored M2 scope
"$M2_PYTHON" -m aai.recovery release "${exercise[@]}" --model M2 --stratum "$Q" --decision "$INITIAL"
# Use the returned RELEASE and a current approved DECISION
"$M2_PYTHON" -m aai.recovery exercise "${exercise[@]}" --release "$RELEASE" --decision "$DECISION"
```

The M1/MOOC diagnostic trace uses higher node-correlated delay and seeds 27611 and 7611. The M2 comparison covers all four policies in R08 repetition 1. The verifier compares scientific operands with the original observations. Independent timings stay outside the primary report.
