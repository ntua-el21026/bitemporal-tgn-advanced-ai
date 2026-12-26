# Reproducing the course reports

[Overview](../README.md) · [Results and provenance](../results/README.md) · [Execution boundaries](EXECUTION.md)

The four notebooks run offline. Use the root of this checkout as the working directory. The scientific definitions are those of [AAI-A-1.0](../design/README.md). Historical evidence comes from the author's earlier Part A work. The course readers and displays implement a separate analysis. They do not start a trained model.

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

When the owner supplies a read-only object store, set `EXTRA` to its root. Use the same two-character prefix convention as for the historical index. Repeat `--member` for every affected predictor listed under the recovered keys. For example, the following commands refresh the designated MOOC member and derive a pre-acquisition edition. They inspect only the named targets and regenerate their dependent inventory and display views. If study-specific staging is needed, start accounting **before** staging. No command here retrieves an object from a provider.

```bash
python -m aai.retrieval --private "$PRIVATE" --store "$EXTRA" --member mooc/M2/27611
python -m aai.campaign plan --private "$PRIVATE" --output results/n03
python -m aai.report --only 02 --review "$PRIVATE/review/current"
python -m aai.report --only 03 --review "$PRIVATE/review/current"
```

The coverage writer refuses to replace an observed edition or to infer zero admissions once experimental records exist. In that case use controlled reduction. Reopen affected reports after changing their source tables. Incomplete or stale release files fail the edition check.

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

These commands document separate operations for the authorized experiment. They are outside the offline reproduction path. The current design edition supplies no such authorization. Use one protected, durable course root. The wall clock starts once, immediately before the first preparation of released experimental inputs. Staging, waiting, admissions, acquisition, verification, reduction and retries all consume the same 120 hours. Never recreate the authority or the clock to resume work.

```bash
python -m aai.campaign start --private "$PRIVATE" --production
```

In a qualified CPU environment, issue a decision for a specified role and member. Repeating `--member` requests a set and requires every requested position to pass. Individual decisions remain usable if an unrelated member fails. Each decision binds the original source, accepted receipts, transformation, weight and snapshot identities, chronological query rows, numerical context and live witnesses. The subsequent worker reopens these operands. The suspended parent campaign's population-wide handoff remains unresolved.

```bash
python -m aai.admission --private "$PRIVATE" --role diagnosis --member collegemsg/M1/27611 --qualify
python -m aai.campaign ready --private "$PRIVATE" --production
```

Pass a single ready key to a worker. For a stateful run, omit `--children`. For an isolated batch, pass only its approved group indices. These examples show successive dependencies for one training seed.

```bash
run=(python -m aai.campaign execute --private "$PRIVATE" --production)
"${run[@]}" --unit 'collegemsg/M1/27611:controls:no_delay:-:-'
"${run[@]}" --unit 'collegemsg/M1/27611:controls:tie_only:7611:-'
"${run[@]}" --unit 'collegemsg/M1/27611:original:independent/lower:7611:-'
"${run[@]}" --unit 'collegemsg/M1/27611:isolated:independent/lower:7611:-' --children 2 23
```

Repeat the same command after an interruption. The journal authenticates every completed group and its predecessor. It restores only the last committed boundary. A missing or changed required parent invalidates its descendants. Preserve the private authority, attempts, original decisions and input stores together. The release procedure requires a separate integrity review before replacing the public edition.

```bash
python -m aai.campaign reduce --private "$PRIVATE" --production --output "$PRIVATE/review/diagnostic-tables"
```

The reducer reads authenticated projections and lossless operands without installing a predictor. A later scientific review can read the stored evidence after acquisition closes. This does not authorize extending the experiment. Inspect the private `n03/production/withheld.json` for specific failures. Only reviewed compact tables and their corresponding manifest belong under `results/n03/`. Then use `python -m aai.report --only 03 --review "$PRIVATE/review/current"` for the offline report.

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

These interfaces are for a later authorized run within the original active clock. The current edition supplies no production inputs, qualification, exclusive reservation or execution decision. The controller must isolate the host from competing work. Use the same private root across participating processes and the CPU class required by each member.

1. Complete diagnosis. `python -m aai.recovery assess --production --private "$PRIVATE"` performs the controlled reduction and requires the complete roster, authenticated units and no withheld evidence. It binds the edition and control seals.
2. Issue the separate recovery role in the matching runtime. For example, `python -m aai.admission --private "$PRIVATE" --role recovery --member collegemsg/M1/27611 --qualify`. The other member is `mooc/M2/27611`. A historical record and a diagnosis decision cannot substitute for either recovery decision.
3. Use `prepare` for the specified model to check the four schedules and size the pool, then `qualify` for the reserved host class. These preparatory operations require the clock and precede release. Use one shared qualification without `--model` for the identical host class, or use distinct model bindings where needed. A qualification does not transfer across boots.
4. Use `scope` to obtain the exact review identity. The independent execution authority must deposit the approved, signed `clearance/M1` or `clearance/M2` object through the protected [store](../src/aai/recovery/store.py). The [release contract](../src/aai/recovery/gates.py) binds the decision, diagnostic assessment, sizing, host stratum, qualification, branch, code and clock. It requires the measurement and plan identities, approval, issue time in ns, and measured remaining-time estimates for expected, slower-host and lost-worker scenarios. Check feasibility against the remaining elapsed budget at each dispatch. This package never grants that authority.
5. Dispatch one block key, one profile or one untimed role per invocation. Keep the reported slot order. Use the signed ledger and verification output to resolve a lost acknowledgment. A successful launcher exit alone does not establish an eligible comparison. Preserve failures, disturbances, replacement attempts, and private per-attempt verifications.
6. Verify and reduce the actual attempts without restoring a predictor. The reduction directory stays private until disclosure review. Protect each edition against replacement. A later offline inspection cannot extend the experimental deadline.

For example, after the corresponding prerequisites have been met, use these separate operations on a designated host. Supply the actual qualified CPU number in `CPU`.

```bash
real=(--production --private "$PRIVATE")
python -m aai.recovery prepare "${real[@]}" --model M2
python -m aai.recovery qualify "${real[@]}" --model M2 --cpu "$CPU"
python -m aai.recovery scope "${real[@]}" --model M2
```

Only after independent clearance for that exact scope may the following comparisons run.

```bash
python -m aai.recovery release "${real[@]}" --model M2
python -m aai.recovery execute "${real[@]}" --key R08/1
python -m aai.recovery execute "${real[@]}" --key R08/profile/B
python -m aai.recovery execute "${real[@]}" --key R08/native
python -m aai.recovery execute "${real[@]}" --key R08/diagnostic
python -m aai.recovery verify "${real[@]}"
python -m aai.recovery reduce "${real[@]}" --output "$PRIVATE/review/recovery-tables"
```

Independent physical recovery has a different trust boundary. Before copying, `independent.manifest(primary)` binds the registered diagnostic and policy workloads to the primary devices. The custodian supplies a protected isolation record on the independent branch. Restore the original logical paths and file metadata on separate media. With the primary unavailable, use `restore-inputs`, fresh `qualify`, `scope`, separate clearance, `release` and `exercise`, each with `--independent --production --private "$RESTORED"`. Supply M2 for model-specific options. The [exercise reader](../src/aai/recovery/independent.py) requires a verified restoration before comparing scientific operands. It cannot contribute observations to the primary report.
