# Reproducing the chronological reports

[Overview](../README.md) · [Results and provenance](../results/README.md) · [Execution boundaries](EXECUTION.md)

The two notebooks are independent offline reports. Use the root of this checkout as the working directory. The scientific definitions are those of [AAI-A-1.0](../design/README.md). Historical evidence comes from the author's earlier Part A work. The course readers and displays implement a separate analysis. They do not start a trained model.

## Regenerate the reports

Use Bash with an existing Python environment containing the reporting dependencies in [pyproject.toml](../pyproject.toml). The reviewed environment for rendering used CPython 3.12.14, Matplotlib 3.11.2, NumPy 2.5.5, ipykernel 7.4.0, nbclient 0.11.0 and nbformat 5.11.1. Use CPython 3.12.14 for the recorded sampling behavior. The controlled readers and tests use the standard library, including the Europe/Paris time zone database. A separate environment can install the package with its report extra using `uv pip install '.[report]'` where the dependencies are available. An existing compatible environment requires no installation.

```bash
export PRIVATE="$(dirname "$PWD")/bitemporal-tgn-advanced-ai-storage"
export PYTHONPATH="$PWD/src"
export PYTHONDONTWRITEBYTECODE=1
export MPLBACKEND=Agg
umask 077
mkdir -p "$PRIVATE/review"
python -m aai.report --review "$PRIVATE/review"
```

This executes each cleared source in a fresh kernel. It writes `01_data_and_oracle_report.ipynb` and `02_models_and_validation_report.ipynb` outside the checkout and updates changed SVG exports under `results/`. Use `--only 01` or `--only 02` for one report. Each kernel needs the course package, design and release tables. No network, other project, private dataset, scheduler or GPU is required. To work interactively, start a kernel from the same directory and environment.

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
python -m unittest discover -s tests -v
```

The tests cover temporal cutoffs, delayed and tie-only assignments, score layouts, exact comparisons, masked support, complete-group boundaries, receipt joins and partial displays. Synthetic checks establish behavior of these components only. The offline executions exercise the reports against the actual course tables.
