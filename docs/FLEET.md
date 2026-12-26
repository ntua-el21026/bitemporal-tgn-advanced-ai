# Controlled execution of Part A

[Protocol](PROTOCOL.md) · [Execution constraints](EXECUTION.md) · [Reproduction and recovery](REPRODUCTION.md)

Use `python -m aai.fleet` from the course checkout in Bash on Linux. Its default operation reads the design. The interface coordinates the [diagnostic worker](../src/aai/worker.py) and [matched timing commands](../src/aai/recovery/commands.py). Scheduling, placement, and accounting adapt Michail Athanasios Peppas's Part A v1.3 methods. No other repository supplies runtime code.

## Offline use

Choose an existing, owner-only directory outside the checkout for `PRIVATE`. Use a compatible interpreter with the [recorded dependencies](REPRODUCTION.md). The following commands need no provider connection, worker, or running clock.

```bash
umask 077
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1 PYTHONHASHSEED=27611
export CUDA_VISIBLE_DEVICES="" OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
python -m aai.fleet
python -m aai.fleet status --private "$PRIVATE"
python -m aai.fleet capacity --private "$PRIVATE"
python -m aai.recovery plan
```

For the exact dependency graph, save `compile_plan()` privately. With an existing historical index, `matrix` reads authenticated environment metadata for the designated members. Use a new destination. A missing record leaves the class unknown. A CUDA-enabled build may run on CPU. The admission checks interpreter, dependency builds, architecture, flags, device, deterministic settings, precision, and the original evaluation operands. Deployment binds the complete admitted runtime, including platform, to the worker. A worker cannot select a different build for an unavailable route.

```bash
VIEW="$(mktemp -d "$PRIVATE/plan.XXXXXXXX")"
python -c 'import json; from aai.fleet.graph import compile_plan; print(json.dumps(compile_plan()))' > "$VIEW/tasks.json"
python -m aai.fleet matrix --private "$PRIVATE" --output "$VIEW/runtime.json"
```

### Generated exercise

Use an empty external directory and two CPUs in the allowed affinity mask. No historical inputs are used. The controller runs a small separate graph with two resident worker processes, each with a separate root, then a matched block with fresh child processes. It exercises lease loss, a stale receipt, a controller restart during publication, pause, readback, and private reduction. The local exercise uses generated calibration, neutral health controls, and local receipt polling. Raw counters remain available. The exercise cannot entitle a production run or estimate its duration.

```bash
RUN="$(mktemp -d "$PRIVATE/loopback.XXXXXXXX")"
python -m aai.fleet rehearse --development --private "$RUN"
dev=(--development --private "$RUN/controller")
python -m aai.fleet status "${dev[@]}"
python -m aai.fleet pause "${dev[@]}"
python -m aai.fleet recover "${dev[@]}"
python -m aai.fleet reduce "${dev[@]}" --output "$RUN/controller/tables/second"
```

Inspect `observations.json` in the exercise directory and `tables/n04/coverage.csv` in its controller root. Reopen an existing private edition with `aai.recovery.report.open_report(folder, development=True, store=store)` and the matching development `Store`. Regenerate the reviewed public notebook independently with `python -m aai.report --only 04 --review "$VIEW"`. Canonical notebooks retain no execution outputs.

## Future controlled operations

All remaining operations require separate authorization. Preserve the suspended parent, operator holds, and upstream seal. Do not infer access, funding, or capacity from an old roster. Confirm current access, read-only media, quotas, free resources, and effective shutdown protections externally before activation. No paid fallback, retired resources, laptop workers, or GPU measurement path is available. Oracle is restricted to controller duties. Only eligible, independently reviewed Google CPU placements can supply production slots. This interface neither provisions machines nor starts a remote service.

### Storage and trust

* Keep the controller's SQLite database, signing key, admission sources, reviewer files, and primary evidence on private persistent storage. Use one controller process, one trusted owner, and synchronized clocks. Workers have no login to the controller or access to the master archive.
* Give each lane a fresh native private filesystem directory named `LANE` on its host. Export just that directory to the controller as the slot's absolute `root` through an authenticated, encrypted, access-controlled POSIX mount. The worker and controller paths may differ. Use owner-only permissions, matching owner identity, bounded failure detection, coherent reads, durable file and directory fsync, atomic same-directory rename, hard links, and flock. Fail closed if a mount disappears. Never run on an unmounted fallback directory. Keep the controller database off the export.
* After enrollment, mount only `$PRIVATE/fleet/notices/$NAME` back at `$LANE/notice` on that worker. This return path lets a completed block wake the controller without polling the timing host. Protect every lane from all other lanes. Use a dedicated machine for timing with host-wide PID visibility, a shared boot-specific lock namespace, a known storage medium, and a dedicated cgroup. Drain competing processes, transfers, and monitoring. Review the [interference test and its limits](EXECUTION.md#recovery-ownership).
* Each enrollment creates a lane key and a separate journal authority. The controller transfers only assigned operands, with an authenticated manifest, and reauthenticates returned records. The recipient checks dependencies, attempt identities, group chains, control evidence, and scientific operands. Trust extends to the reviewed code and the owner on each assigned host. Signatures cannot establish honest execution by a compromised worker. Preserve the evidence, decisions, keys, and database together on protected media.

### Activation and inputs

The independent reviewer provisions a pinned public key at `$PRIVATE/fleet/reviewer.pem`. Keep the signing key outside the system. For each statement supply the exact JSON file and a detached signature of its bytes with the same basename and suffix `.sig`. The reader uses OpenSSL `pkeyutl -verify -pubin -rawin`. Use a compatible signing scheme. Content identifiers use [canonical JSON](../src/aai/lineage.py). Keep decisions immutable and replace current pointers atomically. Use integers for Unix nanoseconds, elapsed nanoseconds, bytes, and bytes per second.

The signed `activation.json` binds `namespace=production`, `stage=preparation`, the offline `plan` and `code` digests, `approved=true`, `paid=false`, `stops_verified=true`, and the approved interval from `from_ns` to `until_ns`. Obtain activation only after the external prerequisites pass. Start once immediately before the first study-specific preparation. The 120 elapsed hours include all waiting, outages, failures, retries, reductions, protection, and independent recovery. The separate course deadline is the end of January 10, 2027, Europe/Athens. The earlier limit governs.

```bash
real=(--production --private "$PRIVATE")
python -m aai.fleet start "${real[@]}" --activate
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 0
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 1
```

Use a read-only object root with `<first two digest characters>/<digest>` paths. Priority 0 addresses M2/MOOC 27611, followed by remaining diagnostic dependencies at priority 1. Repeat the same priority after interruption. Check the returned failures and private `evidence/retrieval-plan.json`. A signed intent preserves affected dependencies across an interrupted refresh. Copies are length- and SHA-256-checked before installation. Only completed, accepted source records qualify. Preserve all suspension receipts. Never replace an unavailable predictor with another seed. Priority 2 covers additional F04 records only. Schedule it separately under the same clock, without delaying eligible diagnosis, and resolve the intended N02 edition before sealing the assessment.

```bash
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 2
python -m aai.admission --private "$PRIVATE" --role diagnosis --member collegemsg/M1/27611 --qualify
```

Repeat admission for each designated member on the corresponding qualified runtime. No recalculation of historical training is part of admission. The controller's offline reader uses the signed, model-free projection. A compatible worker installs the transferred member and can retain one verified immutable predictor across grants.

### Placement and decisions

The signed `lanes.json` contains exactly `namespace`, `code`, and `slots`. Key slots by distinct identifiers such as `lane_a`. Each slot describes one disjoint partition of a measured concurrent trial. Use a new identifier and root on replacement. Retain active lanes until reconciliation. No worker width is assumed.

| Slot fields | Required evidence |
|---|---|
| `root`, `provider`, `boot`, `role`, `cpu`, `core`, `threads` | Mounted absolute path, `google`, observed boot digest, `cpu`, allowed CPU index, distinct physical core identity, one math thread |
| `protected`, `held`, `paid`, `until_ns`, `lease_ns` | Effective external stop, no hold, no charge, absolute host cutoff and positive renewal interval |
| `runtime`, `members`, `stratum`, `releases` | Digest of the admission's runtime object, map from member to that same digest, qualified stratum or null, map from recovery member to immutable release identity |
| `memory`, `scratch`, `bandwidth`, `profiles` | Simultaneous partition limits and map keyed by exact task profile. Each workload needs its own resource requirements in the same units. Optional positive `chunk` limits untimed progress to complete decisions per grant. |
| `trial` | Shared per boot. Record `namespace`, `boot`, `start_ns`, `end_ns`, `width`, `combined_peak_bytes`, measured budgets for `memory`, `scratch`, and `bandwidth`, and `limits` for the same three resources. Include resident states, detached twins, expanded readback, transfer, and temporary files. |

Collect combined resource and durable-close observations within the active preparation authorization before the first scientific grant. Use a bounded qualification on the actual placement. Provision no capacity from generated observations. Obtain the boot digest from `aai.recovery.host._boot()` and the runtime digest from `aai.lineage.digest(decision["runtime"])`. Keep the admission, worker, and recovered runtime identical.

```bash
# Controller, once for each authorized lane
python -m aai.fleet enroll "${real[@]}" --lane "$NAME"
# Controller, once for the study after configuring the lanes
python -m aai.fleet init "${real[@]}"
# Each worker in a dedicated foreground session after mounting its notice path
python -m aai.fleet worker --production --private "$LANE"
# Controller
python -m aai.fleet cut "${real[@]}"
python -m aai.fleet capacity --private "$PRIVATE" --input "$MEASUREMENTS"
```

A cut lists accepted work, active reservations, remaining children, assessment, failed obligations, replacement seals, qualified strata, and digests of observations and capacity. Supply the returned `cut`, `cut_id`, and `code` to the independent reviewer. A signed dispatch statement lives at `fleet/decisions/<digest>.json` with its corresponding signature. It contains the following fields.

* `namespace=production`, `approved=true`, `units=ns`, `code`, `plan`, `cut`, `cut_id`, `slots` from the configuration, `scope`, `issued_ns`, `expires_ns`, `reserve_ns`, and `overheads`. Diagnosis scope contains the original `clock` object, `namespace=production`, `stage=diagnosis`, `stratum=diagnosis`, and `version` equal to the fleet code digest. For recovery use the exact scope returned by the [recovery interface](REPRODUCTION.md#controlled-recovery-after-authorization).
* For a bounded first observation include `bounded` with an explicit array of registered `keys` and an absolute `stop_ns` within the approval window. Allow at most one assignment per slot and per distinct profile, with all prerequisites complete. Include measured concurrent capacity and a measured close interval. Leave `fit` and `remaining_ns` unset. A finite authorization applies only to its specified work. It makes no claim about full feasibility. Retain reusable results once in their registered positions.
* For a full decision include `remaining_ns` from the three scenarios calculated by [the budget reader](../src/aai/fleet/budget.py). Each workload profile includes its name in `profile`, `namespace`, `boot`, `runtime`, `start_ns`, `end_ns`, `elapsed_ns`, `groups`, `bytes`, `peak_bytes`, and `slower_ppm` above 1,000,000. Use the actual count of registered task positions, the applicable `audits`, and `a_applications` including the private replay for every A profile and matched block. The `ns` map partitions the interval into startup, transfer, live, cold, audit, journal, and verification. Attribute each nanosecond once. Document measurement boundaries, route equivalence, and uncertainty in the controlled record. Keep phase attribution separate from the scientific service clock.
* The `overheads` map covers preparation, qualification, assessment, sizing, reference, protection, independent, reduction, and close. Each entry supplies `namespace`, `phase`, measured `start_ns`, `end_ns`, `observed_ns`, remaining count `pending`, and `slower_ppm`. A zero pending count requires `completed` with phase and completion time `at`. Keep at least one close interval pending. Set `reserve_ns` to the measured close interval. The capacity command accepts an unsigned calculation for inspection only.

The signed `fleet/current.json` contains a positive, strictly increasing `sequence`, current `cut_id`, and `decisions` mapping diagnosis or each stratum identity to its decision digest. Reprice at completion, interruption, or a change in rates, capacity, or eligibility. Withdraw invalid capacity immediately. The controller checks the current cut before placement and the signed pointer again at issue. A changed cut requires a new decision. An existing matched block keeps its historical grant through all four arms. Retain older signatures and releases for later readback.

Only isolated variable work scales with the remaining child count. In-flight reservations retain their full charge until a verified commit. Five repeats, the A profile, and their audits alone require at least 42,855,900 event applications. The break-even rate of about 99.2 per second assumes zero time for all other work. The forecast schedules dependencies, assessment, reference creation, and exclusive boots. It reprices under slower service and the most consequential single boot loss. Missing compatibility, missing phase coverage, or an infeasible scenario withholds full dispatch. A planning estimate conveys no empirical result.

### Dispatch, inspection, and closure

```bash
python -m aai.fleet dispatch "${real[@]}"
# Separate controller session
python -m aai.fleet status "${real[@]}"
python -m aai.fleet pause "${real[@]}"
# After the dispatcher exits or after controller interruption
python -m aai.fleet recover "${real[@]}"
python -m aai.fleet status "${real[@]}"
```

The controller matches ready work to certified partitions. It favors scarce routes, waiting work, long paths, and resident members. A single writer prepares the first reference per schedule. Complete parent, successor, and terminal evidence precedes isolated children. State-bearing units continue only from authenticated group boundaries. An expired generation cannot supersede a later result. The application stores attempts, transfer and readback costs, wait reasons, and exclusions in `fleet/control.sqlite`. Summed attempt durations can overlap. Use the original elapsed clock for budget accounting.

Pause fences grants while allowing heartbeats and publication. Keep the dispatcher running through drain. After an interruption repeat recovery while live owners remain. Check the original database and receipts before resuming. A failed gate preserves the affected scope in status, events, or the private withholding ledger. Resolve the cause and obtain current authority. Never retry an intrinsic failure as an infrastructure interruption. The [recovery protocol](RECOVERY.md) allows up to two whole-block replacements for a qualifying disturbance under identical conditions. An unclosed block remains excluded.

A worker's internal closure commits local scientific evidence. The external receipt must reach its final name within the reservation. Recovery uses the signed worker time and the later of the file modification and identity change times on the published inode. A timely receipt survives a lost notice. An absent, late, or fenced receipt cannot authorize a timing. This check depends on coherent POSIX publication metadata and synchronized clocks across the participating machines. A placement must demonstrate those properties before measurements.

The controller can verify a proposal while publication is pending. A signed disposition in the same SQLite transaction as the final assignment state identifies the generation, token, reservation, block, and exact policy attempts. Only committed current-generation outcomes enter the primary reduction. Preserve the controller database with the primary records for independent readback. A failed policy can leave valid comparisons between other policies in the same undisturbed block.

```bash
# Once paused, if further work is authorized
python -m aai.fleet resume "${real[@]}"
python -m aai.fleet dispatch "${real[@]}"
# After all diagnostic obligations pass, with the dispatcher stopped
python -m aai.fleet assess "${real[@]}"
```

The assessment performs the full private reduction and binds the raw controls and historical tables. Follow [controlled recovery](REPRODUCTION.md#controlled-recovery-after-authorization) for preparation, preflight, host import, independent release, matched dispatch, and inspection. The [physical exercise](REPRODUCTION.md#independent-physical-recovery) requires separately protected media, an unavailable primary, independent authorization, and fresh qualification. Keep those observations separate.

```bash
# After the final pause and drain, once per lane
python -m aai.fleet retire "${real[@]}" --lane "$NAME"
# Complete reduction, protection, and independent work inside the original window
python -m aai.fleet reduce "${real[@]}" --output "$PRIVATE/review/final-tables"
python -m aai.fleet close "${real[@]}"
python -m aai.fleet status "${real[@]}"
```

Confirm each worker has exited. Verify the protected copy, independent disposition, final costs, and external shutdown separately. Closing the journal does not shut down provider resources. Preserve private editions. Publication requires independent review of a coherent set of N01–N04 inputs, summaries, and manifests.
