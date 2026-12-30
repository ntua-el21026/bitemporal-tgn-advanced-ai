# Controlled execution of Part A

[Protocol](PROTOCOL.md) · [Execution constraints](EXECUTION.md) · [Reproduction and recovery](REPRODUCTION.md) · [Publication and interruption](PUBLICATION.md) · [Concurrent N03 placement](PARALLEL_PLACEMENT.md)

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

For a smaller, isolated test of external review, use an empty directory on one eligible local CPU. The simulator creates a temporary signing key for development only. It submits two separate requests, restarts the controller, and checks delivery, acceptance, and the namespace boundary. Inspect `timeline.json`. The signed development statements have no production authority.

```bash
SIM="$(mktemp -d "$PRIVATE/decisions.XXXXXXXX")"
python -m aai.fleet.review simulate --private "$SIM"
```

## Controlled operations

Production requires current authority for the applicable phase, host, and role. Preserve the suspended parent study, operator holds, and upstream seal. Verify access, read-only media, quota, funding, free resources, and effective shutdown protections before use. The execution model excludes paid fallback, retired resources, laptop workers, and GPU inference. Oracle is restricted to controller duties. Only approved Google CPU placements supply production slots. Provisioning and protected transport are external to the scientific scheduler.

### Storage and trust

* Keep the controller's SQLite database, journal authentication material, admission sources, public verification files, and primary evidence on private persistent storage. Keep SQLite on a controller-local filesystem. Use one controller process, one trusted owner, and synchronized clocks. Workers have no login to the controller or access to the master archive.
* Give each lane a fresh native private filesystem directory named `LANE` on its host. Export just that directory to the controller as the slot's absolute `root` through an authenticated, encrypted, access-controlled POSIX mount. The worker and controller paths may differ. Use owner-only permissions, matching owner identity, bounded failure detection, coherent reads, durable file and directory fsync, atomic same-directory rename, hard links, and flock. Fail closed if a mount disappears. Never run on an unmounted fallback directory. Keep the controller database off the export. For Linux NFS mounts, require server-coordinated record locking. Native preparation and attempt writers acquire both a local flock and a whole-file record lock. Test contention from the mounted client against the native writer and in reverse. Verify timestamp coherence across open, rename, and hard links before admitting a mount.
* After enrollment, mount only `$PRIVATE/fleet/notices/$NAME` back at `$LANE/notice` on that worker. This return path lets a completed block wake the controller without polling the timing host. Protect every lane from all other lanes. Use a dedicated machine for timing with host-wide PID visibility, a shared boot-specific lock namespace, a known storage medium, and a dedicated cgroup. Drain competing processes, transfers, and monitoring. Review the [interference test and its limits](EXECUTION.md#recovery-ownership).
* Each enrollment creates a lane key and a separate journal authority. The controller transfers only assigned operands, with an authenticated manifest, and reauthenticates returned records. The recipient checks dependencies, attempt identities, group chains, control evidence, and scientific operands. Trust extends to the reviewed code and the owner on each assigned host. Signatures cannot establish honest execution by a compromised worker. Preserve the evidence, decisions, keys, and database together on protected media.

### Single-operator decisions

The [prospective amendment](EXECUTION.md#prospective-amendment-to-study-oversight) allows one investigator to supervise Part A. Select the procedure before starting the clock. Use exactly one protected trust directory per run. A missing key, invalid signature, failed check, or expired window cannot change the procedure. Preserve the original trust directory and procedure for historical readback.

| Authority | Permitted statements |
|---|---|
| External reviewer | Original decisions under the external procedure only |
| Operator | Activation, actual boots and clock, capacity evidence, restoration and its successive decisions |
| Local policy process | Preparer, lane configuration, restricted N03 delegation, primary release, and exact dispatch waves for one approved run |

For single-operator execution, provision distinct canonical public keys at `fleet/operator.pem` and `fleet/policy.pem`. Keep the operator's private key off the fleet. Pin both public key hashes in the signed activation. The [verification rules](../src/aai/fleet/authority.py) bind `profile=single-operator-v1`, `policy=bounded-v1`, the run, code, plan, stable host identities, role limits, runtimes, funding and protection evidence, service identities, supervision limits, and close reserve. Use `--profile single-operator-v1` on the start command below. After that single start, sign `binding.json` over the actual clock and observed boot inventory. Preserve the same controller and preparer boots through both recovery returns.

The controller defaults to Oracle. Before the clock starts, the single operator may instead designate one protected Google host exclusively for the controller. Remove that host from the worker pool. In the signed activation set its `hosts` record to `role=controller` and `provider=google`. Include the top-level `google_controller` object with exactly three fields.

| Field | Required evidence |
|---|---|
| `identity` | The same immutable provider identity digest that keys the controller record in `hosts`. Verify its funding, shutdown protection, and storage ceiling through close. |
| `boot` | The boot digest from `aai.recovery.host._boot()` on that machine. The signed boot inventory must agree and keep the controller distinct from the preparer and all workers. |
| `ledger_disk` | The persistent block-device digest used for [physical restoration](../src/aai/recovery/independent.py). Resolve the device of the controller's `fleet` directory with `host._mount` and apply `independent._disk` to the corresponding `/sys/dev/block` entry. Require an identifiable local volume and measure available space before signing. |

For a Google SCSI Persistent Disk without a usable native identifier, a single-volume controller may also bind `gce_pd` in its signed controller host record. Verify the provider's immutable numeric disk ID, its sole attachment to the intended instance, and the guest's complete block inventory at the same boot. Set `volume` to `digest(str(disk_id))` and `witness` to `digest(["gce-pd-gpt-v1", str(UUID(table_uuid))])`, using `aai.lineage.digest` and the canonical GPT table UUID of the whole disk. These are the only two fields in `gce_pd`. Use `authority.gce_disk(gce_pd)` for `ledger_disk`. The provider identity depends on the operator's attestation. A cloned partition table can reproduce the guest witness. Keep the provider record, live boot observation, and attachment evidence with the approval.

This route requires a single visible physical disk, matching Google vendor and model in sysfs and root-controlled udev metadata, and the same GPT witness on each live check. The policy process needs read access to these device identifiers. A device number locates the record but does not identify a volume. At restoration verify a new provider attachment and sign the same two fields as `restored_gce_pd` in the isolation statement. Both the volume and guest witness must differ from the primary. Use the resulting digest as the only restored disk. Require all restored dependencies and outputs on that volume, verify disconnection independently, and retain the original read-only mount requirements.

The initial directory, live ledger, and policy process's read-only ledger view must resolve to that disk on the selected boot. Include it among the primary disks disconnected for restoration. The activation digest binds the selection to the clock and subsequent decisions. The selection cannot be introduced or changed on restart. The external procedure does not accept this option.

Use the [local policy interface](../src/aai/fleet/policy.py) on the controller. Give it a dedicated OS identity, its own protected signing key, signed inputs, and read-only access to the local control ledger. Deny provider credentials, worker access, and access to the journal key. The dispatcher communicates over a local socket with peer identity checks in both directions. The operator supplies signed `capacity.json` when resource evidence changes. Each slot adds the approved `host_id`. Bind observed admissions, placement trials, protection, storage, measurements, finite limits by task profile, and any qualified recovery scopes. Preserve the signed configurations. Drain affected owners before changing their placement unless their original grants qualify for explicit retention under standing diagnosis authority.

For each approved task profile, set positive `work_ns` and `collection_ns` in the signed `windows` map. Work runs from issue to a fixed stop. Delivery, serial dispatch, startup, service, and finalization consume that allowance. Collection has a separate window followed by a close reserve. For individually reviewed waves, stagger issue times to keep collections disjoint. With 40 units of work and 12 for collection, issue at 100 reserves [140, 152) for collection. A second such collection can start at 152 only if dispatch and all other limits permit issue at 112. Standing N03 grants use the bounded capture queue described below.

A signed positive `transfer_ns` shorter than `work_ns` less the close reserve can bound the entire synchronous dispatch on that lane. This time counts toward work and includes opening a cold reader, projecting the source, checking runtime qualification, transferring inputs, and delivering the grant. The single-operator controller records the decision, lane, opening time, and absolute cutoff in the `delivery` table before preparation. An untouched response can still be reused under the original conditions. After an interruption before the first generation, the same lane under the same decision can use only the remaining interval. An expired interval requires a new sequence.

When the approval omits `transfer_ns`, allow for dispatch to occupy the controller until the work stop less reserve. Check the combined cost of serial transfers against both existing and proposed collections. The controller rechecks remaining time before creating an attempt and enforces the transfer cutoff through publication. A scheduling conflict defers the affected work until an opening or a change in progress. An exhausted delivery allowance needs reassessment even if preparation stopped before reservation. After reservation, reconcile the original token before any further issue. See the [collection rules](PUBLICATION.md#clocks-and-notifications).

Use the `preparation` action before binding the preparer. Use `lanes` after admission and qualification, then enroll the approved lanes. This non-issuing exchange measures the approval path. Record subsequent response times, including delays, separately from scientific service. Use measured costs in updated forecasts. The dispatcher submits the current proposal automatically. It can collect prior work while the policy process checks the ledger. A changed cut invalidates a pending individually reviewed wave. After a restart, the policy can return its exact saved response if the original proposal, evidence, and capacity still apply, the same registration is live, and the remaining deadlines and supervision allow issue. Renewing a heartbeat adds no service time. Retain superseded requests and decisions. A fresh proposal needs a new sequence. A policy failure stops new grants and leaves the controller responsible for collection and fencing.

Use eligible controls to establish service observations and unlock dependent work. Unmeasured duration leaves completion time and fit undefined. Only diagnosis admits a priced wave with complete evidence. After a full assessment with the controller paused and drained, prepare and qualify both recovery cases. Use `release` for a primary scope, then record the immutable release through the [recovery procedure](REPRODUCTION.md#controlled-recovery-after-authorization). Every recovery assignment requires a bounded wave. Keep the policy process off timing hosts. [Restored decisions](REPRODUCTION.md#operator-attested-restoration) require separate offline approval.

### Standing diagnosis authority

For a continuing run the operator may sign a diagnosis capacity containing an explicit task allowlist per slot, admitted member identities, measured resource envelopes, protected storage, external allocations, and service windows. The `standing` section fixes the policy renewal interval, local and policy revocation, and the maximum capture count, bytes, memory, and free-space reserve. The independent policy process checks this capacity and signs the lane set with its exact digest. Periodic responses over the authenticated local service socket renew supervision only within that authorization. Revocation at the controller blocks use immediately. Revocation at the policy service prevents renewal. A changed producer, placement, or resource scope requires a fresh decision.

For an authorized continuation, the operator may sign a separate [N03 enrollment](../src/aai/fleet/authority.py) bound to the existing activation, clock, and boot inventory. Enrollment can add workers and identify disjoint physical cores for approved roles. The policy decision binds the effective enrollment. Keep the original activation and admission evidence intact. Replacing a lane configuration during active work requires explicit retention of each affected configuration digest and its original signed records. The controller checks placement, admission, resource charge, and collection coverage again. A retained grant keeps its original owner, generation, and deadlines.

#### Prospective controller allocation

A [prospective operating certificate](../src/aai/fleet/extension.py) binds one executable release to a paused ledger with every grant closed, all transfers settled, and no unresolved reservations. The original operator and the independent policy service sign the same allocation. The release may precede, coincide with, or follow the retirement of the distinct numerical partition. An earlier release preserves every slot, numerical environment, assignment, and eligible reader. A ready compatible-only offer has priority for newly released space. Only a matched offer that could fit after pending claims settle can constrain competing admissions.

Retirement requires terminal acceptance of all 22 registered tasks in the partition and a fresh paired qualification on the same host. Each subsequent change of placement or independently authorized storage ceiling requires a new signed decision bound to the current ledger and its immediate predecessor. The ledger records the first attempt under the new executable separately from the first attempt charged to each allocation. Task generations, partial histories, the original activation, scientific start, deadlines, producer, enrollment, and accepted observations persist. An interruption before the ledger commit leaves the predecessor authoritative. After commit, the same signed evidence must finish publication before work can resume.

#### Additional diagnostic resources

A [diagnostic expansion](../src/aai/fleet/expansion.py) may append qualified readers and workers. A change to the inventory alone confers no authority. The first expansion records the preceding executable and the exact first attempt under its successor. Further additions retain that executable unless the operator and independent policy approve a separate SLICES release after all 22 AX results and the paired rotation. A resize cannot change the executable or introduce a new worker. An empty epoch can share its successor’s first row. Historical validation uses the release interval for each attempt and the signed placement in force at issue.

For each additional host, bind the provider and instance, boot, executable, authorization, coverage, automatic shutdown, physical cores, concurrent resource measurements, and eligible runtimes. Count external allocations against any applicable trial limit. The user expressly authorizes the operator to expand this Part A campaign whenever resources become available, using all resources in scope without further questions or confirmation. A worker inherits the scientific assignment and launch settings of an admitted class, with its own trial, storage, and bandwidth bounds. The distinct numerical partition cannot be replicated. A cross-provider reader requires explicit permission for the projected data and has no worker, preparation, or recovery rights. Preserve the enrollment digest that controls access to the preparer. A separately signed sizing partition relinquishes diagnostic rights.

Use `expansion.nominate` to derive unsigned capacity and trial inputs from host evidence, measured slots, and endpoint descriptions. Bind each independent response to its source grant, generation, collection interval, output, and physical allocation. Verify the exact ordered group commitments. A claim of warm continuation also requires the preceding generation on the same reader process, an unchanged prefix, and additional positions. Measure peak resident and virtual memory under concurrent load. A resident high-water mark alone cannot justify a lower address-space limit.

A SLICES proposal binds a project allocation and data permission to a specific instance, boot, and measured processor partition. Count the full allocation and external usage against the same project limits across all sites. Both the provider lifetime and the research authorization must cover the protected stop. A flavor listing or successful development run grants no production rights. A SLICES worker needs the exact registered runtime, a completed matching numerical comparison, and a fresh concurrent trial. Exclusive recovery assignments remain ineligible.

For the additional executable, include fresh measurements for every previous expansion host using `expansion.requalify`. Reconcile the reader responses against the closed ledger generations. Existing slots, endpoint definitions, and the original scientific producer stay fixed. The release checker permits one exact change to the provider predicate in the graph module. It rejects any other change to the compiler. Each release interval is checked separately against the ledger, including intervals with no attempts.

A SLICES worker can request a smaller resource envelope through a boot-specific `resource_profile`. Bind the service CPU, resident memory ceiling, swap prohibition, and address-space limit to each measured lane. Include simultaneous peaks, available memory, scratch use, start and end times, margins, and exact reference comparisons. The profile narrows the allowed jobs to measured profiles and sizes while retaining both disk charges. Unmeasured hosts retain their full template reservations. Replacing the executable requires fresh measurements.

The optional capture setting `serial_writer = "n03-v1"` requires a new co-signed diagnostic expansion after AX retirement. The single controller reserves all live retained outputs and the largest temporary write. Each worker volume still reserves every simultaneous copy. Before staging or resuming publication, the controller refreshes its inventory and checks the signed and physical limits. Each write must fit the current room and the original grant. Without the setting, all temporary reservations remain additive.

The standing matcher skips ranking a task only when every compatible lane is occupied or defers it. Per-lane deferrals, ordering, timing checks, and final storage reservations still apply. The inventory stores task identifiers. Only selected tasks need payloads.

Use the existing draft, approval, lane authorization, and installation procedure with phase `expand`. Stage components outside the active release. Before publication the controller must still have a settled ledger, fresh resource evidence, and exclusive writer ownership. The operator and policy decisions cover the cumulative additional roster. No cache or pending assessment transfers eligibility between generations.

The operator measures unique allocated blocks across the controller and adjacent evidence roots. The upper limit is the whole number of GiB covered by those blocks and the smaller of the two free-space samples. Historical increases already covered by separate roots may be released from the protection charge once. Each new claim still has to fit the signed ceiling and the physical free space after protection, other obligations, temporary copies, and the capture reserve. A drained assessment inventory supplies the recovery baseline. Later retention, workspace, and interruption charges remain cumulative where they overlap.

The full Python source manifest determines the release identity. The policy reconstructs the predecessor manifest and verifies that the admitted scientific implementation is unchanged. The controller archives each placement with its own authority and commits the new release and attempt boundary under the writer lock. After a partial publication, only the same authenticated transaction can finish it. A mixed installation cannot resume or close. Assessment checks the imported records, the original successor history, and later attempts against their respective identities. Restoration carries the certificate and the signed assessment. An existing process cannot adopt this release by accepting a different capacity file. A compatible change of all affected executables and independent confirmation of their identities are prerequisites for use.

A separate [probe authorization](../src/aai/fleet/requalification.py) can cover a platform change before controller initialization. Its host identity and boot must remain disjoint from the enrolled fleet. Its scope names the unstarted members, prior decisions, scanner, permitted runtimes, and a short validity interval. Preserve the authenticated source receipts, require an exact initial state and both numerical probes, and check the final predecessor history for any intervening attempt. The resulting admission covers a single runtime per member. The probe confers no worker or timing authority.

When only the recorded platform changes, a [scoped platform check](../src/aai/fleet/requalification.py) can establish a distinct admission before dispatch. The original signed decision, evidence edition, numerical implementation, and all other runtime fields must match. The approved boot restores the initial state and checks the historical and continuation probes. The controller authenticates the result and preserves the prior decision. This procedure establishes agreement only at the tested points. The no-delay control still checks every comparable historical request.

Record the numerical library settings used during admission with each placement. A common package version and runtime identifier alone cannot establish equal FP32 scores across instruction sets. If a member needs a distinct launch environment, restrict its task IDs to that environment, start a clean process, and retain the original adverse comparison. Verify the settings before loading numerical libraries. Do not mix incompatible launch profiles in a resident process. A change to the launch profile requires its own agreement evidence and placement decision.

#### Dispatch and worker reuse

The [standing dispatcher](../src/aai/fleet/standing.py) reconstructs readiness on restart and advances children when all parents have accepted dispositions. Its [placement index](../src/aai/fleet/graph.py) maps approved task IDs to eligible lanes. Matching favors scarce placements, work that unlocks successors, compatible resident siblings, longer downstream paths, and older ready items. An event-count priority for unpriced descendants supplies no duration estimate. A failed or unresolved task blocks its descendants and full assessment. Independent eligible tasks may continue while shared authority, storage, and supervision remain valid.

An optional signed service table supplies estimated work and review times in the order of the sorted diagnostic IDs. Its digest binds that order. These estimates affect the ranking of downstream paths only. The signed work, transfer, and collection ceilings govern feasibility even when the expected duration is short.

Distinct nonexclusive N03 tasks can have the same profile, work allowance, or predicted collection interval. The controller checks each actual transfer against pending collection windows and the available dispatch interval. Each generation claim binds the ordered positions, parent outputs, admission, lane, and service limits. The controller reserves physical capacity in the same transaction. An offer alone conveys no ownership.

With a signed `chunk` and `align_restart=true`, a sequential grant can end at a reachable restart checkpoint within its ceiling or finish the remaining suffix. The worker checks the installed prefix against the grant. For isolated work, `resident_width` defaults to one. Widths of two or four let a worker [reuse verified ancestors](../src/aai/fleet/resident.py) across consecutive grants on the same lane, boot, runtime, admission, unit, and predecessor interval. The worker authenticates each new mailbox against the complete ancestor evidence. Each task retains its own identity, disjoint child positions, generation, lease, and receipt. Each child starts from its own reconstruction of the applicable predecessor. Observation checks still bind every query to the owner's state and retain independent twin comparisons.

#### Durable capture and independent readback

The [controller inbox](../src/aai/fleet/capture.py) releases a lane for independent work only after authenticating the returned evidence, synchronizing the primary copies, and recording the capture in SQLite. The captured task remains active. Its children wait for final acceptance. The queue retains unfinished captures across a restart. Intake accounts for queue depth and bytes, available memory, free space, and observed reader service. A due collection retains its original cutoff.

Before capture, reserve time for the worker mailbox. After capture, use the collection deadline for the remaining verification. Charge every queued copy to storage and account separately for live reader buffers, retained inputs, and transient memory. Match pending returns jointly to free readers, leaving active reads in place. A return with several eligible readers can yield a contested reader to a more constrained return. Estimate service from observed verification time per group and time outside the reader. Include the cumulative target and the distinct ancestors. A live channel can signal retained parents or an immediately preceding prefix. The estimate still charges the final restart packet. Favor routes that can meet the deadline and preserve scarce capacity. Recompute the assignment after each submission or rejected edge. No match changes the deadline or releases a descendant.

The signed capture terms may specify a local `reader_cpu` or `reader_cpus`, a per-reader memory limit, compatible profiles, and remote `readers`. Each remote entry identifies the enrolled host, boot, CPU, profiles, memory, expiry, and approved transport command. Verify the physical partition, the combined resource envelope, and the authenticated transport before enrollment. The producer's host cannot verify its own production return. The [reader](../src/aai/fleet/verification.py) starts in a separate interpreter, checks the release and boot, pins its CPU, and restricts filesystem access and system calls. Keep transport credentials with the launcher. Send only the authenticated physical projection, scoped histories, immutable packets, parent commitments, and applicable transition proofs. Readers have no model, journal key, signing authority, or publication rights.

An open channel can retain unchanged immutable inputs from its preceding request. The controller checks each reply against a fresh request identity and the native packet hashes. A disconnected reader loses its outstanding verification. A failed isolation check or invalid result removes that reader from the current pool. The original capture and authenticated adverse outcomes survive either event. Another eligible reader or the controller's independent serial path can reopen the evidence. The single writer rechecks ownership, capture authentication, dependency identities, and applicable deadlines at disposition. A stale result cannot authorize publication.

A reader can also keep a [bounded index of its own independent reconstructions](../src/aai/fleet/readback_cache.py). Each entry records the physical mapping, ordered packet hashes, producing attempts, series identity, and commitments to the supporting evidence. The index retains no predictor state, restart archive, cursor, score, outcome, or publication decision. The endpoint reserves the smaller of 4 MiB and 1/128 of its memory allowance for at most 256 entries. A new process starts empty. A fault or adverse read clears the index.

Every request rebuilds the model-free projection. Reuse requires the same release, placement authorization, scientific implementation, admission, seeds, accepted parent generations, packet identities, attempt histories, and applicable transition records. The reader checks parent positions and producing attempts again against current evidence. It compares all reconstructed parent hashes with the accepted ledger. Distinct trajectories may share their exact control ancestors. For isolated requests, the signed width of two or four bounds disjoint siblings on the same unit and profile. Each child has its own verification, including reconstruction of any predecessor it needs from the current packets.

For a continuous trajectory, the writer identifies the immediately preceding generation only if it closed with a continuation. A new grant must authorize precisely that prefix. The reader checks the original attempt history as an unchanged prefix of the current history and binds every prior packet to its independently verified content. At a periodic restart it reopens the last committed packet, verifies its binding and predecessor, and derives the cursor from its authenticated boundary. It applies the full physical, state, score, and outcome checks to every new position, then reconciles ownership over the entire sequence. A missing or mismatched commitment requires a full read. Invalid packets cannot be accepted by either path. Independent assessment and recovery always reopen the evidence outside this process.

The 300-second timeout applies while waiting for a request header. Other requests can keep the process alive between two visits to the same trajectory. Distinguish a cold start, a different reader or process, eviction, and an incompatible generation from a verified hit. Track the process request number and actual input wait. A change in process identity alone does not establish a timeout. During an active read the endpoint uses the remaining assigned interval, bounded by the collection deadline and by the authorized duration between the worker stop and that deadline. Record projection, index lookup and population times, retained bytes, and reused parent and prefix counts separately from wire reuse.

Report capture, reader submission, verification, and final disposition as distinct events. Measure capture-to-acceptance latency from the durable capture timestamp to the accepted attempt's end. Record waiting time, concurrent submissions, reader service, transfer and reuse bytes, interruptions, and writer occupancy separately. Application payload bytes exclude transport framing and retransmission. Report elapsed throughput from unique accepted work over a common interval. Overlapping service durations cannot be added to wall time. Compare guest timestamps only with measured clock agreement.

### Version handoff

The [continuation procedure](../src/aai/fleet/continuation.py) preserves one study and one writer across a change of implementation. Before the final cut, a separately retained record of closed controls and original trajectories permits background readback. A reusable result binds the source context, immutable seed, legacy record, parent commitments, successor admission, and reader version. The final review authenticates the actual packets and ledger position and reopens changed inputs. Background review by itself confers no authority.

Finish unsupported continuous prefixes under their original producer. An incomplete isolated unit can transfer only its disjoint remaining positions. Drain live grants and pending publications, retain the paused predecessor and an independent ledger digest, and reconcile the complete register. The operator's `n03-transition-v2` statement and policy service's `n03-placement-v2` decision bind the transition and placement. Installation holds both writer locks, verifies the copied ledger against the retained digest, and prepares the successor before fencing the predecessor. After retirement, an interruption must recover the prepared successor forward. Preserve the original records, costs, and adverse dispositions. Assessment and recovery verify the linked evidence from both implementations.

### Activation and inputs

For external review, the independent reviewer provisions a pinned public key at `$PRIVATE/fleet/reviewer.pem`. Keep the signing key outside the system. For each statement supply the exact JSON file and a detached signature of its bytes with the same basename and suffix `.sig`. The reader uses OpenSSL `pkeyutl -verify -pubin -rawin`. Use a compatible signing scheme. Content identifiers use [canonical JSON](../src/aai/lineage.py). Keep decisions immutable and replace current pointers atomically. Use integers for Unix nanoseconds, elapsed nanoseconds, bytes, and bytes per second.

The signed `activation.json` binds `namespace=production`, `stage=preparation`, the offline `plan` and `code` digests, `approved=true`, `paid=false`, `stops_verified=true`, the start interval `[from_ns, until_ns)`, the continuing preparation cutoff `prepare_until_ns`, and a positive shutdown margin `close_ns`. Under external review, `until_ns <= prepare_until_ns`. Single-operator execution requires `from_ns < until_ns` and `until_ns + close_ns < prepare_until_ns <= hard_ns`, with the hard stop no later than the course cutoff. At start the custody host must also have more than the close reserve remaining.

Start once immediately before the first study-specific preparation. The original authority ends at the earliest applicable hard limit, including its 120-hour deadline. The [December 27, 2026, amendment](EXECUTION.md) permits a separately authorized continuation of the same run. Retain the prior clock, activation, grants, producer, and admissions under their original identities. Preserve the start and the 120-hour instant in the successor clock. Record coverage at that instant, including unresolved work and any observation delay. A restart can reconstruct the milestone from attempts closed by the boundary. Publish total elapsed time and overrun at closure. The independent course cutoff remains the end of January 10, 2027, in Athens.

The successor activation binds the authenticated predecessor clock, issue time, evidence digest, and funded and protected horizon. Keep reserves for collection, durable closure, and safe shutdown. No extension changes an earlier grant or revives an expired decision. The preparer window must cover admission, binding, enrollment, and subsequent recovery sizing. The custody and detached restoration hosts retain their own limits. Verify the provider policies, guest timers, supervised services, and actual credit coverage before retiring any prior protection. A controller restart cannot change these boundaries.

The capacity summary shows the planning margin for the separate 72 hours of Part B, subtracting 192 hours from the time between the actual or proposed Part A start and January 11 at 00:00 in Athens. Starting on January 3 at 00:00 would leave no margin for earlier completion if both parts consumed their full allowances. This calculation grants no authority for Part B.

```bash
real=(--production --private "$PRIVATE")
python -m aai.fleet start "${real[@]}" --activate
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 0
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 1
```

For single-operator staging, bind the custody host in `activation.json` to a dedicated canonical absolute mount path (`root`) and an export identity (`source`). Compute the latter with `aai.lineage.digest([root_field, filesystem_type, mount_source])` using the literal, kernel-escaped Linux mountinfo fields for the planned export. Authenticate the export and its server separately. Use the exact path as `SOURCE` on every attempt. The controller pins the read-only mount while copying and verifies each object's mount and contents. Stage and resume must finish before the earliest of custody expiry, preparation expiry, hard stop, study deadline, and course cutoff, less the close reserve. An earlier session cutoff also applies. Keep the temporary export separate from all registered stores. Reserve time for local refresh and verification after copying. Before closing the export, check the retrieval plan and returned failures and verify that neither `evidence/pending-import.json` nor `evidence/pending-refresh.json` remains. An unresolved intent at expiry must stay recorded. Never remove it manually or resume on expired authority. Custody expiry leaves unrelated preparation under its own limits.

Use a read-only object root with `<first two digest characters>/<digest>` paths. The initial order is 11 M2/MOOC 27611 objects (122,563,224 bytes) at priority 0, then 221 additional diagnostic objects at priority 1 (232 in total, 2,688,166,015 bytes). Repeat the same priority after interruption. Check the returned failures and private `evidence/retrieval-plan.json`. A signed intent preserves affected dependencies across an interrupted refresh. Copies are length- and SHA-256-checked before installation. Only completed, accepted source records qualify. Preserve all suspension receipts. Never replace an unavailable predictor with another seed. Priority 2 covers 394 additional F04-only objects (2,374,521 bytes). The 626 distinct inputs total 2,690,540,536 bytes before working copies and outputs. Schedule it separately under the same clock, without delaying eligible diagnosis, and resolve the intended N02 edition before sealing the assessment.

```bash
python -m aai.fleet stage "${real[@]}" --activate --source "$SOURCE" --priority 2
```

### Trusted CPU preparation

The [preparation interface](../src/aai/fleet/preparation.py) separates admission, execution, and publication. The controller authenticates history, owns the primary journal, and verifies returns. A trusted Google CPU preparer restores trained members and sizes recovery pools. Workers receive only assigned capsules and operands. Keep the controller separate. A preparer normally occupies a dedicated boot. Only an explicit N03 enrollment may assign a worker partition on that boot, with separate roots, disjoint physical cores, a bounded worker window, and sizing disabled during sharing. Restore dedicated preparation capacity before recovery sizing.

Create an owner-only private root `PREP` on the preparer. Export its writable handoff area to the controller as a dedicated mount with the same guarantees as a lane. The export must include the root and its journal, admissions, and fleet subdirectories. Keep the primary signing key, controller database, and worker keys off the preparer. Provide read-only, immutable views of the current `sources` and `evidence` under `PREP` and the selected historical dependencies at their recorded absolute locations. A shared prepared database must present the same path, size, timestamps, and inode on both trusted hosts. Use the [selective relocation procedure](DATA.md) on the controller before binding a changed stream. Preserve the predecessor independently. Reject inconsistent mounts or unsealed databases. Freeze the input view through acceptance. Reconcile all pending imports and refreshes before binding it again.

Within the approved preparation window, obtain the actual boot identifiers from `aai.recovery.host._boot()`. For each intended CPU environment use an isolated process under the prescribed environment variables.

```bash
python -c 'from aai.recovery.host import _boot; print(_boot())'
# Compute hosts only
python -c 'from aai import admission, operators; from aai.lineage import digest; operators.configure_cpu(); print(digest(admission._current()))'
```

Under external review, the reviewer supplies `fleet/preparer.json` and its detached signature on the controller. The document specifies `namespace=production`, `purpose=preparation`, `provider=google`, `role=cpu`, `approved=true`, `protected=true`, `held=false`, `paid=false`, the complete original `clock` binding the activation, controller boot digest `controller`, preparer boot digest `boot`, the controller's absolute export path `root`, the list of authorized full runtime digests `runtimes`, and the protected host cutoff `until_ns`. Keep both boot identities, the export root, and the signed scope unchanged through the last recovery acceptance. A process restart on the same boot can resume an interrupted transfer. Loss of either boot binding stops preparation under that authority. The earlier preparation or host cutoff applies, less the original close reserve. The signed boot and root binding also fences worker enrollment.

```bash
# Controller after resolving inputs
python -m aai.fleet.preparation bind "${real[@]}"
# Trusted host in the corresponding CPU environment
python -m aai.admission --private "$PREP" --role diagnosis --member collegemsg/M1/27611 --qualify
# Controller
python -m aai.fleet.preparation accept "${real[@]}" --role diagnosis --member collegemsg/M1/27611
```

Binding transfers the signed clock under a separate journal key and commits the compact input edition. Original scientific checks authenticate the dependencies during admission. For each diagnostic or recovery return, the controller checks its own access to the frozen stream against the current N01 identity, manifest, and SQLite sidecars. It verifies the scoped receipt and transferred evidence, authenticates the transfer under its own key, and installs the decision last. Resume an interrupted acceptance with the same operands. Preserve the preparer's evidence and intermediate costs. Rebind after an input edition changes and after the complete diagnostic assessment. Finish outstanding handoffs before changing editions. Keep admission and sizing roots separate from worker mailboxes.

Before importing recovery inputs, the controller checks all four schedule keys and the authenticated sizing observations against the fixed pool. Release repeats this check with the same records. Insufficient capacity stops that route. Retain the observation on the preparer without resizing the pool or repeating the measurement.

Repeat admission and acceptance for each designated member on the corresponding qualified runtime. Both historical Torch builds (`2.8.0+cpu` and `2.8.0+cu128`) use CPU inference here. Historical compatibility alone does not establish placement. Match the complete current runtime, including platform, at admission and capsule consumption. Count only confirmed, compatible CPU slots. Do not count the controller as a worker. No recalculation of historical training is part of admission. Only the controller can accept the prepared artifacts into the primary journal. The assessment takes the same exclusive lock as both import routes. Finish any pending import or member refresh first. Once assessment begins, the historical fingerprints are fixed. The controller's offline reader uses the signed, model-free projection. A compatible worker installs the transferred member and can retain one verified immutable predictor across grants.

For two admission-only roots linked to the same predecessor, [admission carry-forward](../src/aai/fleet/capsule.py) requires a named original decision, matching evidence edition, authenticated preparation receipt, verified physical projection, and a compatible numerical implementation and runtime. It binds a distinct decision to the successor clock. A separate [platform check](../src/aai/fleet/requalification.py) can cover an explicitly authorized diagnosis member outside that set. Only the recorded platform field may differ within the runtime. An enrolled CPU host must restore the initial state and reproduce both exact probes under its own bound runtime. The controller verifies the returned receipt before publishing the new admission. These checks do not authorize a build substitution, new training, or a new interpretation of historical scores.

### Placement and decisions

The externally signed `lanes.json` contains exactly `namespace`, `code`, and `slots`. The delegated statement adds the run binding, purpose, clock, capacity evidence digest, and any applicable enrollment digest. Key slots by distinct identifiers such as `lane_a`. Each slot describes one disjoint partition of a measured concurrent trial. Use a new identifier and root on replacement. Retain active lanes until reconciliation. No worker width is assumed.

| Slot fields | Required evidence |
|---|---|
| `root`, `provider`, `boot`, `role`, `cpu`, `core`, `threads` | Mounted absolute path, `google`, observed boot digest, `cpu`, allowed CPU index, distinct physical core identity, one math thread |
| `protected`, `held`, `paid`, `until_ns`, `lease_ns` | Effective external stop, no hold, no charge, absolute host cutoff and renewal interval of at least one second |
| `runtime`, `members`, `stratum`, `releases` | Digest of the admission's runtime object, map from member to that same digest, qualified stratum or null, map from recovery member to immutable release identity |
| `memory`, `scratch`, `bandwidth` | Simultaneous partition limits in bytes, bytes, and bytes per second. An optional positive `chunk` limits sequential diagnostic progress to complete decisions per grant. |
| `envelopes` | Map by exact task profile with `trial` digest, required `memory`, `scratch`, `bandwidth`, and `worker` and `controller` maps. Each map gives positive `retained` and `temporary` byte bounds per grant. Worker bounds must fit the scratch partition. |
| `profiles` | Map of measured durations by task profile. Leave it empty before the first observations. |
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

### Independent decisions

The [review interface](../src/aai/fleet/review.py) exchanges files. The following manual steps apply only to external review. The independent reviewer alone controls the signing key. Keep it off both controller and workers. A release qualifies scientific inputs. A wave assigns specific work. A restored exercise uses separate authority. All three are signed over the exact bytes stored in `fleet/decisions/<digest>.json` with a sibling `.sig`. Retain the public key and every referenced decision, even after expiry.

Run the dispatcher under an explicit supervision limit. Read `fleet/pending.json` on the controller. An example pointer has the form `{"sequence":7,"request":"<digest>"}`. Supply the immutable `fleet/requests/<digest>.json` and corresponding evidence to the reviewer through the approved private channel. The request contains the clock, phase, complete cut, plan, code, qualified slots, proposed lane-to-key map, and any recovery scopes. The cut includes remaining positions, active reservations, costs, assessment, authenticated completion identities, eligible minimal positions, disturbances, and outstanding failures. The sequence and request digest prevent an older response from advancing a new cut. The database is authoritative if publication of the pointer is interrupted.

On the reviewer's separate system set `REQUEST` to that file and prepare `TERMS`. Select a nonempty subset of proposed pairs. The following schematic example shows one finite observation. Replace the bracketed strings with actual identities and integer fields from the controlled review. The relative sizes are illustrative. No field supplies a default budget.

```json
{
  "purpose": "wave", "approved": true, "units": "ns",
  "issued_ns": "<I>", "expires_ns": "<I + 90000000000>",
  "reserve_ns": 1000000000,
  "overheads": {
    "close": {
      "namespace": "production", "phase": "close", "pending": 1,
      "start_ns": "<C>", "end_ns": "<C + 1000000000>",
      "observed_ns": 1000000000, "slower_ppm": 1200000
    }
  },
  "bounded": {"keys": ["<key>"], "stop_ns": "<I + 60000000000>"},
  "wave": {
    "lane_a": {"key": "<key>", "work_ns": 60000000000,
               "stop": "<I + 60000000000>", "collection_ns": 10000000000}
  },
  "storage": {
    "controller": {"initial": "<bytes>", "protected": "<bytes>", "limit": "<bytes>"},
    "<boot>": {"initial": "<bytes>", "protected": "<bytes>", "limit": "<bytes>"}
  }
}
```

```bash
# Reviewer only, with the identical reviewed checkout
python -m aai.fleet.review prepare --request "$REQUEST" --terms "$TERMS" --response "$RESPONSE"
# Inspect the unsigned response, measurements and scope before signing
openssl pkeyutl -sign -rawin -inkey "$EXTERNAL_KEY" -in "$RESPONSE" -out "$SIG"
# Controller only, after receiving the two public response files privately
python -m aai.fleet.review deliver --private "$PRIVATE" --response "$RESPONSE" --signature "$SIG"
```

Delivery authenticates the bytes before installing the decision and publishing `fleet/responses/<request>.json` with `{"identity":"<decision digest>"}`. Repeating the same delivery is safe. The controller checks the signed statement against the original request, recomputes the permitted wave, and checks current authority again after each transfer. Only the wave's own reservations may be added to the priced cut. An active block keeps its original grant. A free compatible lane may receive a new independently approved wave alongside an active block on another boot. A reviewer's delay is charged on the original clock. A stable request stays open through its stated window even with zero active workers.

### Constraints shared by both procedures

An individually approved bounded wave permits one key per slot and per distinct profile. Include measured resources, durable close, and a justified finite reservation covering delivery, startup, work, verification, and shutdown. Require `stop = issued_ns + work_ns`, with every stop at or before `bounded.stop_ns` and that limit at or before expiry. Stagger separate collection windows so they do not overlap one another or existing collections. Allow a further close reserve before the host and study limits. A finite grant supplies no forecast. It cannot change a scientific position or authorize another trial of an accepted outcome.

The design has 1,342 N03 units and 5,522 physical assignments, including 31,680 isolated children in 4,290 batches with a common predecessor within each batch. N04 adds 88 assignments covering 208 process positions and 192 initial private audits. These **5,610 assignments** do not fix the number of grants or decisions. A standing N03 authorization can cover multiple grants. Chunking, interruptions, and lawful replacements can increase the number of grants. Recovery retains exclusive boots and bounded decisions. Measure actual review latency and distinguish overlap with computation from serial controller demand.

### Resource and duration evidence

1. **Qualify capacity.** Measure concurrent resource envelopes and durable shutdown on the approved placement within preparation authority. Include disjoint CPU and memory partitions. Start with empty duration maps. An unmeasured route requires a finite authorized service window. Leave duration-based estimates undefined until comparable observations exist. Retain each first lawful observation at its registered position.
2. **Estimate one phase.** For planning, omit `wave` and `bounded` and specify `horizon=diagnosis` or, after complete assessment, `horizon=recovery` in the terms. The former prices remaining diagnosis through its handoff. The latter covers the remaining recovery assignments. Both reserve close. Supply measured durations and applicable overheads. The capacity reader derives `remaining_ns` for expected, slower-host, and worst single-boot-loss schedules. To request a priced diagnostic wave, restore the exact proposed assignments and reprice the resulting reservations. Phase coverage cannot establish completion of Part A.
3. **Assess all remaining work.** Use `horizon=complete` only after the N03 assessment and with every remaining obligation priced. Use `python -m aai.fleet capacity --private "$PRIVATE" --input "$MEASUREMENTS"` for unsigned inspection. Supply the full response shape, including the cut and scope. For a planning snapshot without new grants, omit `wave` and `bounded`. Such a snapshot cannot be issued. An individually reviewed dispatch requires an exact wave. Missing evidence withholds a decision.
4. **Update the evidence.** Incorporate lawful observations in a newly signed configuration. Preserve the trial and physical partition of an active owner. Reprice an individually reviewed wave when its cut changes. Renew signed capacity for changed costs, qualifications, or placements. Recheck deadlines against time already consumed. A reference has one initial writer. A profile requires an eligible minimal observation of the same policy and stratum.

A duration observation in `profiles` records `namespace`, `boot`, `runtime`, `trial` (the trial digest), `profile`, `start_ns`, `end_ns`, `elapsed_ns`, `groups`, `bytes`, `peak_bytes`, and a conservative `slower_ppm` above 1,000,000. Partition elapsed time once in `ns` among `startup`, `transfer`, `live`, `cold`, `audit`, `journal`, and `verification`. Record `audits` and actual `a_applications` including replay verification where applicable. Keep this accounting separate from the scientific service clocks. For unlike segments of a route use `{"segments":{"<digest of ordered group list>":<observation>}}`. Include exact `positions` for isolated children and partial paths. Keep predecessor depths distinct. Never prorate a short batch, transfer, or clean block to a different workload.

Each overhead uses the close example's fields. `pending` is a remaining count. Zero requires `completed` with the phase and its completion time `at`. The planning model charges one approval response per future grant. For standing diagnosis, distinguish that assumption from observed policy renewals and actual claim costs. Use actual receipt delays, including review and coordination. The close measurement sets `reserve_ns` and must cover the activation reserve. Both require observations. Other pending entries may instead supply an approved, enforceable upper bound with a `bound` evidence digest and positive `limit_ns` equal to the charged `observed_ns`. A bound is a spending limit, never evidence of completion or an observed rate. Keep a phase blocked without an enforceable limit or relevant measurement.

| Overhead | First source of evidence |
|---|---|
| Preparation and qualification | Elapsed staging, member admission, host trials, and preflight within preparation authority |
| Assessment | Actual reduction of the complete N03 register before recovery release |
| Sizing and reference | Registered sizing passes and the first authorized reference writer, charging shared work only once |
| Protection | Verified copy and readback costs or an independently enforced finite custody window |
| Independent | Separate media, restoration, qualification, M1 diagnostic execution, R08/1 and comparison under detached limits |
| Reduction | Final controlled reduction with a finite supervision cutoff, including verification and durable export |

| Decision context | Interpretation |
|---|---|
| Planning without a new wave or outstanding exclusive reservation | Compatible spare capacity can yield a numerical estimate. An empty wave cannot issue work. |
| Priced proposal containing N04 | Pricing fixes the proposed boot before simulating loss. Removing that boot leaves the assignment unresolved, even with an idle compatible host. Neither the recovery horizon nor the complete horizon passes the required three scenarios. |
| Separately signed bounded proposal | The exact keys, lanes, profiles, and stops may qualify for issue. Both `fit` and `remaining_ns` must remain absent or null. No subsequent assignment inherits approval. |

All 88 recovery assignments are exclusive, including detailed profiles and untimed comparisons. Consequently **every N04 issue needs a bounded decision** under the current loss rule. A finite planning result cannot authorize the next assignment.

The [scheduler](../src/aai/fleet/budget.py) serializes controller operations, allows overlap with worker computation, and bills every additional segment. It reports limiting work, pending routes, controller demand, and known work lost on a boot. Removing a boot removes all its partitions. An interrupted diagnostic segment may continue only after fencing and authentication. Loss of a reserved timing boot leaves disposition unknown. This also applies to a proposed timing reservation in a priced wave. If that loss prevents a complete forecast, only a separately authorized finite observation can proceed within its own scope. Neither an unmeasured scenario nor a failed placement search proves infeasibility. A known missing required outcome prevents complete coverage. A qualifying disturbance may permit a separately authorized whole-block replacement under the identical release. Loss of contact, intrinsic failure, or missing closure alone cannot do so.

The [operation counts](EXECUTION.md#minimum-work) separate event applications from live identity checks. Before estimating time, obtain compatible observations for isolated batches with and without successors, different predecessor depths, and both recovery history sizes. Charge cold references, audits, exclusive occupancy, transfers, review, reduction, protection, and independent restoration. If the measured plan exceeds the available time, pause before further affected measurements and seek a prospective, dated decision.

### Physical storage

Use `python -m aai.fleet storage --private "$ROOT"` locally on each quiescent root. For several roots sharing a volume use `aai.fleet.storage.inventory` with a label-to-path mapping in one call. The count uses allocated 512-byte blocks, including directories, and counts each device and inode once. Keep disjoint roots for separate boots. Record initial, overlapping, and retained snapshots. Reserve retained space for every file that can persist after successful publication. Under the conservative wave accounting rule, interrupted or excluded grants retain their temporary charge. Include partial transfers and installation debris, journals, historical score operands, access and message records, decisions, checkpoints, and protected copies. Never probe a timing host inside its reservation.

For [standing diagnostic reservations](../src/aai/fleet/physical.py), record initial allocations, outside occupancy, and protected space per volume. Sample the controller outside the write transaction. Within one issue wave, account for subsequent SQLite and sidecar growth and check current free blocks. Use authenticated worker inventories tied to boot, runtime, and code. Charge outstanding and ambiguous writes against the observed allocation. A durable capture ends the corresponding worker and staging reservation while the retained bytes remain in the measured inventory. Settlement reconciles missing entries after an interruption. Leave room for atomic writes, filesystem metadata, and external snapshots. No automatic reclamation occurs. Only an independently verified disposable copy with no outstanding use may be removed.

At the transition to bounded recovery, a signed inventory can replace the cumulative nominal diagnosis charges once the assessment is complete and all attempts have drained. Bind the settlement to the assessment, the exact nominal totals, and the measured allocation and free space on every affected volume. Carry forward all later charges. An inactive volume supplies no capacity to another host. Missing volumes, changes to settled totals, or subsequent writes on an inactive volume invalidate the balance.

### Dispatch, inspection, and closure

Choose `UNTIL_NS` strictly before the earliest applicable authorization or protection limit less the shutdown reserve. The dispatcher ends its wait early by the smaller of one reserve and a quarter of its remaining session. Allow enough time for every collection to finish before that boundary. The outer Linux supervisor enforces the explicit stop and allows time for durable shutdown. Set earlier `--until-ns` limits for staging, enrollment, import, assessment, recovery, retirement, and reduction when those operations have narrower budgets. Respect the applicable preparation cutoff. A supervision restart preserves the original study clock and all existing grant deadlines.

```bash
python -m aai.fleet dispatch "${real[@]}" --until-ns "$UNTIL_NS"
# Separate controller session
python -m aai.fleet status "${real[@]}"
python -m aai.fleet pause "${real[@]}"
# After the dispatcher exits or after controller interruption
python -m aai.fleet recover "${real[@]}"
python -m aai.fleet status "${real[@]}"
```

The controller matches ready work to certified partitions. It favors scarce routes, waiting work, long paths, and resident members. A single writer prepares the first reference per schedule. Complete parent, successor, and terminal evidence precedes isolated children. State-bearing units continue only from authenticated group boundaries. An expired generation cannot supersede a later result. The application stores attempts, transfer and readback costs, wait reasons, and exclusions in `fleet/control.sqlite`. Summed attempt durations can overlap. Use the original elapsed clock for budget accounting.

For serial occupancy, sum `elapsed_ns` in `controller` events. These record synchronous dispatch steps, accumulating scans until a ledger change. The nested `collection_ns` includes reconciliation and retries. Reader loads, transfers, and readbacks have separate event details for diagnosis. Exclude overlapping intervals from additive totals. Record supervision, time outside the dispatch loop, and any unflushed tail separately. Approval latency includes waiting that may overlap service. Compare approved slots in each wave with distinct delivered tokens by approval sequence, using `delivered`, `recovered grant`, or matching authenticated receipts. An issued reservation alone cannot prove delivery. Keep unresolved deliveries separate.

When `status` shows a pending review, check its sequence, remaining window, and elapsed wait. The dispatcher watches local responses and notices, with backoff capped at five seconds. Missing or expired authority prevents new grants. Invalid evidence requires correction. Inspect `wait`, `handoffs`, `withheld`, and `latest`. At the explicit wait deadline, resume supervision within the original limits or preserve unresolved work. See the [failure states and recovery procedure](PUBLICATION.md) before intervening.

Pause fences grants while allowing heartbeats and publication. Keep the dispatcher running through drain. After an interruption repeat recovery while live owners remain. Check the original database and receipts before resuming. A failed gate preserves the affected scope in status, events, or the private withholding ledger. Resolve the cause and obtain current authority. An unresolved obligation or intrinsic exclusion stops further automatic recovery grants even when other comparisons in that block remain valid. Preserve the reason, supported comparisons, and effect on coverage. Restart cannot clear the stop. Never retry an intrinsic failure as an infrastructure interruption. The [recovery protocol](RECOVERY.md) allows up to two whole-block replacements for a qualifying disturbance under identical conditions. An unclosed block remains excluded.

A worker's internal closure commits local scientific evidence. The external receipt must reach its final name within the reservation. Recovery uses the signed worker time and the later of the file modification and identity change times on the published inode. A timely receipt survives a lost notice. An absent, late, or fenced receipt cannot authorize a timing. This check depends on coherent POSIX publication metadata and synchronized clocks across the participating machines. A placement must demonstrate those properties before measurements.

The controller can verify a proposal while publication is pending. A signed disposition in the same SQLite transaction as the final assignment state identifies the generation, token, reservation, block, and exact policy attempts. Only committed current-generation outcomes enter the primary reduction. Preserve the controller database with the primary records for independent readback. A failed policy can leave valid comparisons between other policies in the same undisturbed block.

```bash
# Once paused, if further work is authorized
python -m aai.fleet resume "${real[@]}"
python -m aai.fleet dispatch "${real[@]}" --until-ns "$UNTIL_NS"
# After all diagnostic obligations pass, request a drain if still running.
python -m aai.fleet pause "${real[@]}"
# If dispatch has already exited, reconcile under the same authority.
python -m aai.fleet recover "${real[@]}"
python -m aai.fleet status "${real[@]}"
# Proceed only when paused, with no live assignments or pending handoffs.
python -m aai.fleet assess "${real[@]}"
```

The assessment performs the full private reduction and binds the raw controls and historical tables. N04 requires the complete diagnostic population, all 50 admissions, 1,342 verified units, no withholding, and the applicable release.

The final assessment has a separate reader allocation. Allow time for reading, reduction, reconciliation, and signature before any reader expires. A transient transport interruption preserves the failed member for serial review. The reader can open a fresh session for another member. Consecutive outages retire that reader for the pass. Before serial review, recheck the immutable ledger and placement. Require the exact admission for every recovered member. Report the failed sessions and fallback costs alongside the final coverage.

During recovery review the controller may reuse immutable comparison digests after authenticating each reference chain and descriptor. Reference transfer is limited to assignments requiring policy audits. These optimizations leave independent chronological answers, measured service, replay, and audit obligations unchanged.

Follow [controlled recovery](REPRODUCTION.md#controlled-recovery-after-authorization) for preparation, preflight, host import, primary release, matched dispatch, and inspection. The [physical exercise](REPRODUCTION.md#independent-physical-recovery) requires separately protected media, an unavailable primary, independent authorization, and fresh qualification. Keep those observations separate.

```bash
# After the final pause and drain, once per lane
python -m aai.fleet retire "${real[@]}" --lane "$NAME"
# Complete reduction, protection, and independent work within their authorized windows
python -m aai.fleet reduce "${real[@]}" --output "$PRIVATE/review/final-tables"
python -m aai.fleet close "${real[@]}"
python -m aai.fleet status "${real[@]}"
```

Confirm each worker has exited. Verify the protected copy, independent disposition, final costs, and external shutdown separately. Closing the journal does not shut down provider resources. Preserve private editions. Publication requires explicit review of a coherent set of N01–N04 inputs, summaries, manifests, claims, and limitations. Preserve the reviewer’s decision for external review or the investigator’s decision for single-operator execution. Identify the applicable procedure on the released edition.
