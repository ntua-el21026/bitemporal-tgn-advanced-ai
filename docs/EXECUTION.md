# Experimental execution and reproducibility

[Protocol](PROTOCOL.md) · [Study design](../design/README.md) · [Notebook deliverables](NOTEBOOKS.md)

Apply the [storage policy](STORAGE_POLICY.md) to all new runs.
Use the [offline workspace](COURSE_WORKSPACE.md) for isolated reconstruction.
Keep deployed release identities, scientific gates and live volumes intact.
Earlier examples of local files refer to the execution host's native storage.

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

### Prospective amendment to study oversight

On December 27, 2026, before the first diagnostic or recovery observation, the investigator adopted an optional single-operator procedure for Part A. An explicit activation selects `single-operator-v1` for one run and fixes its decision policy. External review remains available under its original terms. Where external review is required, the absence of a reviewer prevents new grants. Neither a rejected signature nor an expired decision permits a change of procedure.

Under the single-operator procedure, one investigator sets the limits, supervises execution, and documents custody. A separate process on the controller checks proposed assignments against those limits. The operator retains responsibility for activation, the detached recovery decisions, and explicit review of claims, limitations, and evidence before publication. This arrangement removes the assurance of an independent human witness. The computational references and audits retain their original scope. A claim of storage isolation still requires evidence of disconnection and restoration on separate media. Distinct virtual volumes alone cannot establish separate underlying hardware.

AAI-A-1.0 and the temporal semantics inherited from Part A v1.3 remain unchanged. The same questions, populations, seeds, delay mappings, schedules, controls, estimands, numerical comparisons, eligibility rules, missingness treatment, and recovery exercise apply. Automation may affect queueing, placement, and realized coverage. Record these effects and decision latency on the original clock. Keep all scheduling and approval activity off the exclusive timing hosts.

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

The original Part A design assigns **120 elapsed hours** to the study. A prospective operational amendment dated December 27, 2026, retains that instant as a reporting milestone. The start remains the first study-specific preparation of the released inputs. Staging, waiting, outages, calibration, acquisition, verification, retries, reductions, protection, and physical recovery all contribute to the elapsed duration. The milestone report counts completed task IDs from their recorded dispositions and lists unfinished work. Report the full duration and the excess over 120 hours at closure. Development and editorial effort remain separate.

The amendment changes the operating window only. Original decisions retain their own expiry times. Continuation requires a successor authorization under the [operating guide](FLEET.md#activation-and-inputs), effective protection, and actual funding. The separate course cutoff remains January 11, 2027, at 00:00 in Athens. The scientific register, including the original budget entry, remains immutable.

| Stage | Planning units | Principal scheduling constraint |
|---|---:|---|
| N03 | 1,342 | Keep chronological state within a trajectory. Release independent assignments and child requests as soon as their parents are available. |
| N04 | 208 | Reserve the entire host for each clean matched block. Isolate profiles and untimed diagnostic work. |
| Combined | 1,550 | Units differ in cost. Calibration, reference construction, audits, failed attempts, and recovery also consume time. |

Estimate wall time from measured compatible workers, route-specific rates, the longest dependency chain, exclusive reservations, and observed data movement. Include a slower-host scenario and loss of a worker. Charge startup and memory pressure at the planned concurrency. Reprice after the first real observations and at a material change in throughput or resources. Do not book theoretical speedups or treat worker count as throughput.

If the remaining measured work exceeds the time left, pause affected measurements, remove duplicated work and improve placement without altering scientific inputs. If the study still cannot finish, preserve completed evidence and publish the shortfall. Any reduction in scientific scope requires a prospective, dated amendment with its effect on estimands and coverage. Selecting faster or more favorable outcomes retrospectively would change the population.

### Minimum work

The [design inventory](../src/aai/fleet/graph.py) calculates lower bounds for successful completion. Consider the 4,290 isolated CollegeMsg batches. For one batch $B$, let $r$ be its last group index, $p$ its original predecessor (zero when absent), and $h$ its original successor if present. Group indices start at zero. With distinct integer group ticks, at least $j$ events precede group $j$. Under maximum delay $d$, at least $v(j)=\max(0,j-d)$ are available. At least $w(j)=\max(0,j-p-d)$ additional applications are required from the original predecessor.

| Contribution per batch | Minimum event applications |
|---|---:|
| Canonical pre- and post-ingestion owners | $2r+3v(r)+v(p)$ |
| Chronological successor check | $v(h)$ |
| Live and twin insertions | $2\sum_{j\in B}w(j)$ |
| Independent continuations from the original parent | $2\lvert B\rvert w(h)$ |

Both successor terms vanish when there is no successor. The ten zero-delay trajectories require at least 21,033,940 applications. The 50 trajectories at each positive depth require 101,760,400 at 67 ticks and 90,335,700 at 306 ticks. The total is **213,130,040** for the execution rule that releases owners after each original batch, even with perfect reuse within the batch. Reading an expected successor once per batch still requires checking the actual continuation of every child.

For policy A, a schedule of $G$ groups requires at least $(G-1)(G-2)/2$ applications per traversal. Five minimal repetitions, one profile, and six corresponding audits across eight schedules require at least **42,855,900**. With the original batch boundary, these two components alone require 255,985,940 applications, or about **592.56 per second across the fleet** if all 432,000 seconds were available for them. This omits other policies, other diagnostic work, scoring, transfers, and waiting.

Live integrity checks impose a separate cost. Let $Q$ count offered queries. Each check visits the warm history, with 50,859 entries for M1 and 349,986 for M2. Each service group requires five checks plus two per query. During an audit, detachment checks source identity before and after each fork and checks the child. At ingress these checks also establish the prepared identity. At scoring the child is checked again after prediction, and the outer check verifies the original owner. This adds six checks per group. The audit scorer and original owner still undergo separate post-score checks. Each new mutable state requires a fresh inspection.

| Work across all schedules | Checks per schedule | Minimum checks | Warm entry visits |
|---|---|---:|---:|
| 160 minimal measurements | $20(5G+2Q)$ | 879,240 | 106,977,560,940 |
| 32 profiles | $4(5G+2Q)$ | 175,848 | 21,395,512,188 |
| 192 detached audits | $24(11G+2Q)$ | 1,950,768 | 235,651,916,952 |
| Total | | **3,005,856** | **364,024,990,080** |

Visits count logical inspections, separate from event applications and disk reads. The table excludes initialization, cold references, untimed comparisons, and replacements. Audits consume study time outside the policy service interval. These bounds supply neither a timing estimate nor a feasibility decision.

## 4. Parallel execution and reuse

The [resident execution model](PARALLEL_PLACEMENT.md) permits a separate development calculation. Apply the same bound to the ordered union of adjacent batches within one physical predecessor interval. The canonical and successor CA terms apply once per resident package. The live, twin, and independent continuation terms still apply to every child. In all three rows, 31,680 child positions contain 45,980 offered queries, and 15,620 positions have a real original successor.

| Maximum original batches per package | Packages | Largest query count | Minimum isolated applications |
|---:|---:|---:|---:|
| 1 | 4,290 | 64 | 213,130,040 |
| 2 | 2,310 | 98 | 163,490,790 |
| 4 | 1,210 | 114 | 134,221,110 |

These are full-design counts before subtracting committed or active work. A smaller lower bound does not establish a saving of that size. Earlier detachments, incompatible prefixes, restarts, and early returns can require further applications. The original decision procedure below continues to count the registered assignments.

The [placement algorithm](../src/aai/fleet/graph.py) first matches distinct ready profiles to compatible slots. Each recovery boot contributes at most one slot. Assignments awaiting the same initial reference compete for a single writer. Among compatible choices, the scheduler considers scarcity, waiting time, critical paths, and predictor locality. A second matching pass can move selected tasks to other eligible slots while retaining every selected profile. It fills the remaining capacity for priced work. The external reviewer or the authorized policy process selects exact keys and lanes under the [applicable decision rules](FLEET.md#constraints-shared-by-both-procedures).

If every original isolated batch requires its own bounded assignment, the last interval of each delayed regime alone requires at least **475 waves**. Its 146 child groups form 19 batches per trajectory. The 25 trajectories share the same profile at this depth, and a bounded wave can include that profile only once. Other profiles can run alongside it. For $w$ compatible positions per wave, the 4,290 isolated batches require at least $\max(475, \lceil 4290/w \rceil)$ waves, including at least 537 at width eight. This bound counts waves under either oversight procedure. Approval delays, parent dependencies, and separate collection windows can further limit throughput. Priced diagnosis can place multiple instances of one profile together.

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

The public release contains definitions, study parameters, aggregate eligibility, and calendar positions. A measurement release should identify the oversight procedure, implementation, model and data versions, environment, commands, observed coverage, and access conditions. Under the single-operator procedure, record the investigator’s explicit approval of the final manifests, claims, and limitations before release. A valid reduction alone conveys no permission to publish. Each figure must trace back to its numerical table and the underlying measurement record.

Keep restricted input rows, features, weights, model states, individual prediction records, runtime inventories, and access details in controlled storage. Review compact outputs for distribution rights and privacy before release. State whether a reader can inspect a result, regenerate a figure, restore a predictor, or repeat the experiment. Those are different levels of reproducibility.

## Diagnostic worker and evidence ownership

The [reproduction guide](REPRODUCTION.md) separates planning, controlled admission, named execution, reduction and offline reporting. The [scientific register](../results/n03/plan.csv) is independent of host, attempt, audit and report identity. The course cohort designates 50 predictors. Designation preserves an obligation even if no local files can satisfy it.

- [Retrieval](../src/aai/retrieval.py) resolves only required references. [Admission](../src/aai/admission.py) checks accepted producer stages and parents, authenticates the bytes used for restoration, verifies live state and random generators, tests detached scoring and continuation, checks the numerical path, and reads the ordered P-core predictions. Weight and snapshot decoding uses the restricted tensor loader. A generated decision carries its own namespace. A decision cannot be promoted by editing the record.
- [Assignment](../src/aai/assignment.py) binds original actor strings and physical rows before request filtering. The [worker](../src/aai/worker.py) keeps a private live owner and untouched twin. The [acquisition path](../src/aai/acquire.py) scores temporary copies at pre-ingestion, advances the actual queue, compares continuations and scores the ordinary post-ingestion group. The three canonical arms have independent owners rooted at the admitted warm state. On isolated requests, each phase and arm compares its ordered effective history up to the first difference. The [prefix reader](../src/aai/prefixes.py) checks the live owner and restores the longest retained compatible history or the initial state. Earlier insertions can change even the effective hindsight input. The original successor uses a separate owner. The original midpoint indices are 2194, 13031 and 5726 in CollegeMsg, MOOC and Wikipedia. The dense midpoint follows from its own time-eligible frame. Midpoints include current-tick observations on private copies. The terminal witness stops after the answer.
- The [journal](../src/aai/journal.py) uses one writer per trajectory or child, a separate attempt ledger and authenticated atomic group files. A boundary includes ordered operands, prior pin, state, pending work, cursor, access counts, random state and work through capture. The attempt ledger also spans publication and failed attempts. An interrupted writer can leave an uncommitted temporary file. Only a complete authenticated boundary enters a chain. A new process opens a periodic restart and checks each intervening answer against its signed record on the same numerical path. Child requests are independent once their authentic parent has passed readback. The parent and its next answer remain unchanged.
- The trusted owner controls the private key for each namespace. A keyed digest detects substitution by a file supplier without that key. It does not defend against an operator with arbitrary execution as the owner. Preserve the journal and authority separately from untrusted inputs. The [controller](FLEET.md) coordinates private POSIX exports with one local transaction journal. It validates transferred scientific records before accepting an assignment. The capacity assessment requires observations from eligible placements.
- [Sealed readback](../src/aai/sealed.py) supplies immutable physical projections for the original signed decisions without restoring Torch. [Reduction](../src/aai/publication.py) reconstructs the cursor, effective histories, layouts, support, activity and lawful heuristic inputs. It rechecks every arm against [the observation rules](../src/aai/outcomes.py) before releasing tables or [statistical inputs](../src/aai/statistics.py). It authenticates parents again in a new reduction. The historical reader retains private operands at common chronological requests during the existing score readback. Each applicable no-delay response must match these operands through the final common group. The offline notebook reads only the resulting reviewed edition. A separate table preserves verified fragments for bounds and censored descriptions. The reader reconstructs the statistical grids from aggregate operands without a new predictor run or additional bootstrap draws.
- The recovery study requires separately qualified designated members, the appropriate diagnostic evidence, verified controls, and [separate finite authorization](FLEET.md#resource-and-duration-evidence) for each exclusive wave. A grant authorizes only its stated work. A course-wide feasibility claim requires compatible duration evidence for every remaining obligation. The course-specific decisions have no effect on the unresolved original N02-14 seal. No production recovery input is released by this edition.

### Continuation, immutable data and cost

Each untimed original request remains independently addressable. The [delta codec](../src/aai/deltas.py) keeps one authenticated initial observation per admission, derives layouts from the bound physical projection, and stores the exact incorporation order, delays, score words, read and write counts, and changed state words. Readback reconstructs all four arms in both phases. Within an immutable frame, an event ID fixes its endpoints and features. Midpoint and terminal controls are always cold. The simple independent replay is available only in the development namespace.

For original and dense schedules, each [continuous trajectory](../src/aai/canonical.py) maintains separate owners for each phase and canonical arm. Pre-CP uses the preceding decision's incorporated history. A late event enters CP and CA in chronological order and changes the effective availability of the corresponding hindsight row in CH. Each arm retains its current state and up to two earlier states, one for the stable prefix and one for the next change when gaps overlap. The calendar guides where to retain a state. Reuse requires an exact match of the ordered inputs, including times, endpoints and feature words, and verification of the live state, random generators and access counters. If the first affected position has no retained state, replay starts at the longest verified earlier prefix or the admitted initial state. A failed integrity check stops the attempt.

The same algorithm applies to generated cases and eligible trained cases under a matching execution identity. One partial trajectory may remain in memory per admitted member. Each continuation authenticates all inherited groups and verifies the exact predecessor before using those owners. The arriving trajectory still undergoes periodic restart and all intervening successor checks, with a separate CA owner for that audit. A new process reconstructs the canonical paths. No answer is reused across decisions, and a resident state confers no authority to continue a different implementation.

At positions 0, 8, 16 and so on, the [restart codec](../src/aai/restart.py) records mutable temporal stores and RNG. It obtains weights and warm events from the same signed member. It reconstructs the suffix from the exact processed order, with pending IDs and arrival cursor retained separately. A restart needs at most seven subsequent decisions. It checks both the arriving and canonical histories, score words, access identities, cumulative owners and twin continuation at every step. An isolated request takes its own delta against the last earlier original group, or the initial observation if none exists. The child never advances the parent. A terminal parent receives no additional transition.

A cold incorporation check orders events by their first lawful original or dense decision, then by the arrival rule. The post-observation midpoint includes any coincident decision first. Events deferred at that decision precede later arrivals. Sorting all rows solely by raw availability can reverse the order. The independent physical and chronological histories still use event time and ID.

The [attempt reader](../src/aai/progress.py) reconciles producing attempts and committed groups, including loss of an acknowledgment. If admission is unavailable, physical files and authenticated attempts still document progress, without conferring eligibility. A valid partial control or one-factor trajectory offers its remaining suffix. A non-prefix, changed dependency, missing claimed commit or failed attempt remains withheld. A failed child blocks that position alone. The [frontier](../src/aai/publication.py) accepts a resident worker, selected keys and batch limits. It inspects only their prerequisite graph. A worker can consume successive units for the same verified immutable member within one compatible session. Reopen the session on changes to code, inputs or runtime.

The journal bounds replay depth and avoids repeated warm histories in physical records. An ordinary isolated batch contains up to eight requests. A bounded package may group up to four such batches within one predecessor interval. The execution and verification processes each open their own snapshot. The package binds the admitted member, runtime, code, assignment generations, limits, and parent pins. The reader shares the authenticated predecessor only across the specified positions and accepts each position once within that snapshot.

When opening a predecessor requires multiple replay steps, the worker gives the original calendar a separate canonical owner for checking each intervening successor. That owner is released before evaluating the first child. Every child receives an independent arriving state and twin. Every nonterminal child still requires its own transition and score check against the authentic original successor. A terminal child has no successor to score.

The live witness checks every ordered field. The Python cache reuses the two clock maxima only after the entire typed prefix matches, including the feature words. It extends those maxima over the live suffix, checks them against the live index, and hashes the complete history. A mismatch requires direct encoding. The [optional CPU scanner](PARALLEL_PLACEMENT.md#exact-cpu-traversal) derives both maxima from the current rows on every pass. The N04 chronological oracle operates outside the reuse session and retains its separate reconstruction. It does not bound processing time per decision. Large mutable banks, individual live consistency checks over full histories and indexes, independent cold work, expanded per-group evidence, signature checks and repeated restoration for isolated children remain material costs. Event updates collect local access evidence, with full certification at observation and restart boundaries. Size for simultaneous private owners, transient snapshots and expanded readback. A development storage comparison cannot establish end-to-end feasibility.

### Recovery ownership

A [recovery preparation](../src/aai/recovery/inputs.py) consumes the separately admitted member, including W, the selected checkpoint, transforms, evaluation receipts and numerical class. Preparation materializes one signed ready state and the physical projection needed to check the complete horizon. Fresh slots install the same authenticated state without rereading the entire prediction ledger. The [release reader](../src/aai/recovery/gates.py) checks schedule nesting, sizing and enrollment separately from the feasibility and release decision. A complete raw diagnostic reduction and the relevant no-delay and tie controls bind that decision. An authenticated projection supports offline verification after the experiment closes.

The [host interface](../src/aai/recovery/host.py) uses a boot-specific Linux lock in `/run/lock`. Independent private roots on one participating host must share this lock namespace, PID visibility and the same view of the host. Drain transfers, monitoring, other jobs and idle publishers before taking the exclusive reservation. Cooperating clients take the shared side outside the reservation. A failed acquisition blocks work. The worker inherits the reservation across all four launches and checks its ticket, CPU affinity, host context and runtime. Requalify after a change of boot, placement, numerical class, storage or lock identity. New qualifications receive new identities. Previous releases remain independently readable.

The idle probe samples the same resource counters twice, 100 ms apart, before a block. It uses no timing outcomes. The block adds the two calibrated sentinels. Both checks reject observed foreign CPU ticks, swapping, throttling or steal activity. On a dedicated non-root cgroup v2 with a host-wide counter, the change in CPU time outside that group also captures work by processes that have already exited. The wider observation of the participating group makes the difference conservative. Shared cgroups, limited process visibility, counter granularity, work entirely between samples in the same group, and activity outside the guest limit detection. Independent placement and host isolation remain prerequisites. Development retains raw health evidence separately from its injected neutral conditions.

The [release](../src/aai/recovery/gates.py) pins a qualified host and the scientific scope. The release itself grants no execution time. Each block cites a separately authorized [wave](FLEET.md#constraints-shared-by-both-procedures) with a finite reservation and separate collection interval. Each child inherits the same decision. Runtime checks reopen the original release at its issue time. The controller checks placement and remaining authority again at delivery. The earlier of the assigned stop, host limit, and study limit applies, with measured close time reserved. A watchdog requests termination of the process group on expiry. An interrupted or late comparison cannot become eligible.

The [publication procedure](PUBLICATION.md) distinguishes a local closure, an authenticated receipt, and a committed scientific disposition. An on-time receipt can be reconciled after its issue window. A late receipt cannot acquire a new timestamp through notice delivery. The external Linux supervisor requires process groups, PID file descriptors, comparable clocks, durable coherent storage, and bounded failure detection. Termination requests cannot guarantee immediate exit from uninterruptible kernel I/O. Fence affected volumes and owners until the storage state is independently established.

[Attempt records](../src/aai/recovery/commands.py) use distinct signed names for the block, ticket, launch, measured answers, audit and closure. A missing closure keeps the comparison withheld. The reader reconciles signed disposition records with physical attempts in both directions. If records disappear, retain the established counts and reasons separately from current verification. A surviving count cannot restore a lost timing. An intrinsically failed attempt cannot trigger a replacement. Reports retain replaced attempts and exclude disturbed observations. The initial sizing pass and simulated checkpoints never use the N03 storage representation.

The [physical recovery interface](../src/aai/recovery/independent.py) binds the two preselected workloads and original device identities before transfer. The independent custodian or, under the single-operator procedure, the investigator must document the restored media and disconnection of the primary. The reader checks device visibility and restored paths, authenticates the manifest, requires a fresh host decision and compares the new diagnosis and all four policy outcomes with their original scientific operands. New observations stay in a separate branch of the private journal. Unidentified disks, changed source identities and missing dependencies preclude a recovery claim.


### Recovery evidence storage

The [group journal](../src/aai/recovery/chunks.py) writes a lossless compressed record for each completed group. A chain binds order and contents to a signed count and final digest. Measured execution and independent verification have separate streams. Readback checks each link, including interior event applications. The policy still serves complete requests within its timed boundary. The journal's byte count and elapsed time describe evidence capture. They do not enlarge the two-slot checkpoint pool or add a second copy of an interval already counted in service. Full replay starts from ready S0 at each group. Sizing retains no unused event trace.
