# Exact recovery and measurement

[Research protocol](PROTOCOL.md) · [Registered schedules and order](../design/recovery.csv) · [Execution requirements](EXECUTION.md)

## 1. Scientific contract

RQ4 compares four policies that must return a chronological answer at every required decision. The reference starts from the same warm state and processes every event in the available history $A_r$ in canonical order. At service time, all available and historically admissible events must have entered the state. Preserve the request's original decision tick even if computation finishes later.

Match the predictor, initial state, physical stream, availability assignments, evaluation cutoff, candidate IDs, ordering, chunks, mask, precision, and random state. Require one durable answer per offered query. A policy that skips queries or produces an incorrect answer remains in the outcome record and loses eligibility for exact-policy cost comparisons.

## 2. Workload

Use TGN on CollegeMsg and JODIE on MOOC with training seed 27611, arrival seed 7611, and node-correlated delay. Both routes use CPU replay. Cross lower and higher intensity with nominal spacing $4d$ and $d$. These choices define eight schedules. Each has four policies and five independent process repetitions. The repeated measurements quantify system variability for one fixed predictor and arrival mapping per case.

End the physical input at the complete test group containing event 2,048. For both streams that group ends exactly at event 2,048. Let $T$ be its tick. For each group at tick $t$, assign the integer bucket

$$
j=\left\lfloor\frac{4(T-t)}{bd}\right\rfloor,\qquad b\in\{16,4\}.
$$

Within each occupied bucket retain the latest group, then process retained groups in chronological order. Preserve every intervening interaction. Check nesting, terminal identity, and common-cut inputs. Record empty buckets and actual gaps. Since $d$ changes with intensity, the two intensities need not have the same questions.

| ID | Model and stream | Intensity | Spacing | Groups | Offered queries |
|---|---|---|---|---:|---:|
| R01 | TGN · CollegeMsg | Lower | 4d | 1,236 | 1,245 |
| R02 | TGN · CollegeMsg | Lower | d | 1,706 | 1,715 |
| R03 | TGN · CollegeMsg | Higher | 4d | 643 | 645 |
| R04 | TGN · CollegeMsg | Higher | d | 1,202 | 1,205 |
| R05 | JODIE · MOOC | Lower | 4d | 275 | 307 |
| R06 | JODIE · MOOC | Lower | d | 852 | 973 |
| R07 | JODIE · MOOC | Higher | 4d | 62 | 66 |
| R08 | JODIE · MOOC | Higher | d | 244 | 275 |

Each row describes one schedule before policy and repetition expansion. The schedules share events. The sum of 6,431 offered queries across schedules includes repeated requests. The diagnostic calendar in N03 is a different design.

## 3. Policies

| Label | Policy | Required operations |
|---|---|---|
| A | Full replay | At each request group restore the private initial state and apply the entire lawful canonical suffix. No training or validation replay occurs inside this baseline. |
| B | Checkpoint and suffix replay | Admit eligible events immediately. At a retroactive insertion invalidate incompatible snapshots, restore the longest valid retained prefix or the initial state, and replay the missing suffix. |
| C | Query-time repair | Keep the last canonical state and pending IDs. At a request append the sorted delta if the committed prefix survives. Otherwise restore the initial state and replay the union. |
| D | Bounded buffer | Buffer up to 32 events with a one-second expiry. Flush before overflow, at expiry, and before scoring. A change to committed history requires exact reconstruction from the initial state. |

Policy B takes a checkpoint at the completion of an admission batch crossing a multiple of 1,024 distinct admissions. Repeated applications do not advance the stride. Respect a score boundary that splits an availability batch. Inspect actual ordered IDs, effective features, clocks, and state. A matching length and last event cannot certify a prefix. Invalidation starts at the first discrepancy. Retain at most two entries with first-in, first-out eviction.

### What the checkpoint comparison can identify

At least one terminal target is excluded by $t<T$. Even if every earlier event has arrived, no more than 2,047 events qualify before the last answer. For stride 1,024 the number of creation opportunities is therefore bounded by $\lfloor 2047/1024\rfloor=1$. The actual number also depends on delay. An accepted entry can be restored repeatedly, invalidated once, or remain unused. An oversized entry cannot be retained. Without a competing insertion there is no opportunity to evict a retained entry. The second slot and FIFO discipline are part of the specified policy, but this experiment cannot estimate their benefit.

Before comparative timing, size the representation on the higher-intensity, spacing-$d$ stream for each route. Use an untimed pass over the baseline and the sizing strides of 64, 128, and 256 admissions. Let $D_{\mathrm{bytes}}$ be the maximum size of one complete encoded entry, including decoding dependencies. Fix the two-slot pool at $2D_{\mathrm{bytes}}$. Check each recorded entry against the pool on every selected schedule, independently of the oversize counter. An entry larger than the sizing maximum can still fit the fixed pool. The three sizing strides do not enter the policy comparison. Short-stride examples exercise eviction separately and supply no empirical comparison. Reserve separate temporary space for construction. Record oversized attempts without retaining the entry, actual peak occupancy, evictions, invalidations, and marginal and total bytes.

Policy D expires the oldest buffered event before an arrival at the same tick. Flush the pending batch in canonical order before admitting a new event into a full buffer. Express expiry in the original integer scale. Logical waiting never induces an artificial wall-clock sleep. In all four policies the terminal boundary is immediately after the final score, with no trailing cleanup counted as recovery.

## 4. Correctness criteria

For every request, independently reconstruct the available history and compare live state before a round trip can rebuild a defective index. Check model-specific fields, queues, insertion ordinals, clocks, reads, random generators, and candidate-level scores and ties. Distinguish the canonical model state from policy bookkeeping, whose contents vary by policy. Check the latter against its own transition rules.

Every clean timing and detailed profile requires a private verification traversal. Verify every answer and the next legal transition where one exists. Use cold checks at the midpoint and terminal. For a new continuous schedule the midpoint is the last tick of the first ceiling-half of complete time-eligible groups. Use isolated copies for extra observations. Keep the final score boundary unchanged. Cold references cannot inherit a potentially corrupted mutable owner.

A same-path optimization requires exact discrete and numerical agreement, including continuation. Apply the registered numerical band only to comparisons for which it is defined. Never infer equivalence from similar timings, identical MRR, or matching final rank alone.

### Live state and bounded reuse

Before repair, verify the prepared state against the ingress observation. After repair, bind the complete owner and ordered effective suffix. The same owner serves the whole group. Its live state and policy snapshot must still match after the last answer. Between these observations only read-only projections, timing, and guarded scores intervene. Each query retains independent pre- and post-score checks of live words, storage ranges, write versions, and random generators. A detached audit also checks the untouched owner against the scorer.

Each service process may encode a literal prefix of its own warm rows after the clock starts. At most 350,000 rows and 64 MiB of encoded words qualify for reuse. Comparison keys and private containers use additional memory. Every witness rereads the physical order, endpoints, clocks, and typed feature words, including signed zeros. It hashes the corresponding literal bytes again. A mismatch requires direct encoding. The remaining rows always use direct encoding. Each witness reconstructs the loader or role history independently and checks live storage. The separate chronological reference uses the direct history encoder throughout. No process receives another policy's answers.

## 5. Matched timing design

A block contains the four policies for one schedule and repetition. Reserve the same isolated host and device for every arm of the block. Freeze CPU affinity, thread count, runtime, memory ceilings, storage medium, cache policy, and synchronization. Use a fresh process, private state, and an independent verifier for every slot. Do not run competing transfers, compilation, profiling, or other work on that host.

The [order table](../design/recovery.csv) fixes the realized order to attempt. Rotate the four sequences ABDC, BCAD, CDBA, and DACB by the zero-based schedule index for repetitions one through four. For the fifth, sort the policy configuration IDs by the SHA-256 digest of compact UTF-8 JSON `["AAI-A-1.0",schedule_id,5,"minimal",configuration_id]`, then by ID. The [register](../design/part-a.json) gives the configuration names. Preserve attempted and actual positions.

Use fixed read-only file preparation, a disposable warmup on disjoint data, restored random state, and a fresh ready initial state. Retain the first service observation. Calibrate an outcome-independent timing sentinel with 15 pre/post pairs per host class. For each position separately, use positive finite median $m$ and median absolute deviation $MAD$ with band half-width

$$
\max(0.05m,\ 5\cdot1.4826\cdot MAD).
$$

Record sentinel readings before and after each block, affinity, clock behavior, throttling, foreign load, and swapping. External disturbance, failed synchronization, or a failed sentinel invalidates the block. Preserve it and allow at most two whole-block replacements under the same conditions. Intrinsic slowness, resource exhaustion, numerical failure, or a policy crash is an outcome. No duration-based trimming is allowed.

### Publication and eligibility

The [acceptance reader](../src/aai/recovery/acceptance.py) separates prospective verification from final acceptance. The assignment binds a worker lane and generation to the block, authorization, release, and deadline. The signed opening record binds that assignment to the exclusive reservation and ordered tickets. The closing record binds all child receipts and their evidence. A successful child receipt fixes the exact answer and audit descriptors, including their authenticated chain tips.

The worker publishes a signed receipt for this closure by atomic replacement on the private POSIX volume. Receipt time uses the signed worker clock and the later of the file modification and identity change times on the same open file. These clocks must be comparable to the controller's clock with sufficient precision. This criterion assumes intact filesystem metadata and the registered atomic persistence guarantees. A return notification only prompts collection. An on-time receipt can be collected after expiry, including after a controller restart. A missing, late, or fenced receipt cannot release a timing. A publication in progress can be read again under its original generation.

The controller signs the disposition and commits it with the task transition in a single transaction. Only the current accepted generation and its explicitly accepted, independently verified attempts can enter analysis. A valid block may retain an intrinsic policy failure alongside valid comparisons between other policies. Only a documented external disturbance with controller authorization can justify another complete block. Superseded, unresolved, and excluded outcomes retain their evidence. The report binds to both the controller dispositions and the inventory of physical records.

The private reader checks the controller ledger and a local metadata inventory before and after verification, then checks them again when reopening the edition. The inventory includes every nested answer, audit, and reference group, as well as the recovery inputs, admissions, qualifications, releases, assessment, and approval records. It reads directory entries and file metadata without opening the group payloads. Full verification at issue still authenticates the descriptors and ordered group chains. If the inventory changes, the saved edition cannot establish current eligibility. A new reduction must use the surviving evidence.

This check assumes a quiescent, trusted local filesystem with coherent directory listings, stable paths and device and inode numbers, and sufficiently precise modification and status-change times. The inventory rejects symbolic links and special files inside those trees. A copy, restoration, or change elsewhere in a monitored directory can invalidate the edition even if the required bytes are intact. An undetectable change to both content and metadata lies outside this assumption. A reader without these guarantees must verify the records again on a suitable volume.

For each generation the reader compares the signed attempt map with the expected slots and the available records in both directions. The disposition retains process and audit progress separately for each attempt. A signed map can establish work even after the corresponding directory is lost. A missing policy record cannot supply a duration. When the original bracket, order, and controller disposition remain verifiable, the unaffected policies can still form pairs. Loss of the entire bracket removes every comparison in it. A task assignment without an attempt map or physical ticket provides no evidence of a policy launch.

A physical recovery exercise must restore the primary controller ledger and current source index with the approved scientific records. The reader verifies the original acceptance of all four prespecified R08 attempts before comparison. The restored TGN trace on MOOC is a prerequisite for the independent JODIE comparison. A new authorization and separate evidence branch govern these measurements. The live authorization for R08, repetition 1, precedes access to the cold reference. An external supervisor covers reference construction, the policy processes in their own sessions, comparison, and durable publication. The [work cutoff](REPRODUCTION.md#independent-physical-recovery) is the earlier of the decision’s issue time plus its signed work limit and the earliest applicable outer deadline less the close reserve. The reader applies this same cutoff to the detached block closure.

The [completion reader](../src/aai/recovery/independent.py) (`independent.completed`) requires the signed comparison and a matching receipt issued after its durable installation. It verifies the authorized cutoff and the timestamps of both records on the exercise volume. An outcome alone is partial evidence. Completion depends on reliable clocks, intact file metadata, and the specified file and directory synchronization guarantees. A blocked kernel operation can outlive a termination signal. Such a volume must remain isolated until its state is established. The independent exercise cannot populate the primary reduction. Standalone development evidence has its own namespace and requires no production controller.

## 6. Costs and reporting

Use a synchronized monotonic clock from ready private $S_0$ through completion of the last required score. Include admission, policy-specific preparation, indexing, copying, transfers, checkpoint creation and restoration, live checks, repairs, and scoring. This estimand describes the instrumented policy under the registered workload. It includes evidence encoding and writes before the stop signal. The last state check and synchronization precede that signal. Final group persistence follows it. A service difference cannot identify neural inference time alone or end-user latency. Record launch, initial installation, independent references, private audits, detailed profiling, and total process time separately. Never sum nested clocks or use cached answers to serve a timed request.

Measure total applications, applications after restoration, true reapplications of previously processed events, bytes retained and transferred, peak memory, and elapsed seconds per schedule and per offered query. Separate logical waiting from computational latency. Count initial processing after a restore separately from repeated work.

For each eligible block $j$ and policy $p$, report $T_{p,j}-T_{A,j}$ in seconds. Within the same schedule and timing stratum, report speedup as $\sum_j T_{A,j}/\sum_j T_{p,j}$ on common valid pairs with a positive denominator. Show raw paired observations, count, median, spread, failures, and coverage. Compare storage and time jointly only within the same resource envelope. The two routes cannot isolate model effects, and changes of spacing or intensity also change the workload.

The main inventory contains 160 clean timings, 32 separate profiles, and 16 untimed comparisons (one native and one diagnostic per schedule). The 192 private audits belong to the timed and profiled slots. They provide no extra timing replicates. Additional calibration, recovery, and retry work counts toward elapsed time.

## 7. Implementation and scope of counters

The [course implementation](../src/aai/recovery/) adapts the author's Part A v1.3 point-stream service, certification, continuation and measurement rules. AAI-A-1.0 specifies the actual cases, order, thresholds and repetitions. The previous pilot populations, hardware observations and alternative pool representations supply no comparative evidence here. The original course [operator notices](../src/aai/operators/NOTICE.md) apply to the frozen predictor implementations.

The [physical reader](../src/aai/recovery/workload.py) constructs schedules from the time-ordered physical prefix. The [policy controller](../src/aai/recovery/policies.py) separates ingestion, repair and service. At a score splitting an availability batch the remaining targets stay deferred. The next ingress admits them at their original logical time. No additional event enters after the terminal answer. The engine records the backlog on a detached copy. Private anchors never force an additional repair.

The [independent reference](../src/aai/recovery/service.py) enumerates lawful physical inputs anew at each cutoff. The verifier checks the policy transition ledger and every chronological answer using the same-path exact words. It recomputes masks, rank and tie evidence from the original layouts. The separately measured profile must reproduce a verified minimal path for that policy, including checkpoint choices and resource counts. An architecture-specific untimed check applies an earlier interaction to a detached warm endpoint pair after a later update. It records the actual signed time inputs or an unsupported outcome. An arrival-order run scores at the registered requests without chronological repair. Neither role enters a speedup estimate.

A second [event ledger](../src/aai/recovery/ledger.py) checks accounting independently of the policy implementation. It assigns each physical event to its first lawful request using the availability and request clocks, preserving the admission phase of tied targets. It compares each actual update to the required chronological suffix and counts previously applied IDs directly. Observed writes, prefix inspections, removals, and restore sources determine the storage and replay totals. The ledger also checks pending IDs, deadlines, waiting ticks, expiry and overflow, and the partition of terminal events into applied, deferred, and still delayed. These checks use existing operands outside the measured interval.

The ledger also reconstructs the full 32-byte access digest for each application. It derives endpoint reads and writes, memory and clock dependencies, and the cursor from physical events. For TGN it traces the last opposite-role peers from the warm history and the applied suffix. A singleton insertion replaces its own source and destination roles before use. A self-loop replaces both roles for the same owner. Restoring a checkpoint rebuilds the role history through the saved prefix. JODIE uses endpoint dependencies without message stores. The ledger can reuse an expected digest for a repeated event only when its input roles still match.

This comparison checks the recorded update addresses. It cannot certify the arithmetic of each intermediate neural update or the contents of every transient buffer. The measured traversal and audit share an operator. Their agreement covers the prepared states and full group records, including intermediate policy evidence. The cold reference independently constructs chronological histories and checks the resulting state and full predictions at every scored decision. It uses the same frozen predictor.

An authenticated ticket or a signed controller attempt map establishes an attempt. A position directory alone establishes neither an attempt nor a failure. Without a signed map, missing and unreadable tickets leave visible orphan records. A recorded launch, authenticated child start, or signed evidence of execution supports a start count. A ticket without such evidence leaves the start unknown. An interruption alone does not establish a policy failure.

The child records its audit obligation after it stores the service answers. An authenticated obligation bound to that ticket therefore establishes a child start and an audit attempt. Only audit answers establish traversal progress. If the start marker and parent receipt are missing, verified answers or a checked prefix of authenticated answer groups at the single-use position can also establish a child start. Eligibility still requires the original start marker and receipt.

When a cold reference is missing, a surviving launch receipt can still establish a child start. The reader checks the grant, ticket, reservation, identity, order, and work cutoff against the opening record and any closing or interruption record. An unreadable start marker or audit obligation remains visible in the exclusion reason. The reader still checks the other records independently. An authenticated identity conflict or invalid closure prevents credit from the launch receipt. A damaged obligation alone cannot establish an audit attempt. The process meter advances after each complete query group. A positive reading establishes a lower bound on requests served. A zero reading leaves the count unknown. A contradictory receipt contributes no progress. Independently authenticated answer groups can still support a lower bound. Neither source establishes verified requests or timing eligibility without the required comparisons.

Combine overlapping evidence for the same attempt, including the signed disposition, by taking the largest established bound. Reject contradictions with an exact count. An accepted policy with an independently established offer count also establishes full service and verification at that decision. Without such evidence the amount of work is unknown. A complete audit can support a verified count even when the parent timing is invalid. No recovered progress restores eligibility.

| Quantity | Scope |
|---|---|
| Admissions, applications, replayed and repeats | Distinct lawful admissions, all actual update calls, calls after restoration, and calls on previously applied events. An event supplied by a retained prefix needs no new update. |
| Repairs and restores | Retroactive repairs, checkpoint and warm-state restores, and valid prefix events reused. Record the source of each restore. |
| Waiting | Sum of buffered event residence times, in integer stream ticks. Service clocks never sleep to simulate waiting. |
| Checkpoint bytes | Each payload includes configuration, ordered prefix, bindings, weights, temporal data and RNG. Charge complete inspections, even discarded candidates. Distinguish cumulative reads and creation, retained and staged peaks, evictions, invalidations and oversize exclusions. |
| Service and process | Monotonic wall time and process CPU time in ns. Report total service seconds and service seconds per offered query. Launch, read-only preparation, installation, warmup, audit, reference, retries and end-to-end process envelopes overlap. Never add nested clocks. |
| Memory and I/O | Process RSS high-water mark through service, RSS and PSS at its endpoints, and Linux process byte counters around the measured interval. Logical read and write bytes include probes. Separate worker IPC from policy storage. CPU allocator high-water and network transfer counters unavailable to this reader remain unknown. |

One non-adaptive CPU checksum workload supplies the paired sentinel readings. Monitoring includes boot, affinity, runtime builds, clock, CPU throttling, swaps, steal time and foreign process activity. Full evidence remains private. The [results dictionary](../results/n04/README.md) describes the reduced edition.
