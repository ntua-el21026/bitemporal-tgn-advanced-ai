# Assignment publication and recovery

[Operating guide](FLEET.md) · [Scientific eligibility](RECOVERY.md#5-matched-timing-design)

Each task has a single current generation. Its random token identifies the worker directory, signed grant, receipt, and notification. The controller owns the SQLite transaction log. A worker owns the live state of one assignment. Keep one controller and one exclusive agent lock per lane. All times in a grant are absolute Unix nanoseconds except intervals ending in `_ns` such as `lease_ns`.

## Interruption boundaries

| Observed state | Permitted action |
|---|---|
| `transfer` | Check the original mailbox. If the assignment was never delivered and the same approval still permits issue, finish copying the same immutable inputs under the same token. Recheck authority before issue. |
| `issued`, untimed | Consume the contiguous renewal sequence. On expiry, fence the generation and authenticate the last durable prefix, with separate evidence for each isolated child. |
| `issued`, exclusive | Keep the entire boot quiet. Inspect only the controller-local notice until it arrives or the finite reservation ends. Do not start a second owner when delivery is uncertain. |
| `publishing` | Reopen the durable receipt and complete receiver verification. This can continue after the worker deadline only within the assigned collection window. |
| `accepted` | Retain the signed evidence. A duplicate notice has no effect. Only the individually accepted and scientifically verified slots count. |
| `disturbed` | Retain the invalid block. A new complete block requires separately approved placement under the same conditions and must respect the replacement limit. |
| `failed` | Keep the failure and all verifiable partial work. Intrinsic failure confers no replacement. |
| `unresolved` | Collection time expired with unresolved evidence. Preserve both roots and the handoff log. Do not infer success, absence, permission to retry, or additional time. |

### Clocks and notifications

The worker's `stop` is the latest receipt boundary. The separate `collect_until` limits authorized reconciliation and precedes durable shutdown. For an untimed owner, the last continuous lease can end earlier. The local receipt includes the grant digest, token, generation, and signed worker time. The controller checks that time and the later of modification and identity change time on the same open receipt inode. An on-time receipt may first become known after the reservation. Its collection cannot extend the measured bracket.

The receipt is also a durable outbox. When an agent restarts after committing a receipt, it returns the signed notice without rerunning the assignment. Notice delivery uses an immutable name, checks duplicates for equality, and backs off up to five seconds per retry through the collection cutoff. The controller reads the original receipt independently. The agent sends no renewals during an exclusive measurement. The boot must also be free of monitoring, input transfers, competing workers, and other external load.

Untimed workers send numbered, authenticated renewals approximately every third of the lease. Each record binds the grant's token and generation, its own position and worker time, and the previous worker time. Both signed and file times must fit the previously verified interval. The controller persists the position and time of the last verified record with the new expiry. It reads only the next suffix on the next pass. Retain the raw sequence as evidence. Reserve at most `2 + floor(3 × (stop − started) / lease_ns)` files per grant, including metadata and allocation units. A missing interval or late heartbeat cannot revive ownership. Any later generation needs a new grant.

The controller considers live generations in order of their work stops on every pass, including during drain and after restart. A due collection takes priority. Before starting speculative readback, the controller records available lease updates and authenticated receipts. It can check a timing host early only after a valid notice. A captured receipt enters `publishing` with its original timestamps and lease. Restart rechecks that evidence against the same grant and generation. Capture confers no extension or final acceptance.

An early readback needs room for its entire `collect_until − stop` allowance before any earlier owner's outstanding collection. An unresolved retry keeps that owner's window reserved. Completion releases the remaining time immediately. The controller rereads live reservations before delivery and bounds each synchronous operation with a Linux timer and a write cutoff inside the independent process deadline. A missed boundary leaves any unfinished handoff subject to its original limits. The dispatcher wakes for notices, lease and delivery limits, retry times, and collection boundaries.

### Durable transfer

A private export and the return directory must each be a dedicated Linux mount on the receiving side. Mount identity uses the kernel mount ID of an open directory descriptor and its parent. All remote paths during the operation stay relative to the pinned descriptor through `/proc/self/fd`. An uncovered mount point cannot receive a fallback copy. Use restricted native filesystems, coherent metadata and directory enumeration, comparable clocks, bounded mount failures, file and directory fsync, atomic rename, same-filesystem hard links, and private keys. An uninterruptible kernel operation may outlive the process termination request. Keep such a lane fenced until external verification establishes that the old owner and pending writes have stopped.

Each recovery object is fully written and synchronized outside the signed object tree. A create-only hard link installs it under the final path. A crash before linking leaves only staging bytes. A crash immediately afterward may leave the installation alias. The receiver permits a second link only for the same inode under the authenticated, destination-specific staging name. It still verifies the object's contents and path-bound signature. Unknown aliases, extra unauthenticated objects, redirected paths, and conflicting destinations fail verification. Preserve installation debris for storage accounting.

A temporary mount or I/O error keeps the same token and durable phase. Reconciliation consults the current open generation inside a transaction, including any receipt or renewal committed before the error. The first retry can proceed immediately. Subsequent waits start at 100 ms and double up to five seconds or a third of an untimed lease, whichever is shorter. Before the worker stop, backoff ends no later than that stop. Even across restart, the controller gets a first due attempt as long as it can reach the reservation before collection expires. A deliberate yield to a controller deadline consumes time without increasing the failure count. Collection stops at the original cutoff. Preserve the authoritative attempt history even when an interruption allows a new untimed grant.

Inspect the controller's `handoff` and `events` tables on the local controller volume. The former retains the failure count, next retry time, and most recent error by token. Readback and transfer events record elapsed nanoseconds and installed payload bytes. A failed first dispatch is charged once as `transfer_interrupted`. An interrupted transfer retry runs under the existing handoff meter and is charged once as `incomplete_io` with phase `transfer`. A `handoff yield` contributes elapsed cost separately from I/O failures.

If a mount fails during cleanup after the transfer or readback commits, the interruption record links to that payload event by `payload_seq`. Its elapsed time covers only the remainder of the operation. The original delivery or disposition stands. A rolled-back payload entry confers no deduction. Envelope counters cover the whole operation and remain separate from payload bytes. Partial I/O events count completed envelope reads and installations, excluding kernel caching and network overhead. They are lower bounds on traffic. Never add nested or concurrent times to the elapsed campaign clock.

## Whole-member assessment

The primary [assessment command](REPRODUCTION.md) runs after the diagnostic register closes. A signed standing placement can reserve independent readers in `assessment`. Each entry names a protected host and boot, CPU and physical core, memory allowance, expiry, and reader name. A remote entry also binds a fixed authenticated command for the isolated endpoint `python -m aai.assessment`. Reserve a separate controller core. Stop acquisition and collection on the assigned cores and keep the controller paused. Reader deadlines are independent of producer deadlines and remain within the active host and capacity windows. A placement without an assessment pool retains the serial procedure.

The owner assigns entire members in descending order of predicted read time. The optional `assessment_ns` map covers every admitted member. In its absence, the scheduler uses the number of registered positions weighted by stream size. Neither estimate determines scientific inclusion. A completed member's authenticated physical projection can be staged with `aai.assessment.stage` while acquisition continues. Staging preserves the fresh admission check and the independent final read of every required group.

A fresh reader receives one model-free projection, authenticated histories, the applicable predecessor commitments, and the member's complete dependency graph. The owner authenticates journal packets before transfer. Sessions bind the placement, implementation, ledger, source admission, and consumed inputs. The reader rechecks the native series, boundaries, and summary identities. The owner checks the returned group operands, seals, assignment consistency, and unchanged input stamps. Changed inputs and failed sessions trigger a fresh serial read of affected members. An unresolvable mismatch prevents release.

The owner merges results in register order, reconciles the complete controller history, computes the statistical grids, and writes the edition and withholding records. Source locks, the original clock, all 1,342 units across 50 admitted members, and the signed assessment remain mandatory for recovery. The private readback record distinguishes startup, input preparation, framed bytes, packet service, reader elapsed time, memory, merge time, and serial fallback. Reader durations overlap. Framed bytes exclude network overhead, and small generated examples cannot establish production throughput.

## Generated checks

From the repository root, use the CPU environment in the [operating guide](FLEET.md#offline-use). Each command selects an isolated development case. Temporary directories are outside the checkout. The block case uses generated operands and separate child processes. It cannot authorize or estimate a production run.

```bash
export PYTHONPATH="$PWD/src:$PWD/tests"
python -m unittest -v test_parallel_assessment
python -m unittest -v test_handoff.Handoff.test_alias_and_mount
python -m unittest -v test_handoff.Handoff.test_renewal_cut_and_fence
python -m unittest -v test_handoff.Handoff.test_partial_diagnostic_copies
python -m unittest -v test_handoff.Handoff.test_receipt_recovery
```
