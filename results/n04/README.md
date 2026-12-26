# Exact recovery and computational cost

[Report](../../notebooks/04_recovery_and_synthesis.ipynb) · [Measurement protocol](../../docs/RECOVERY.md) · [Schedule register](../../design/recovery.csv) · [Reproduction](../../docs/REPRODUCTION.md)

This design edition contains **no observations** of trained recovery. It covers eight overlapping schedules, 40 blocks and 208 process positions. All 120 timing contrasts lack a valid pair. A blank effect is unavailable. A zero in a count is a real count for the indicated population.

## Provenance and denominators

The reviewed Git revision supplies the trusted [manifest](edition.json). It identifies the design, namespace, historical coverage and table bytes. The [reader](../../src/aai/recovery/report.py) checks the source tables, derives the inventory and repeats the [paired analysis](../../src/aai/recovery/reduction.py) on opening. The [historical baseline](../n02/targets.csv) and [diagnostic edition](../n03/edition.json) supply the synthesis. A diagnostic admission cannot admit recovery.

The edition binds the full diagnostic manifest, including the historical CSV fingerprints. Controlled reductions freeze those tables and the signed assessment with the verified attempt projection. A private refresh leaves the reviewed edition intact. Release requires a coherent revision of all four reports.

Section 14 counts complete state traces even when a ranking denominator is empty. It distinguishes paired assignments from the two controlled swap searches. A completed search with no qualifying pair differs from an unobserved search. Predictive coverage counts eligible matched queries. Signed effects subtract available chronology from arrival order. Only the isolated analysis uses inclusion weights. Recovery coverage counts eligible contrasts within timing strata.

| Table | Unit and interpretation |
|---|---|
| [schedules.csv](schedules.csv) | One issued schedule. Quarter units encode the bucket width in quarters of the delay depth. Times use integer stream ticks. Positions count candidates before masking. The five strings give policy order by repetition. |
| [coverage.csv](coverage.csv) | One role or total. Planned, attempted, complete, served, verified, eligible, failed, missing and undefined count scheduled positions. Served and verified require the full offered count. Undefined counts attempted positions without an eligible outcome. The reasons column includes missing positions. Query columns sum the selected dispositions. Attempt columns count physical executions, including superseded attempts. |
| [slots.csv](slots.csv) | One selected disposition per scheduled process. Minimal rows are the 160 clean timing obligations. The 32 profiles, eight native checks and eight arrival-order comparisons are distinct roles. Audit fields refer to separate verifications of the 192 minimal and profile obligations. An audit never adds a repetition. |
| [operands.json](operands.json) | Empty array in this edition. An observed edition carries de-identified attempt operands and verification dispositions. Attempt, block, workload, scientific equality and stratum labels are local to the edition. The controlled reader verifies the private signatures, exact answers, independent traversals and context before deriving these operands. |
| [F22.csv](F22.csv) | One policy versus A in one schedule and repetition. Times are seconds. Delta is policy minus A. Negative favors the policy. Eligible requires a common workload, qualified stratum, valid block and two independently verified results. |
| [summary.csv](summary.csv) | One schedule, comparator and stratum. Support is the number of common eligible repetitions. The median and extrema describe differences in seconds. Speedup divides the sum of A times by the sum of policy times on the same repetitions. Empty support and a zero denominator have separate reasons. |
| [F24.csv](F24.csv) | One schedule. Planned groups and queries are distinct from observed counts. Gaps are consecutive selected tick differences, converted to seconds by the recorded scale. Common cuts compare spacings within intensity. Empty buckets are integer indices. Marked and delayed past terminal count interactions. Service columns cover up to 20 clean slots per schedule. |

## Tables conditional on observations

The observed edition includes an attempts table with separate positions, status, failure reasons and block replacement indices starting at zero. The initial 192 audits are planned obligations. Each replacement has a separate audit identity and record. A native check challenges the architecture with a late update. It has no ranking denominator. Detailed profiles must agree with the corresponding minimal path.

F23.csv contains only slots in eligible matched comparisons. Profiles have their own table and cannot enter F23. Each plotted point uses seconds for the whole schedule and peak retained checkpoint bytes divided by $2^{20}$. The pool limit, terminal retained bytes, peak retained bytes and transient staging peak are distinct. Application counts include updates after a restore. Repeats count previously applied events. Service per query divides seconds by the unmasked offered count. CPU and elapsed counters use nanoseconds. Logical wait sums event residence in ticks. Storage traffic and memory counters use bytes. Unknown allocator and network values stay blank.

The journal columns give the bytes and write time of the ordered observation chunks, separately for a measured run, its audit, and the shared reference. Count the reference once per schedule. These values describe evidence storage independently of the checkpoint pool. Writes inside the timed interval remain charged. The final group is persisted after its last score. Journal time is neither added to nor subtracted from the service interval.

The [figure code](../../src/aai/recovery/figures.py) renders only supported panels. The absence of paired times and observed gaps precludes all three figures here. No historical timing or constructed workload substitutes for a registered measurement.
