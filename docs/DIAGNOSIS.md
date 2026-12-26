# Diagnostic methods

[Research protocol](PROTOCOL.md) · [Statistical analysis](ANALYSIS.md) · [Design register](../design/README.md)

## 1. Assignment and delay calibration

The controlled intervention changes when a physical interaction becomes visible. The event, its feature values, endpoints, and original event time remain fixed. Let $a_e=t_e+dZ_e$, where $Z_e$ is a binary delay mark. The delay $d$ and window width $L$ are integer ticks. The window index is $\lfloor(t_e-t_0)/L\rfloor$ with $t_0$ equal to the first training tick.

The calibration uses only chronological training groups. For $G$ distinct training ticks, take the unique start positions $\lfloor i(G-33)/256\rfloor$ for $i=0,\ldots,256$. At each start count events in 16 groups and measure the tick distances to the groups 2, 8, and 32 positions ahead. Use the lower median of each series. If the median count is $m$, the two nominal probabilities are $\min(2/m,1/4)$ and $\min(5/m,1/2)$. The first two median distances set the two depths. The last sets the window width.

| Stream | Lower probability | Lower delay | Higher probability | Higher delay | Window |
|---|---:|---:|---:|---:|---:|
| CollegeMsg | 1/8 | 67 s | 5/16 | 306 s | 1,341 s |
| MOOC | 1/9 | 8 s | 5/18 | 36 s | 153 s |
| Wikipedia | 1/8 | 27 s | 5/16 | 132 s | 534 s |

The [register](../design/part-a.json) gives the actual tick units and origins. Use exact integer comparisons for time. The calibration check uses three disjoint 16-group validation panels at the start, middle, and end, with seed 7611. Retain all four measured regimes. The recorded parameters stay fixed even if the validation panels or test traces show little disorder.

### Independent and clustered marks

- **Independent.** Key the uniform draw by arrival seed and stable physical event ID.
- **Node-correlated.** Key it by arrival seed, source actor in the original event namespace, and window index. All events of that actor in that window share the mark. Destination activity does not define the mark.
- **Intensity.** Use the same key across intensities within a family. Both probability and depth change with intensity. A lower–higher contrast alone cannot identify either component.

For both families, mark when the draw is strictly below $p$. Compute the draw as the first eight bytes of SHA-256, interpreted as an unsigned big-endian integer and divided by $2^{64}$ in binary64. The input is compact UTF-8 JSON with no spaces, encoded as `[seed,["event",event_id]]` or `[seed,["actor",source,window]]`. Preserve the frozen scalar types. Assign marks before selecting requests. Reuse the same mapping across all compatible predictors and check agreement over the common prefix when extending a stream.

Order arrivals by availability tick and then stable event ID. The arrival order and the actual sequence of model updates can differ. At a request, first retain the pending order from earlier requests, then visit newly arrived events in arrival order. Defer events whose event time is still inadmissible. Apply every admissible event once before scoring the group. Record the IDs and order actually processed. Keep events arriving after the final cutoff in the exposure accounting.

For each mapping report marked fraction, realized delay quantiles, arrivals behind a later event, inversion count, displacement, source concentration, and realized clustering. Include both the full assigned suffix and decision-specific exposure with their denominators. A positive delay need not cause an inversion.

The historical panel statistic `max_actor_share` divides the largest directed source count by **all** events in the panel. In the diagnostic assignment, `max_marked_source_share` divides the largest marked source count by the number marked. The concentration in F14 sums the squares of the marked source shares. Both marked-event statistics are undefined when no event is marked.

## 2. Original requests

The [primary calendar](../design/primary.csv) lists every requested timestamp group. The test prefix has a cap equal to the ceiling of half the physical test count. Use the last complete group at or below it. All nonrequested events still enter the history when admissible. The exact request list is fixed independently of the model and delay assignment.

| Stream | Event cap | Events through terminal group | Time-eligible at terminal decision | Requested groups | Offered queries |
|---|---:|---:|---:|---:|---:|
| CollegeMsg | 4,488 | 4,488 | 4,487 | 5 | 5 |
| MOOC | 30,882 | 30,882 | 30,881 | 31 | 43 |
| Wikipedia | 11,812 | 11,811 | 11,810 | 12 | 13 |

In Wikipedia the cap falls within a tied group. Splitting it would change the experiment. Counts in the fourth column precede the availability restriction. Score each full group against its own pre-update state. Preserve the terminal state immediately after scoring, with all pending work intact. There is no final update or drain.

The ten pairs cross five trained predictors and five arrival seeds (7611–7615) with two families and two intensities. That gives 60 shared stream assignments, 40 model–dataset–regime cells, and 1,000 primary traces. The three streams contribute 5, 43, and 13 queries per trace over four, three, and three models, respectively. This yields 18,800 offered primary queries before eligibility checks.

## 3. Controls and mechanism studies

For every diagnostic predictor retain a chronological run without delay and a zero-delay run that permutes only simultaneous events. Use the same draw rule with `[7611,["tie",event_id]]` as the secondary arrival key in the latter, retaining stable order on equal keys. The first control should agree with chronological replay. The second can reveal a genuine response to a permutation. A tie permutation is a separate intervention.

The two original controls apply to all delayed trajectories of the same predictor. A continuous dense comparison also requires both complete dense controls. For an isolated child the additional controls apply to its particular group. Pending checks and failed checks both withhold the affected estimates. Report the reason and retain the observations. A genuine tie response is distinct from a failed check. The [analysis plan](ANALYSIS.md#6-isolated-requests-and-finite-population-estimation) defines the corresponding domains and coverage.

A comparison of two current executions cannot exclude a shared implementation error. The historical evaluation reader saves the ordered responses for the original requests during its existing pass. At each common no-delay decision, including the final comparable request, check the ordered prefix, query identity, layout, mask, score words, signs, tied IDs, rank, and reciprocal rank. Require exact agreement on each arm. The dense chronological control repeats this check only at common positions. A failure withholds the affected evidence. The matched subset does not establish historical equivalence at unobserved decisions.

### Delay components

On TGN/MOOC and TGN/Wikipedia, use training seed 27611, arrival seed 7611, and the node-correlated lower condition as the common anchor. Halve and double each of probability, depth, and window width separately. Scale probabilities as rational numbers. For tick parameters round down with a minimum of one tick. For the seventh contrast preserve the delay multiset inside each original window. Assign the delays in event-ID order to recipients sorted by the SHA-256 digest of compact JSON `[7611,window,event_id]`, then by event ID. These 14 contrasts have a single seed pair.

### Direct order interventions

Use the same two TGN pairs and seed pair under higher node-correlated delay. Inspect requests in chronological order. Within the canonically ordered available suffix, scan adjacent pairs backward, reserving at least eight later operations. Search equal-time pairs before different-time pairs, separately. In each class retain the first pair and the first nonoverlapping pair with the opposite shared-endpoint status. Stop at the first qualifying pair of examples. If none exists, report the missing exposure.

Run the chronological sequence and two single-swap branches. Keep membership, features, clocks, weights, starting random state, query, and subsequent operations fixed. Trace both executions immediately after each intervention, after eight operations, and at the decision. Record changed reads, writes, pending messages, evictions, and the first changed score or rank. Distinct endpoints alone do not prove independence. Inspect shared counters, random streams, and indirect dependencies. Retain separate constructed positive, independent negative, and discarded-branch isolation controls. An unexplained change in a genuinely independent control invalidates that mechanism claim.

At the decision, compare the chronological baseline for each window with the verified post-ingestion $C(A)$ response of the original parent. Require the same predictor, assignment, physical history, cutoff, candidate layout, state, score words, and score access. Recompute the rank and tie evidence on those operands. Both windows can agree with each other even when the common replay is wrong. Earlier cuts that omit part of the decision history have only the within-execution twin and continuation checks. They do not have a separate parent answer.

**Access evidence.** Number the operations on the swapped branch from one at the first event of the reversed pair. The lag of operation $j$ is $\max(0,j-2)$, so positions one and two both have lag zero. For the first operation whose inputs differ, count distinct owners of those inputs and distinct owners with any difference in inputs, row maintenance, or outputs at that operation. Exclude the global cursor from both owner counts. Distinguish both from the cumulative set of affected owners and from the state comparison at a checkpoint.

The first operation with a changed input can have several differing coordinates. Report them jointly. The field list has no temporal order. Separate global cursor reads, owner inputs, and maintenance of bounded rows. Potential conflicts identify addresses that may interact. Actual read and write sets identify operations. A write can preserve a value. Compare each store before and after the operation and compare outputs of matched events across paths.

TGN and DyRep write the incoming message role before reading the two stores. A replaced old value is absent from the message inputs. Record the incoming and retained roles that enter aggregation and the entries selected by the native reducer. Report retrieval at the relevant operation. DyRep consults attention during an update and scores from memory. JODIE reads role-specific state and has no neighborhood lookup. TGAT and DyGFormer use sorted history indexes, so a change at an indexed address need not change the selected events.

MOOC separates users from targets. Wikipedia separates editors from pages. Check both the warm history and test suffix against the destination role map. In these two TGN interventions the opposite role of each endpoint has no previous message. The incoming role is overwritten before aggregation. Consequently there is no opportunity to consume a retained opposite-role message, even when both events share an endpoint. This design cannot estimate its effect in streams with overlapping roles. Disjoint endpoints may still share a global insertion cursor.

F12 compares ordered rows at matched cuts. Within each owner, compare the relative order of common physical interaction and peer pairs, preserving multiplicity. Distinguish lost incidences from peers that disappear entirely and from evictions observed during insertion on each path. The message comparison counts changed owners by source and destination store. A changed retrieval, a changed score vector, and a changed rank are separate observations.

During a traced update the independent live index check also collects the physical incidence sequence for each observed owner. This sequence follows insertion order even when the lookup index sorts by event time. An event contributes once per endpoint role, including both occurrences of a self interaction. Standalone observations retain a separate direct scan.

### Candidate sensitivity

For M1, M2, and M3 on MOOC and Wikipedia, compare sampled and full destination catalogs at the first and last original requests. Use 27611, 7611, and lower node-correlated delay. The six cases cover 12 model-specific queries at four distinct physical events. Compare both layouts on each of the same diagnostic and canonical states. Use the original order when the sample exhausts the catalog. Otherwise sort destinations by the digest of `["n03-full-layout-v1",query_id,candidate_id]`, breaking ties by ID. Check scores and masks on shared candidate IDs before attributing a rank change to additional competitors. MOOC has 97 destinations and supplies the equal-catalog control.

## 4. Observation schedule sensitivity

Only TGN on CollegeMsg receives the extended design. Retain the five original groups and the final full-test group with certainty. Split 8,832 groups into eight consecutive strata at boundaries $\lfloor hG/8\rfloor$. Remove certainty groups and take the 32 previously drawn groups per stratum without replacement. The [fixed selection](../design/college-extension.csv) is authoritative. Never redraw it after seeing responses.

Within each half of the full test frame, include one centered eight-group window and the disjoint eight-group window with the most interactions, preferring the earliest on a tie. For a half $[l,u)$ the centered start is $\lfloor(l+u-8)/2\rfloor$. One window group also belongs to the random sample. The union contains 6 certainty, 256 sampled, and 31 window-only groups, totaling 293 groups and 423 queries.

| Observation | State construction | Valid interpretation |
|---|---|---|
| Original | Advance only at the five authentic requests | Effect on the original schedule |
| Isolated next request | Restore the last strictly preceding original post-score boundary, or the initial state if none exists. Advance to one added request and discard the child. | What the answer would be if this were the next request |
| Dense trajectory | Start afresh and advance continuously through all 293 groups | Response under this particular realized calendar |

Each of the 100 primary and ten control trajectories on this pair has 288 isolated children and one dense counterpart. Children after the original terminal share the same untouched parent. A child inherits pending events, cursors, history, indexes, model state, and random generators. Prove that creating and discarding children leaves the parent, its next transition, and its final answer unchanged. No fork contributes to a continuous duration.

At original positions compare dense and original responses. At additional positions compare dense and isolated responses. Match the exact parent trajectory and physical group, including when one or both counterparts come from verified fragments. A missing child removes that match alone. A dense prefix contributes only its observed positions. For example, group 2204 contributes only to a window, whereas group 2211 in that window also belongs to the sample. Losing 2204 would leave 2211 eligible for both descriptions and for one survey contribution. Neither a partial calendar nor the count of such matches establishes a complete trajectory estimate. Keep effects through the original terminal and in the remaining tail separate. The [analysis plan](ANALYSIS.md) restricts inclusion weighting to the isolated next-request estimand.

At readback, up to eight isolated children may use one authenticated predecessor from the same predictor and original boundary. Only immutable inputs to state reconstruction are shared. Each child has its own attempt history, signed delta, cursor, and scientific checks. A change of predecessor starts a new batch. A failed child remains visible without invalidating evidence from siblings whose checks succeed.
