# Statistical analysis plan

[Decision semantics](PROTOCOL.md) · [Diagnostic design](DIAGNOSIS.md) · [Recovery measurements](RECOVERY.md)

## 1. Units and comparison keys

A trace fixes the model variant, dataset, selected predictor, arrival assignment, and observation schedule. Within a trace, compare arms at the same decision tick, phase, complete physical group, source, target, candidate order, chunks, mask, and weight. Keep the actual ordered event lists. Check membership independently of their lengths. The primary analysis uses post-ingestion observations through the last required score.

For each endpoint retain the numerator, denominator, offered count, eligible count, exclusions by reason, and valid paired observations. Preserve raw trace estimates within each model–dataset–regime cell. The 25 combinations of predictor seed and arrival seed cross two shared factors. Queries within a trace have common history.

## 2. State discrepancies

For a group $g$ and node $v$, let $B_{gv}$ contain the applicable state fields that differ between the actual and chronological executions on identical available history. Align owners, roles, IDs, physical order, and field semantics before testing numbers. Compare discrete fields exactly. For a floating coordinate covered by the numerical comparison rule, the acceptance band around reference $x^*$ is

$$
|x-x^*| \le 10^{-5}+10^{-4}|x^*|.
$$

Report maximum absolute error and relative Euclidean error with denominator $\max(\lVert x^*\rVert_2,10^{-12})$, including differences inside the band. Record exact differences in discrete state, candidate comparisons, and ties separately. A nonfinite operand or incompatible alignment makes the comparison invalid. Optimizations that promise identical computation must preserve exact numerical words on the same backend.

The primary RQ1 fraction for a trace with common node catalog $V$ and observed decision groups $G$ is

$$
E=\frac{\sum_{g\in G}\sum_{v\in V}\mathbf{1}\{B_{gv}\ne\varnothing\}}{\sum_{g\in G}|V|}.
$$

An owner contributes at most once to the union at each decision. Show component counts and their intersections, including memory, timestamps, message order, and history indexes. Report ownerless fields separately. A second denominator uses the nodes read or updated by the reference by the cutoff. Identify nodes read by the current request. Never assign a zero discrepancy to a field that the model lacks.

On continuous paths report runs of observed disagreement, elapsed event time, intervening events, and observed reads and writes. A transition between checks is interval-censored. A discrepancy at the first or last observation is left- or right-censored. A missing check breaks the run. Two positive observations may conceal recovery and renewed divergence.

### Supplementary decomposition registered December 26, 2026

Before any trained delay observation, define $I_g$ as owners whose physical incidence sequence differs, including either JODIE role. Let $O_g$ contain owners with at least one other differing applicable field. The latter includes the original per-query ordered retrieval comparison whenever applicable. For each group report

$$
|I_g\cup O_g|=|I_g\setminus O_g|+|O_g|,\qquad |I_g\cap O_g|\le |O_g|.
$$

The intersection describes overlap and contributes no extra term. Check the equality in integer counts before dividing each term by the same real-node denominator. Sum counts over decisions for a continuous trace. Carry all three components through the same complete seed positions and the same correlated-minus-independent pairing as $E$. Use the registered domains and inclusion weights for isolated descriptions. These are descriptive decompositions without additional bootstrap intervals or tests. The primary fraction, its paired contrast, and their uncertainty calculations remain fixed.

The incidence record preserves application order after an identical suffix. Other fields can enter future computations, but some stored differences are never used. Report the changed and applicable counts for each field. In addition to the registered retrieval comparison, compare ordered lookups with their separate cutoff boundaries. Count each queried owner once per decision over the union of both arms' lookup supports. For each eligible query count changes of the entire score vector and of the exact rank separately. These denominators differ from node visits. A missing component or an empty lookup support has no discrepancy rate.

Tabulate separate runs for the union, incidence alone, other fields, their overlap, and differing ordered lookups. A run of incidence alone can end because another field changes. A run of lookup discrepancies cannot extend through an unqueried owner. Only adjacent supported observations bracket a transition. A verified continuous prefix that ends before its scheduled last observation ends at a gap, with no return interval. Count the observed span only. Isolated children have no joint duration.

## 3. Mechanisms and associations

For RQ2 subtract the independent result from the node-correlated result at the same nominal intensity and seed pair. Keep all 25 paired contrasts, including cases with no inversion. Describe realized disorder, shared endpoints, active-window concentration, history differences, and activity measured during warmup. The assignment contrast allows the available set to change across assignments. Only the controlled swaps hold event membership and subsequent operations fixed.

Link the first changed read to downstream owners, retrieved neighbors, score changes, and rank changes. Report whether a proposed negative example actually shares a dependency. Grouping by realized backlog, displacement, or exposure is descriptive. Define bins from training or validation and freeze them before measuring outcomes. Preserve empty groups. Report a within-model correlation as undefined if either variable is constant.

## 4. Ranking and decomposition

### Candidate layout

Use the ordered eligible destination catalog under the original zero-based mapping. In the three point streams, a source that is also a destination can be a candidate. Exclude the target from negative sampling. Seed an isolated Python random generator with the integer value of the SHA-256 digest of compact UTF-8 JSON

`["development-query-v1",event_id,"forward",source_index,target_index,decision_tick]`.

Draw up to 100 indices without replacement from the remaining sorted pool. Prepend the target, shuffle with the same generator, and score in consecutive chunks of 32 with the final partial chunk preserved. Keep the original interpreter and candidate order for reproduction. The predictor receives no target indicator, event label, or current edge attributes. After scoring, mask other simultaneous positives for the same source. Keep the target. Exclude a query with no eligible negative and record the reason.

### Eligible weight before observing any outcome

At each of the 48 original positions the group has $q$ physical events and $q$ directed, unit-weight targets. For a destination catalog of size $D$, the negative layout contains $m=\min(100,D-1)$ distinct IDs. At most $q-1$ can be other positives for this source at this tick. Repeated targets only reduce the number masked. The [registered groups](../design/primary.csv) have $q\le4$ and the [catalogs](DATA.md) have $m\ge96$, leaving at least 93 competitors. The eligible group weight is therefore $q$ even if that group is missing at every seed pair. Check the observed query identities, layouts, and masks during readback and reject contradictory weights.

For observed signed sum $y$, observed weight $x$, and separately identified missing weight $u$, the trace bounds are $[(y-u)/(x+u),(y+u)/(x+u)]$. For a single state fraction replace the lower numerator by $y$. For a paired difference use the signed rule and count a missing pair once. Average bounds with equal weight across the 25 positions. Withhold the point and interval when any required contribution is missing. A bound imputes no observation.

### Primary contrast

Let $g_i$ count eligible negatives scoring strictly above the target and $e_i$ count exact ties with it. Preserve per-candidate comparison signs and the IDs of all tied candidates in the original numerical representation. For an eligible query $i$ define

$$
r_i=1+g_i+e_i/2,\qquad RR_i=1/r_i.
$$

For the common eligible set $I$ in a trace, using unit weight for each directed query,

$$
\Delta MRR=\frac{\sum_{i\in I}w_i[RR_i(D(A))-RR_i(C(A))]}{\sum_{i\in I}w_i}.
$$

A positive value means a better rank under the actual order. Report the mean absolute reciprocal-rank change, fraction of changed ranks, positive and negative contributions, unchanged ranks, tie counts, score-vector changes, and target margin over the strongest negative. For $k=1,10$, the share of the target's tie group inside the top $k$ is $\max(0,\min(1,(k-g_i)/(1+e_i)))$. Show changes in this share separately from unambiguous entries and exits.

For each group check the mean change in fractional inclusion against the difference of the two arm means for both cutoffs. With a single eligible query, the reciprocal rank and tie count also determine the number of higher scores. Reconstruct the two shares and the entry and exit indicators exactly in that case. Summing changes by query need not round identically to subtracting two group means. Allow an absolute difference of at most $2\times10^{-15}$ in these arithmetic identities. This allowance does not affect the comparisons that determine signs, ties, or ranks.

Reconcile trace counts, signed and absolute contributions, and mean effects with the same groups before release and again at readback. A positive contribution and a negative contribution in the same trace indicate cancellation even when the net effect differs from zero. A zero denominator leaves a rate undefined. These checks use the released operands. They do not reconstruct individual score vectors from their aggregates.

Inspect cases where a changed field was never read, a score changed without changing rank, or gains and losses canceled. Compare canonical predictions with EdgeBank and recency/popularity on matched lawful history and candidate layouts where the corresponding evidence exists. A zero mean alone cannot establish predictive equivalence.

### Separating order, pending work, and unavailable information

For any signed scalar outcome $f$ at a common phase, use these paired contrasts.

| Contrast | What varies |
|---|---|
| $f(D(P))-f(C(P))$ | Insertion order on exactly the processed set |
| $f(C(P))-f(C(A))$ | Available events still waiting for ingestion |
| $f(C(A))-f(C(H))$ | Historically admissible events that had not arrived |
| $f(D(P))-f(C(A))$ | Operational discrepancy against the lawful available answer |

Measure the operational contrast directly. Before ingestion keep the actual backlog. After ingestion require equal processed and available memberships and verify both canonical executions against one another, including masks, scores, ranks, and tied IDs. Check the first three differences sum to $f(D(P))-f(C(H))$ on the same operands. The identity applies to signed quantities on the same support. Absolute changes, distances, and aggregates with different denominators have no such guarantee.

## 5. Crossed seeds and uncertainty

1. Compute each trace ratio from its own eligible denominator. Average the 25 ratios with equal weight within each complete cell. Keep the five-by-five grid visible. Do not pool all queries across cells.
2. Use 2,000 draws with seed 27611. Independently resample five predictor indices and five arrival indices with replacement. Partition complete chronological decision groups into up to eight consecutive blocks of nearly equal group count. For each sampled arrival occurrence resample its blocks with replacement using the same multiplicities for all paired arms and checkpoints. Keep each physical group intact.
3. Recompute weighted ratios and then the grid mean. Report the 2.5th and 97.5th percentiles as a descriptive interval, with counts of attempted, defined, and undefined draws. Withhold the full interval for an incomplete required grid or any undefined draw. A zero denominator is undefined.
4. Report seed-only variability, common time-block resampling across arrivals and models of the same stream, and leave-one-group and leave-one-seed sensitivity on each axis. Omission changes the reduction of recorded responses. Removing an actual request during replay would change the experiment.

These intervals describe sensitivity under the stated resampling scheme. Five seed levels per dimension do not establish nominal frequentist coverage. Primary analyses report no p-values. Any later formal secondary test requires a prospective family definition and Holm adjustment within each research question and dataset. Reference magnitudes of 0.01 for the state fraction, 0.01 for absolute MRR change, and 10% for relative service change serve only as interpretive guides.

## 6. Isolated requests and finite-population estimation

Control support follows the predictor and the observation calendar. Each delayed primary trajectory requires the verified chronological and tie controls for its predictor. Each dense estimate additionally requires both complete dense controls for that predictor. A failure at a later common historical decision invalidates the continuous control. Each isolated comparison requires both corresponding isolated controls at that group. The five original answers retain their original control scope. The same controls apply across arrival seeds and delay regimes. An observed tie effect is a valid outcome.

Retain verified observations while a control is pending or after a failure. Exclude their contributions from estimates and calendar effects. Count them separately from unobserved visits. Where both reasons apply, failure takes precedence. Bound omitted terms only from identified mass. Withhold the affected point, resampling, and design variance until every weighted contribution in its domain is supported. A window-only comparison has no survey weight.

For descriptive calendar comparisons, count available visits with verified responses on both paths. A defined mark also requires control support and the plotted operands, including an observed gap for the gap analysis. At a supported visit, compare the complete post-ingestion sequences of physical event IDs. Membership is fixed by availability at the shared cutoff. An additional request can change insertion order by giving deferred events precedence over later arrivals. Record how often order actually changes. Agreement without reordering cannot establish robustness to an order change.

The target is the response if a group were the next request after its authentic parent. Include the five actual original answers, the terminal certainty group, and 256 sampled groups. The 31 window-only groups contribute local descriptions. Each certainty group has $\pi_g=1$. A random group in stratum $h$ has $\pi_g=32/N_h$, where $N_h$ is the residual stratum size. Retain all overlapping window labels without duplicating observations.

For seed pair $c$, let $Y_{cg}$ be the weighted sum of signed differences in group $g$ and $X_{cg}$ the eligible weight. For RQ1 use the affected-node count and the catalog count. The estimator is

$$
\widehat Y_c=\sum_g Y_{cg}/\pi_g,\quad
\widehat X_c=\sum_g X_{cg}/\pi_g,\quad
\widehat R_c=\widehat Y_c/\widehat X_c.
$$

Use an independently known population denominator when available. The ratio of estimated totals may have finite-sample bias. Report the entire frame, the domain through the last original request, and the later tail. Set contributions outside the domain to zero while retaining the sampling design.

For the average across the 25 seed pairs, form one contribution per group before estimating design variance.

$$
z_g=\frac{1}{25}\sum_c\frac{Y_{cg}-\widehat R_c X_{cg}}{\widehat X_c},\qquad
\widehat V=\sum_h N_h^2(1-32/N_h)\frac{s_h^2(z)}{32}.
$$

Use sample variance with divisor 31 on the 32 random groups in each stratum. With a known denominator use $Y_{cg}/X_c$ for that normalized contribution. Report the linearization approximation separately from seed sensitivity. The draw is shared. The dense trajectory has its own realized schedule and receives no survey weights.

Report missing required observations explicitly. Where omitted eligible weight is known, bound missing reciprocal-rank differences in $[-1,1]$ and state fractions in $[0,1]$. Where it is unknown, withhold the population estimate. A missing execution is not a sampling exclusion.
