# 03 — Failure Modes

| | |
|---|---|
| **Status** | Draft (part 1: ingest side) |
| **Owner** | Hossam Hosny |
| **Last updated** | 2026-12-12 |
| **Related docs** | [01-requirements.md](01-requirements.md), [02-high-level.md](02-high-level.md), [ADR-0001](design/adr/0001-storage-engine.md), [ADR-0002](design/adr/0002-large-payloads.md), [ADR-0003](design/adr/0003-partition-keys.md), [ADR-0004](design/adr/0004-delivery-and-dedup.md) |

## 1. Scope

Part 1 covers the ingest side: the **gateway** (with its tenant-config cache), the **quota counter store** (Redis), the **stream** (Kinesis) and the **consumer workers**. Part 2 will cover ClickHouse, S3, the query API, the Scores API and Postgres as a store.

Rows describe the design as decided in ADR-0001 to ADR-0004. Where 02-high-level hasn't caught up yet (e.g. S3-first writes, the digest partition key, idempotent tables), the ADRs win.

**Columns:**

| Column | Meaning |
|---|---|
| Failure | What goes wrong, as seen from outside the component |
| Cause | The most likely triggers |
| Detection | The metric or alert that shows it, ideally before a tenant does |
| Blast radius | Who is affected, and how much |
| NFR at risk | The requirement that breaks if the mitigation is missing or fails |
| Mitigation | What the design does to prevent or contain it |
| Recovery | How the system gets back to normal, and whether a human is needed |
| Residual risk | What still goes wrong with the mitigation in place |
| Test scenario | How we prove the mitigation works; pass criteria included |

Mitigations tagged **(P1)**–**(P11)** are design changes made in this document; §5 lists them.

## 2. Ingest path at a glance

Exporter → gateway (auth, 4 MB limit, synced token bucket, quota and 1-in-10 sampling, token and cost counting, truncation) → S3 `raw/{tenant_id}/{date}/{digest}` and Kinesis reference (key = request digest) → ack → KCL worker (≈ 32 shards, ≈ 5–17 workers) → S3 large messages → ClickHouse inserts → checkpoint.

The two properties most rows lean on:
- **Ack only after durable writes** (FR-ING-006). Anything not yet acknowledged is the exporter's to retry.
- **Every table is idempotent** (ADR-0004). Retries and replays create duplicates, never wrong results.

## 3. Failure modes

### 3.1 Gateway

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| GW-1 | **Hot Normal tenant**: offers 10× its rate limit (50 MB/s) while over its daily quota | Runaway agent loop, exporter misconfigured with no batching limit, a load test pointed at production | Per-tenant 429 rate and rejected bytes (NFR-OPS-001); alert when a tenant's rejected share stays > 50% for 5 min | That tenant: excess rejected, ≈ 10% of its traces kept. Others: only the gateway's cost of rejecting it | NFR-ISO-001, NFR-PERF-004 | Synced token bucket rejects from headers, before the body is decoded (ADR-0003 §4.4). Over-quota 1-in-10 sampling. The ≈ 0.5 MB/s that remains is spread over all shards by the digest key. Operator can lower the limit or force sampling at runtime (NFR-OPS-003) | Automatic once the tenant backs off. Operator contacts the tenant if it ignores `Retry-After` | Rejected bodies still cross the network and TLS is still terminated: ≈ 50 MB/s of inbound bandwidth and handshake CPU not in the sizing (Q5). A tenant that ignores `Retry-After` keeps costing that | NFR-ISO-001 load test: 5,000 tenants at design load plus one Normal tenant at 50 MB/s, over quota, for 1 h. Pass: other tenants' ack p99 ≤ 500 ms, freshness p99 ≤ 5 min, zero acknowledged loss; hot tenant's accepted rate ≤ 5 MB/s ± burst and 10% ± 1 pp of its traces kept |
| GW-2 | **Pro tenant at 50 MB/s pinned to one gateway** | gRPC exporters hold one long-lived HTTP/2 connection; a connection-level load balancer sends all of it to one instance | Per-instance CPU and bytes/s spread; alert when one instance runs > 1.5× the fleet median | Every tenant on that instance: 50 MB/s is a whole instance's 50% budget (HL-A2), so their ack latency rises | NFR-ISO-002, NFR-PERF-004 | Per-request (L7) load balancing for gRPC, plus a server-side max connection age (e.g. 5 min) so connections rebalance **(P1)**. Synced buckets keep the limit correct wherever the traffic lands (ADR-0003) | Automatic: connections age out and reconnect elsewhere | A single very large request still lands on one instance; bounded by the 4 MB limit | NFR-ISO-002 load test with the Pro tenant on **one** gRPC connection for 1 h. Pass: no instance above 1.5× median CPU; other tenants' targets as in GW-1 |
| GW-3 | **Retry storm** after a partial outage | Kinesis or S3 errors cause 503s; thousands of exporters retry at once, then flush their queued backlog on recovery. Internal retries at several layers multiply the load | Request rate vs accepted rate; 503 rate; gateway in-flight bytes and CPU; synthetic canary ack latency | All tenants: overloaded gateways time out healthy requests too, which causes more retries (a feedback loop) | NFR-AVL-001, NFR-PERF-004, NFR-ISO-003 | Reject cheaply: a per-instance in-flight bytes cap (e.g. 1 GB) returns 503 before reading the body **(P2)**. Jittered `Retry-After` (e.g. 1–10 s, random) spreads retries **(P3)**. Retry at one layer only: the gateway retries failed Kinesis records and S3 PUTs within a deadline that fits the ack budget, then returns 503; the load balancer never retries **(P4)**. Per-tenant rate limits cap each tenant's retry volume. Autoscale on in-flight bytes, not only CPU | Automatic as exporters back off and the backlog drains | Exporters drop spans once their own queues fill or their retry time runs out. Those spans were never acknowledged, so this is allowed by NFR-AVL-002, but tenants see gaps | Inject a 2-min Kinesis outage (IAM deny) at peak load, with 5,000 synthetic tenants using the stock OTel exporter retry settings. Pass: no gateway OOM or crash; ack p99 back under 500 ms within 5 min of recovery; zero acknowledged loss |
| GW-4 | **Gateway instance dies** mid-request | Bug, OOM, instance or AZ loss, deploy | Load-balancer health checks; instance restarts; 5xx rate | Requests in flight on that instance (≤ in-flight cap); nothing acknowledged is lost | NFR-AVL-002, NFR-AVL-001 | Ack only after S3 and Kinesis writes (FR-ING-006). Unacknowledged requests are retried by exporters. Digest-named objects make the retry overwrite the same S3 key. Instances spread across AZs. In-flight bytes cap bounds memory | Automatic: the load balancer drops the instance; autoscaling replaces it | Duplicates when the writes succeeded but the ack was lost; absorbed by ADR-0004. Orphan `raw/` objects expire after 3 days | FR-ING-006 acceptance test: `kill -9` a gateway at peak load immediately after it sends 200s. Pass: every acknowledged span is queryable exactly once |
| GW-5 | **Ack latency above target** | S3 PUT tail latency for 1–4 MB objects; two writes in series (ADR-0002) | Ack latency p99 broken down by stage (decode, S3 PUT, Kinesis put) | All tenants' ack latency; exporters only time out (default 10 s) in extreme cases | NFR-PERF-004 | Parallel S3 and Kinesis writes, safe because objects are named by digest; retry slow S3 PUTs after ≈ p95 instead of waiting out the tail **(P5; ADR-0002 update pending)** | Automatic | S3 regional slowdowns still raise p99 | Inject S3 latency (p99 400 ms) with a fault-injection proxy at peak load. Pass: ack p99 ≤ 500 ms with parallel writes and PUT retries enabled |
| GW-6 | **Client clock skew** in span timestamps | Tenant hosts without NTP, paused VMs, edge devices; spans of one trace from services with different clocks | Per-tenant histogram of `start_time − received_at`; count of spans rejected for being outside the window | That tenant's own traces: wrong order or time, a trace lookup that misses skewed spans. Never retention, partitions or quota, which use server time | FR-QRY-001 (trace completeness) | Server clock for everything we control: TTL, partitions and quota use `received_at` (DDIA Ch. 8). Q10 window: accept `start_time` from 3 days ago to 1 h ahead; report others in `partial_success`. Trace lookups use the trace's own `[min start_time, max end_time]` from `traces` instead of ± 1 h around the root **(P6)**. Bloom-filter index on `trace_id` for links without a time hint | None needed: the data is shown as sent | Spans from differently skewed services can appear out of order or overlapping in the tree; we display client times and don't correct them. Time-range search uses client time | Send one trace whose child spans come from clocks skewed −2 h and +30 min, plus spans at −4 days and +2 h. Pass: in-window spans all appear in the trace view; out-of-window spans counted in `rejected_spans`; every row's expiry follows `received_at` |
| GW-7 | **Tenant config unavailable** (Postgres down or slow) | Postgres failover, network issue, connection exhaustion | Config refresh errors; age of the gateway's config cache | New API keys, revoked keys and tier changes aren't picked up. Existing keys keep working | NFR-AVL-001, NFR-SEC-001 | Gateways serve from their in-memory cache of keys, tiers, limits and prices, and refresh in the background. Primary + replica | Automatic on reconnect | A revoked key keeps working until the next successful refresh; a new tenant can't ingest until then | Block Postgres from the gateways for 15 min at design load. Pass: existing tenants ingest normally; a key revoked during the outage stops working within one refresh interval after recovery |

### 3.2 Quota counter store (Redis)

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| QC-1 | **Redis unavailable** | Primary failure and failover, network partition, maintenance | Gateway sync error rate; Redis health; alert after 30 s of failed syncs | All tenants, mildly: quotas run on local estimates and rate limits fall back to limit ÷ N | NFR-ISO-004, NFR-ISO-001 | Fail open on quota, fail closed on rate. Each gateway extrapolates a tenant's global count from its last known share **(P7)**; rate limits fall back to limit ÷ N (ADR-0003). Unsent deltas are kept locally and pushed after reconnect, because `INCRBY` is additive **(P7)**. Multi-AZ primary + replica with automatic failover | Automatic failover (≈ seconds to a minute); deltas are replayed | Quota overshoot grows with outage length, up to rate × outage (5 MB/s × 10 min = 3 GB, 60% of a Normal quota). Tenants pinned to few gateways are under-admitted. Asynchronous replication can drop ≈ 1 s of increments on failover | Kill the Redis primary at design load while a tenant crosses its quota at full rate. Pass: failover completes; ingest continues; overshoot ≤ rate × outage and reported; under-admission alert fires |
| QC-2 | **Stale counters** | Delayed syncs from GC pauses, an overloaded gateway, network latency | Per-gateway age of the last successful sync; alert above 10 s | Tenants crossing their quota during the delay overshoot it | NFR-ISO-004 | Syncs run on their own thread every ≤ 1 s (rate) and ≤ 10 s (quota). Each gateway adds its own unsynced bytes to the global count it compares against | Automatic | Overshoot ≤ rate × staleness; above 1% only if staleness exceeds 10 s | Delay all syncs by 15 s while a tenant crosses its quota at 5 MB/s. Pass: overshoot ≈ 75 MB (≤ rate × delay); stale-sync alert fires |
| QC-3 | **Day boundary and server clock skew** | Each gateway computes the UTC day from its own clock; a skewed clock counts against the wrong day around midnight; a reset job races with live increments | NTP offset per gateway; counters for tomorrow's date appearing before midnight | Tenants near their quota at midnight: seconds of traffic counted on the wrong day | NFR-ISO-004 | Counters keyed by date (`quota:{tenant}:{yyyy-mm-dd}`) with a 48 h TTL, so there is no reset job **(P8)**. Gateways sync time with chrony to the AWS time service. Token buckets use monotonic clocks, never wall time (DDIA Ch. 8) | None needed | A gateway skewed by s seconds misattributes s seconds of traffic per day | Run one gateway with its clock offset +30 s across midnight at design load. Pass: each tenant's daily totals within 1% of what it sent that day |

### 3.3 Stream (Kinesis)

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| KS-1 | **Write throttling** (`ProvisionedThroughputExceeded`) | Over 1,000 records/s or 1 MB/s on a shard. Unlikely: ≈ 600 records/s over ≈ 32 shards is ≈ 2% of capacity. Realistic causes are a bug that puts payloads in records, or the shard count reduced by mistake | `PutRecords` `FailedRecordCount`; shard-level `WriteProvisionedThroughputExceeded` | Requests whose records are throttled: retried by the gateway, 503 if the deadline passes | NFR-PERF-004, NFR-AVL-001 | ≈ 50× headroom by design (ADR-0003). The gateway retries only the failed records, with backoff, inside the ack deadline. Digest key spreads load evenly. Record size checked at the gateway (references < 1 KB) | Automatic for bursts. If sustained: `UpdateShardCount` (ADR-0003 §5.3) | Read-side limits (5 reads/s and 2 MB/s per shard) would be hit if a second consumer were added; use enhanced fan-out then | In a staging stream with 1 shard, push 1,500 records/s. Pass: only failed records are retried; requests that can't be written in time get 503 + `Retry-After`; nothing acknowledged is missing |
| KS-2 | **Kinesis unavailable** or erroring | AWS service event; expired credentials or IAM change; VPC endpoint or DNS failure | Gateway `PutRecords` error rate; 503 rate; canary tenant ack failures | All ingest: every request needs a Kinesis write, so all tenants get 503 | NFR-AVL-001 (99.9% ≈ 43 min/month), NFR-AVL-003 (ingest RTO 15 min) | Kinesis is multi-AZ, so a single AZ loss is transparent. Credentials come from the instance role, refreshed by the SDK. 503 + jittered `Retry-After` (GW-3) | Automatic when the service recovers; exporters retry. Credential or IAM causes need an operator | A regional Kinesis outage is a full ingest outage. Exporters drop data once their queues fill. A fallback that acks on the S3 write alone and enqueues references later is possible but not designed | Game day: deny `kinesis:PutRecords` to the gateways for 10 min at design load. Pass: 503 + `Retry-After` throughout; no gateway crash; ack p99 normal within 5 min of restore; zero acknowledged loss |
| KS-3 | **Records expire unread** | Workers down or behind for longer than the 24 h retention | Iterator age (`GetRecords.IteratorAgeMilliseconds`): warn at 1 min, page at 15 min, critical at 6 h | Every tenant whose records expire: acknowledged data lost | NFR-AVL-002, NFR-PERF-005 | Retention (24 h) is ≈ 100× the ingest RTO. Workers autoscale on iterator age. `raw/` objects are kept 3 days, and every table is idempotent, so a gap can be re-driven from S3 (ADR-0004) | Operator runs the re-drive tool over `raw/{tenant}/{date}/` for the gap window **(P9; tool not built yet)** | Re-drive depends on a tool that doesn't exist yet; until then, expiry is real data loss | Stop all workers for 30 min at design load. Pass: alerts fire at each threshold; backlog drains with freshness p99 ≤ 1 h during replay (NFR-AVL-003); nothing missing. Separately: re-drive one hour of `raw/` objects into staging. Pass: every span appears once and cost totals don't change |

### 3.4 Consumer workers

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| WK-1 | **Worker crash and replay** | OOM, bug, instance termination, deploy | Worker restarts; KCL lease reassignments; iterator-age bump on the affected shards | Shards held by that worker (≈ 32 ÷ workers): paused until leases fail over (KCL `failoverTimeMillis`, 10 s default), then up to one buffer (≤ 10 s) replayed | NFR-PERF-005, NFR-AVL-002 | Checkpoint only after the inserts are durable (ADR-0004 §4.1). Other workers run at ≤ 50% and absorb the shards (HL-A1). Replays are absorbed by idempotent tables, and reads deduplicate | Automatic lease takeover | Duplicates stored until merges; a freshness bump of ≈ failover time + replay | Fault hook kills a worker between insert and checkpoint at peak load. Pass: zero acknowledged loss; each span appears once in queries; trace and tenant cost unchanged; freshness p99 ≤ 120 s |
| WK-2 | **Poison record** stalls a shard | A corrupt or undecodable object, a payload that triggers a bug, a reference to a missing S3 object | Repeated failures on one shard; iterator age rising on one shard while others are flat | Every tenant whose requests hash to that shard (≈ 1/32 of all traffic): head-of-line blocking (ADR-0003 §6.2) | NFR-PERF-005, NFR-ISO-001 | Per-record error handling. After N attempts, write the record and error to a dead-letter prefix (`dlq/`) and move past it. A missing object is retried for a grace period (e.g. 5 min) first **(P10)** | Fix, then re-drive the DLQ (safe: idempotent tables). Alert when the DLQ isn't empty | A DLQ'd record is acknowledged but not queryable until re-driven; one that's never re-driven is lost acknowledged data | During a load test, inject a corrupt object and a reference to a missing object on one shard. Pass: the shard resumes within grace period + N attempts; both land in `dlq/`; other tenants' freshness is unaffected; re-drive restores the corrupt one's valid spans exactly once |
| WK-3 | **ClickHouse slow or rejecting inserts** (backpressure) | Too many parts, merges behind, node or Keeper unavailable (causes in part 2) | Insert latency and error rate per worker; iterator age across all shards | All tenants' freshness; no data loss while within Kinesis retention | NFR-PERF-005, NFR-AVL-002 | Bounded buffers: KCL's prefetch queue is capped and a worker stops reading while its flush is blocked, so memory doesn't grow. Inserts retry with backoff; no checkpoint until they succeed | Automatic: the backlog drains at the spare 50% of worker capacity | A long outage approaches KS-3 (retention) | Make ClickHouse reject inserts for 10 min at design load. Pass: no worker OOM; zero acknowledged loss; backlog drains and freshness returns under 120 s; recovery time recorded |
| WK-4 | **Hot worker**: one worker carries much more than its share | A Pro tenant at 50 MB/s; uneven shard assignment; many large (4 MB) requests on one shard | Bytes/s and CPU per worker; shards per worker | Tenants whose shards share that worker: freshness | NFR-ISO-002, NFR-PERF-005 | Digest key spreads one tenant over all shards (≈ 1.6 MB/s per shard for a Pro tenant, ADR-0003 §5.1). KCL balances leases across workers. Autoscale on iterator age and CPU | Automatic lease rebalancing | Lease balancing counts shards, not bytes, so a worker can be uneven for a while | NFR-ISO-002 load test (Pro tenant at 50 MB/s for 1 h). Pass: no worker above 50% of capacity (≈ 20 MB/s); other tenants' freshness p99 ≤ 5 min |
| WK-5 | **Out-of-order and late spans** | Child spans exported before the root; spans of one run sent in different requests and processed by different workers; a root that arrives minutes late | Count of traces with no root after 15 min; spans whose parent is missing | Individual traces: incomplete tree or missing summary fields until the root arrives | FR-PRC-003 | `traces` builds incrementally from idempotent states, in any order (ADR-0004 §4.2). `session_id` and `user_id` are taken from **any** span that has them, not only the root, so a trace is searchable before its root arrives **(P11)**. The UI shows spans with a missing parent under a placeholder root | None needed: the trace completes as spans arrive | A root that never arrives (app crashed) leaves the trace without `root_name` permanently. Spans outside the Q10 window are rejected | FR-PRC-003 acceptance test: send a trace's spans in reverse order across separate requests, with the root 10 min late. Pass: the tree is correct once the root arrives; the trace is found by `session_id` before then; cost totals match the sum of its spans |
| WK-6 | **Lease lost mid-flush** (zombie worker) | A long GC pause or CPU starvation longer than the lease timeout; a network partition from the lease table | Lease steals per worker; `ShutdownException` on checkpoint | The shards it held: two workers may insert the same records | NFR-AVL-002 | The new owner replays from the last checkpoint; the old one's late insert is a duplicate, absorbed by idempotent tables. The old worker drops that shard's buffer when its checkpoint fails (ADR-0004 §4.1). Heap sized to keep GC pauses well below the lease timeout | Automatic | Extra duplicates until merge | Pause a worker process (`SIGSTOP`) for 30 s during a flush, then resume it. Pass: no loss; each span appears once in queries; the resumed worker gives up the shard without checkpointing |

## 4. Scenario index

| Scenario from the plan | Rows |
|---|---|
| Hot tenant at 10× rate limit | GW-1 |
| Pro tenant at 50 MB/s | GW-2, WK-4 |
| Retry storms | GW-3, KS-2 |
| Out-of-order spans | WK-5 |
| Client clock skew in span timestamps | GW-6 (and server clock skew in QC-3) |
| Worker crash and replay | WK-1, WK-6 |
| Kinesis throttling | KS-1 |

Rows per component: gateway 7, quota counter store 3, Kinesis 3, consumer workers 6. Every row has a test scenario.

## 5. Design changes from this document

Accepted on 2026-12-12. Each still has to be folded into the document named in the last column.

| # | Change | Rows | Lands in |
|---|---|---|---|
| P1 | Per-request (L7) load balancing for gRPC and a server-side max connection age | GW-2 | 02-high-level §2 |
| P2 | Per-instance in-flight bytes cap: 503 before reading the body | GW-3, GW-4 | 02-high-level §2, §7.1 |
| P3 | Jittered `Retry-After` on 429 and 503 | GW-3, KS-2 | 02-high-level §7.1 |
| P4 | Retry at one layer: gateway retries inside the ack deadline, load balancer never retries | GW-3, KS-1 | 02-high-level §5.1 |
| P5 | Parallel S3 and Kinesis writes; retry slow S3 PUTs | GW-5 | ADR-0002 §5.1 (discussed 2026-12-07) |
| P6 | Trace lookup range = the trace's own `[min start_time, max end_time]` from `traces`, not ± 1 h | GW-6 | 02-high-level §5.2, ADR-0002 §5.4 |
| P7 | Quota: extrapolate from last known share while Redis is down; keep unsent deltas and replay them | QC-1 | 02-high-level §2 |
| P8 | Quota counters keyed by date with a 48 h TTL; no reset job | QC-3 | 02-high-level §2, §6 |
| P9 | Re-drive tool for `raw/` objects over a time window | KS-3, WK-2 | New runbook |
| P10 | Dead-letter prefix `dlq/` after N attempts; grace period for missing objects | WK-2 | 02-high-level §2 |
| P11 | `session_id` and `user_id` in `traces` from any span that has them, not only the root | WK-5 | ADR-0004 §4.2 |

## 6. Follow-ups

- [ ] Part 2: ClickHouse, S3, query API, Scores API, Postgres as a store. Includes the failure modes listed in ADR-0001 §6.4 (too many parts, replica lag, Keeper unavailable, disk full, insert rejection), the ADR-0003 shard-addition runbook, and the ADR-0004 items (replica lost before quorum, rollup not running).
- [ ] Fold P1–P11 into 02-high-level and the ADRs (§5).
- [ ] Monitoring: one dashboard per component with the detection signals above; alert thresholds reviewed after the load tests.
- [ ] Load-test plan: collect the test scenarios above into one plan, ordered by NFR.
- [ ] Gateway sizing: add the cost of rejected traffic (TLS, inbound bandwidth) for Q5.

## 7. References

- Kleppmann, *Designing Data-Intensive Applications*, Ch. 8, "Unreliable Clocks": time-of-day vs monotonic clocks, clock skew, why not to order or expire data by client timestamps.
- Beyer et al., *Site Reliability Engineering*, "Handling Overload": per-customer limits, cheap rejection, retry budgets, retrying at one layer only.
- OpenTelemetry, OTLP specification: retryable responses (429, 503) and `Retry-After` / `RetryInfo`.
- AWS, Kinesis Data Streams: shard limits, `PutRecords` partial failures, iterator age, retention. KCL: lease failover and checkpointing.

## 8. Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-12 | Hossam Hosny | Part 1: gateway, quota counter store, Kinesis, consumer workers; scenario index; proposed design changes P1–P11 |
| 2026-12-12 | Hossam Hosny | Accepted P1–P11 |
