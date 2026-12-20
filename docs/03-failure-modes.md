# 03 — Failure Modes

| | |
|---|---|
| **Status** | Draft (parts 1 and 2) |
| **Owner** | Hossam Hosny |
| **Last updated** | 2026-12-15 |
| **Related docs** | [01-requirements.md](01-requirements.md), [02-high-level.md](02-high-level.md), [ADR-0001](design/adr/0001-storage-engine.md), [ADR-0002](design/adr/0002-large-payloads.md), [ADR-0003](design/adr/0003-partition-keys.md), [ADR-0004](design/adr/0004-delivery-and-dedup.md) |

## 1. Scope

This document covers every component in 02-high-level §2, plus the usage rollup added by ADR-0004.

- **Part 1 (§3.1–3.4), the ingest side:** the **gateway** (with its tenant-config cache), the **quota counter store** (Redis), the **stream** (Kinesis) and the **consumer workers**.
- **Part 2 (§3.5–3.12), storage and the read side:** **object storage** (S3), the **query store** (ClickHouse), the **usage rollup**, the **query API**, the **Scores API**, the **tenant config store** (Postgres), the **UI**, and the **compaction job**, which isn't built (ADR-0001).

§4 maps every component to its rows, §6 walks four large scenarios end to end, and §7 sets the degradation order.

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

Mitigations tagged **(P1)**–**(P27)** are design changes made in this document; §8 lists them with their status.

## 2. The system at a glance

**Write path:** exporter → gateway (auth, 4 MB limit, synced token bucket, quota and 1-in-10 sampling, token and cost counting, truncation) → S3 `raw/{tenant_id}/{date}/{digest}` and Kinesis reference (key = request digest) → ack → KCL worker (≈ 32 shards, ≈ 5–17 workers) → S3 large messages → ClickHouse inserts → checkpoint.

**Read path:** UI → query API (tenant from the session) → ClickHouse (`traces` for lists, `spans` with `LIMIT 1 BY`, `payload_messages`) → S3 for messages over 64 KB. The Scores API writes to ClickHouse with async inserts. The usage rollup rewrites recent days of `usage` from `usage_requests` every 5 minutes.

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

### 3.5 Object storage (S3)

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| OS-1 | **PUT errors or `503 SlowDown`** on `raw/` at the gateway | Regional S3 errors; a sudden traffic jump before S3 splits busy prefixes; a bucket policy change | Gateway PUT error rate and latency; `503 SlowDown` count | All ingest: every request writes `raw/` before the ack | NFR-AVL-001, NFR-PERF-004 | Tenant-first keys spread PUTs across prefixes (ADR-0003). The gateway retries inside the ack deadline, then returns 503 (P4). Parallel writes and retried slow PUTs (P5) | Automatic: S3 splits prefixes and the exporters retry | A regional S3 outage is a full ingest outage, as for Kinesis (KS-2) | Inject 5% `503 SlowDown` on gateway PUTs with a fault-injection proxy at peak load. Pass: ack p99 ≤ 500 ms; no acknowledged loss; failed requests get 503 + `Retry-After` |
| OS-2 | **KMS throttled, unavailable, or the key disabled** | KMS request quota exceeded; regional KMS issue; the key disabled or scheduled for deletion by mistake | KMS `ThrottlingException` rate; KMS requests vs quota; CloudTrail events for `DisableKey` and `ScheduleKeyDeletion` | All writes and payload reads: SSE-KMS needs the key for every object. A deleted key makes every object unreadable | NFR-AVL-001, NFR-AVL-002 | S3 Bucket Keys cut KMS calls to a small fraction (ADR-0002). Alarms on key disable or scheduled deletion; KMS enforces a 7–30 day waiting period before deleting a key, so it can be cancelled (P24) | Throttling: automatic. A disabled key: re-enable it. Scheduled deletion: cancel it inside the waiting period | A KMS regional outage stops ingest and large-message reads | In staging, deny `kms:GenerateDataKey` to the gateways for 5 min. Pass: 503 + `Retry-After`, no acknowledged loss, normal ack p99 within 5 min. Disable the staging key. Pass: the alarm fires within 5 min |
| OS-3 | **Lifecycle rules wrong** | An edit shortens `raw/` below the Kinesis retention, expires `payloads/` before the ClickHouse TTL, or removes expiry altogether | Build-time policy checks on the bucket config; a daily audit comparing live rules with the expected ones; age of the oldest object per prefix (S3 Inventory) | All tenants. Too short: replays find no object (WK-2) and large messages disappear before 14 days. Missing: data outlives retention | FR-STO-001, NFR-AVL-002 | Lifecycle rules live in infrastructure code with checks that fail the build: `raw/` expiry > Kinesis retention plus a margin; `payloads/` expiry ≥ ClickHouse TTL + 1 day (P24) | Fix the rule. Objects already deleted are gone | A rule changed outside infrastructure code until the daily audit catches it | Build check: a change setting `raw/` expiry to 1 day fails the build. Staging: S3 Inventory shows no object older than its rule allows, and none expired early |
| OS-4 | **Large-message object missing** when a payload is read | Lifecycle deleted it early (OS-3); the write was lost; an operator deleted it | Payload reads returning 404 from S3, per endpoint | The affected messages only | FR-QRY-001 | The read path marks a missing message "unavailable" and returns the rest of the span (ADR-0002 §5.4). Writes are retried until S3 confirms them | None for the lost message. Fix the cause | Content lost before its 14 days | In staging, delete one `payloads/` object, then open a span that references it. Pass: the other messages render; the missing one is marked unavailable; the error is counted |

### 3.6 Query store (ClickHouse)

Replication and durability assume self-hosted ClickHouse (P19). With ClickHouse Cloud, QS-2 and QS-3 become the vendor's, and the ADR-0004 §4.1 durability check replaces them.

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| QS-1 | **Too many parts**: inserts slowed, then rejected | Small inserts (a bug that inserts per tenant or per request; scores without async inserts); merges behind on disk I/O; payload merge write amplification (ADR-0002) | Active parts per partition per table; delayed and rejected inserts (`parts_to_delay_insert`, `parts_to_throw_insert`); alert well below the delay threshold | All inserts, so all tenants' freshness (WK-3). Queries slow as parts grow | NFR-PERF-005, NFR-PERF-006 | One insert per table per worker flush across all tenants (ADR-0001). Async inserts for scores. Under pressure, workers lengthen flushes, which means fewer and bigger parts (P12) | Automatic as merges catch up. Operator can pause workers; Kinesis holds the backlog | `payload_messages` merges are the heaviest and hit the limit first | Set the worker flush interval to 1 s with 17 workers at peak. Pass: the part-count alert fires before inserts are delayed; P12 lengthens flushes; no insert is rejected |
| QS-2 | **Replica or node lost**, including before an insert reaches quorum | Instance or disk failure; AZ loss | Replica health (`system.replicas`: read-only, absolute delay); insert quorum failures; node down | Shards that lost a replica: quorum-2 inserts fail until P19's fallback; half the read capacity for those shards | NFR-AVL-002, NFR-PERF-006 | 2 replicas per shard in different AZs; `insert_quorum = 2`, so a checkpoint follows only a two-AZ write (ADR-0004). While a replica is down, workers drop to quorum 1 and log the window; `raw/` re-drive covers a second failure inside it (P19). Reads skip lagging replicas (`max_replica_delay_for_distributed_queries`) | The replica is replaced and fetches its parts from the other replica; quorum returns to 2 | A second failure during the window needs a manual re-drive. Rebuilding a replica copies TBs and takes hours | Stop one replica of a shard at design load. Pass: inserts continue at quorum 1 within 1 min; the window is logged; quorum returns to 2 after recovery. In staging, also kill the other replica inside the window. Pass: re-drive restores the window and every span appears once |
| QS-3 | **Keeper unavailable**: replicated tables become read-only | Keeper loses quorum (2 of 3 nodes down); Keeper disk full; a network partition | Keeper health and leader status; tables reporting read-only; insert errors | All inserts stop. Queries keep serving data already stored | NFR-PERF-005 | 3 Keeper nodes, one per AZ, so one AZ loss keeps quorum. Workers back off and stop reading (WK-3); Kinesis holds the backlog (§6.2) | Restore Keeper quorum; the backlog drains | An outage longer than 24 h reaches KS-3 and needs a re-drive | Stop 2 of 3 Keeper nodes for 10 min at design load. Pass: queries keep working; ingest acks are unaffected; zero acknowledged loss; freshness back under 120 s within 15 min of restore |
| QS-4 | **Disk full or TTL not dropping data** | Growth above plan (e.g. a lower dedup ratio than ADR-0002 measured); a broken or edited TTL; merges need free space to run | Disk use per node (warn 70%, page 80%); age of the oldest partition per table (alert above 15 days) | Inserts and merges stop on the full node; all tenants' freshness. Expired data still served | NFR-PERF-005, FR-STO-001 | TTL drops whole daily partitions (`ttl_only_drop_parts = 1`). ≥ 30% disk headroom at design load. The oldest-partition alert catches a broken TTL within a day | Grow the volume; drop expired partitions by hand if TTL broke | Disk fills faster than expected if payloads grow suddenly | In staging, set a 1-day TTL and check the partition is dropped on time. Fill one node to 85%. Pass: alerts fire at 70% and 80%; inserts keep working |
| QS-5 | **Inserts and queries compete** for CPU and I/O | Backlog drain after an outage (§6.2); a sudden ingest spike; heavy merges | Query p95 by endpoint; insert latency; CPU and I/O per node | All tenants' query latency, or all tenants' freshness, depending on who gives way | NFR-PERF-006, NFR-PERF-005 | Ingest gives way first: workers lengthen flushes and cap the drain rate while query latency burns its SLO, and stop reading if that's not enough (P12). Merges are never starved. The order flips if backlog age passes 1 h (§7.2) | Automatic | Freshness degrades to as much as p99 1 h during long drains | Drain a 30-min backlog at peak load while synthetic users run trace lookups and searches. Pass: trace-by-ID p95 ≤ 2 s, search p95 ≤ 5 s; freshness p99 ≤ 1 h; backlog cleared within 1 h |
| QS-6 | **A bad schema or view change** | A plain `sum` view over `spans` (reintroduces double counting, ADR-0004); a TTL edit that deletes too early; a dropped column | Duplicate-insert test in CI; a daily reconciliation of `traces` cost against `usage`; oldest-partition age | All tenants' data or cost correctness | NFR-CST-001, FR-PRC-004, FR-STO-001 | Migrations are reviewed against ADR-0004's rule (aggregates must be idempotent). CI inserts each span 3 times and checks every endpoint. Migrations run in staging first. TTL changes need a second reviewer | Fix the view and rebuild `traces` for the affected days from `spans` (safe, because the set states are idempotent) | A TTL mistake deletes data irreversibly; only the last 3 days can be re-driven from `raw/` | CI: a migration adding a plain `sum` view fails the duplicate-insert test. Staging: rebuild one day of `traces` from `spans`. Pass: totals match before and after |
| QS-7 | **Shard added without the runbook** | The ADR-0003 §5.3 runbook is skipped, or its settings are reverted within 14 days | Canary lookups of traces written before the change; `traces.span_count` larger than the spans a lookup returns | Trace lookups miss traces written before the change; per-shard joins miss scores and messages | FR-QRY-001 | ADR-0003 §5.3 runbook: `optimize_skip_unused_shards = 0` and `distributed_product_mode = 'global'` for 14 days + 24 h. The canary lookup runs continuously | Apply the runbook settings | A shard added in an emergency, under pressure, may skip the runbook | In staging, add a shard, then look up traces written before the change, with and without the runbook settings. Pass: all found with them; the canary alerts without them |

### 3.7 Usage rollup

The scheduled job from ADR-0004 §4.2 that rewrites the last few days of `usage` from `usage_requests` every 5 minutes. Not listed in 02-high-level §2 yet.

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| RU-1 | **Rollup not running** | Refresh errors after a schema change; ClickHouse overloaded or read-only (QS-3); batch work paused under pressure (§7.2) | Age of the newest `version` in `usage` (warn at 15 min, page at 6 h) | All tenants' cost reports go stale, not wrong. If it stays down longer than the `usage_requests` TTL, that usage is lost | NFR-CST-001 | Each run rewrites whole days, so the first successful run catches up. `usage_requests` TTL raised from 3 to 7 days, so a multi-day outage loses nothing (P22) | Automatic on the next successful run | Down for longer than 7 days loses usage permanently | Stop the rollup for 2 h at design load. Pass: the stale alert fires; after restart, `usage` matches the deduplicated sum of `usage_requests` for every affected day |
| RU-2 | **Late data falls outside the rollup window** | A re-drive of `raw/` objects up to 3 days old; a Kinesis backlog near its 24 h retention | Re-drive runs that include days older than the window | Usage for those days stays undercounted | NFR-CST-001 | The window is a parameter. The re-drive runbook reruns the rollup for every day it touched; reruns are idempotent (P22) | Rerun the rollup for the affected days | A re-drive run without the runbook | Re-drive 2.5-day-old `raw/` objects into staging and rerun the rollup for those days. Pass: daily totals equal the sum of the original requests, each counted once |

### 3.8 Query API

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| QA-1 | **Expensive queries starve other tenants** | 14-day searches without selective filters; attribute regexes; dashboards polling every few seconds | Per-tenant query time and concurrency (from the query log); p95 by endpoint | All tenants' query latency on shared nodes | NFR-PERF-006 | Per-tenant admission: a cap on concurrent queries, plus `max_execution_time`, `max_memory_usage`, `max_rows_to_read` and a maximum time range, through ClickHouse settings profiles (P16). Deadlines passed down from the request (P15). Searches never read payloads | Automatic: queries over their limits fail fast with a clear error. Operator can tighten one tenant's limits | Limits are tuned only once the load test has run | One tenant runs 20 concurrent 14-day regex searches while synthetic users of other tenants open traces. Pass: their trace-by-ID p95 ≤ 2 s; the heavy tenant's excess queries are rejected with 429 |
| QA-2 | **A query reads another tenant's data** | A code path that builds a query without the tenant filter | Integration tests per endpoint; an audit of the query log for queries with no `tenant_id` predicate | Cross-tenant data exposure | NFR-SEC-001 | One query builder adds `tenant_id = ?` from the session, never from the request (02-high-level §8). Row policies as a second layer, keyed on a per-query tenant setting the query API sets from the session (P20) | Fix the code path; review the query log for the exposure window | A bug in the row-policy setup itself | Integration test: every endpoint, called with tenant A's session, returns nothing of tenant B's. Fault injection: remove the filter from one query. Pass: the row policy returns no rows from tenant B |
| QA-3 | **A read path skips dedup** | A new endpoint or query written without `LIMIT 1 BY` | The duplicate-insert test (ADR-0004 §6.4) | Spans shown twice; wrong span counts | FR-PRC-004 | The query builder applies `LIMIT 1 BY` on span and score reads (ADR-0004 §4.3); the CI test covers every endpoint | Fix the query | An endpoint added without being added to the test | CI: insert each span 3 times (same batch, separate batches, two shards). Pass: every endpoint returns each span once |
| QA-4 | **ClickHouse unavailable or very slow** | Node loss (QS-2) or overload (QS-5). Keeper loss alone doesn't stop reads (QS-3) | API error rate and latency; open circuit-breaker count | All UI traffic | NFR-AVL-001 (query 99.5%), NFR-PERF-006 | Deadlines on every query (P15); a circuit breaker that returns 503 quickly instead of queuing requests; reads from any healthy replica; long-range queries shed first (§7.2) | Automatic when ClickHouse recovers | A full outage means no queries; the data is safe in Kinesis and S3 | Stop all ClickHouse nodes in staging under UI load. Pass: the API answers 503 within 1 s; no thread or connection exhaustion; normal service within 1 min of restore |

### 3.9 Scores API

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| SC-1 | **Score burst** | An eval job scoring thousands of traces in a tight loop | Scores/s per tenant; async insert queue size; parts on `scores` | Other tenants' score writes; part count on `scores` | NFR-ISO-001, NFR-PERF-005 | Per-tenant rate limit on the Scores API, plus a batch endpoint for eval jobs (P21). Async inserts batch on the server (ADR-0001 §5.2) | Automatic: 429 + `Retry-After`; clients retry with the same `score_id` | None beyond the rate-limit tuning | One tenant posts 5,000 scores/s for 10 min. Pass: it gets 429 above its limit; other tenants' score p99 unchanged; parts on `scores` stay under the alert threshold |
| SC-2 | **Score for a trace that isn't queryable yet** | An eval job scores a trace seconds after exporting it, inside the ≤ 2 min freshness window; or the trace ID is wrong | Scores whose trace never appears (a daily count per tenant) | Before: the tenant got 404 and had to retry. Now: none. A score for a wrong trace ID is kept silently until TTL | FR-ING-007 | No existence check: the Scores API stores any score for the tenant and returns 201 (200 for a repeated `score_id`). The score joins its trace when the trace arrives; unmatched scores expire with the 14-day TTL (P13) | None needed | A tenant with a typo in its trace IDs gets no error; the daily count is the only signal | Export a trace and post a score for it within 1 s. Pass: 201; once the trace is queryable, the score shows with it and works as a search filter |
| SC-3 | **Score inserts fail** | ClickHouse read-only (QS-3) or overloaded (QS-5) | Scores API 5xx rate; async insert errors | All score writes during the outage | NFR-AVL-001 | `wait_for_async_insert = 1`, so nothing is acknowledged before it's written. 503 + `Retry-After`; retries are idempotent on `score_id` | Automatic when ClickHouse recovers; clients retry | Eval jobs without retries lose scores, which were never acknowledged | Make ClickHouse read-only for 5 min while posting scores. Pass: every acknowledged score is stored once; failed ones got 503 + `Retry-After` |

### 3.10 Tenant config store (Postgres)

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| PG-1 | **Primary down** | Instance or AZ failure; storage full | Database health; failover events; gateway config refresh errors | Writes fail: sign-ups, new keys, tier and price changes. Ingest and queries continue from caches (GW-7) | NFR-AVL-001 | Multi-AZ primary and standby with automatic failover. Gateways and APIs serve from cached config | Automatic failover, about 1–2 min | Changes made during failover must be retried by the admin UI | Force a failover at design load. Pass: no ingest or query errors; a key created right after failover works within one refresh interval |
| PG-2 | **Config reload stampede after a mass restart** | A full deploy, AZ recovery or scale-out starts many gateways together, and each loads every tenant, key and price at once | Postgres CPU and connections; gateway time-to-ready | Postgres overloaded; gateways stay unready, so the remaining ones overload (a cascade, §6.4) | NFR-AVL-001, NFR-AVL-003 | Gateways start from a config snapshot (a file in S3, refreshed every minute), then refresh incrementally with jitter, from the read replica (P23). Rolling deploys | Automatic | A gateway starts with config up to a minute old | Restart every gateway at once at design load. Pass: Postgres CPU < 70%; every gateway ready within 60 s; no ingest errors beyond the restart itself |
| PG-3 | **Wrong config pushed** | A price entered 10× too high or low; a limit set to zero | Anomaly alert on cost per token by model; per-tenant 429 spikes after a config change | Wrong cost for every tenant using that model, or a tenant blocked | NFR-CST-001 | Validation on edits (price ranges, non-zero limits); a second reviewer for price changes; prices versioned (FR-PRC-001). A recompute job rebuilds cost in `usage_requests` from tokens for the affected window, and the rollup reruns (P26) | Fix the price and run the recompute job | Mistakes older than the `usage_requests` TTL (7 days) can't be recomputed | In staging, push a price 10× too high for 1 h. Pass: the anomaly alert fires; after the fix and recompute, `usage` matches the correct prices |

### 3.11 UI

| ID | Failure | Cause | Detection | Blast radius | NFR at risk | Mitigation | Recovery | Residual risk | Test scenario |
|---|---|---|---|---|---|---|---|---|---|
| UI-1 | **Broken UI release or CDN outage** | A bad bundle; a CDN incident; wrong cache headers | Synthetic browser check (open a trace, run a search) every minute; client error reports | Every user of the UI. Ingest is unaffected | NFR-AVL-001 (query) | Versioned, immutable assets; staged rollout; one-step rollback | Roll back the release | A CDN-wide outage is outside our control | Release a bundle that throws on load to staging. Pass: the synthetic check fails within 2 min; rollback restores it within 10 min |
| UI-2 | **Backend partly degraded and the UI hides it** | Rollup stale (RU-1), payload objects missing (OS-4), freshness lag (§6.2), queries shed (§7.2) | The UI reports which degraded states it showed | Users read stale or incomplete data as if it were complete | FR-QRY-004 | The UI shows degraded state explicitly: "cost data as of HH:MM", "message unavailable", "new traces delayed by ≈ N min", "search temporarily limited" (P25) | Indicators clear automatically | A degraded state the API doesn't report | With the rollup stopped and one payload object deleted, open the usage page and that span. Pass: both show the right indicator |

### 3.12 Compaction job

Not built. ADR-0001 chose ClickHouse, which merges inserted parts itself, so the file-compaction job in 02-high-level §2 exists only in the file-based shape that was rejected. Its failure modes (compaction falling behind, too many small files, a failed atomic swap) become ClickHouse merge failures: QS-1 and QS-4.

## 4. Coverage matrix

Every component in 02-high-level §2, plus the usage rollup from ADR-0004.

| Component (02-high-level §2) | Rows | Count | Requirements most at risk |
|---|---|---|---|
| Gateway | GW-1 to GW-7 | 7 | NFR-ISO-001/002, NFR-PERF-004, NFR-AVL-001/002 |
| Quota counter store (Redis) | QC-1 to QC-3 | 3 | NFR-ISO-004 |
| Tenant config store (Postgres) | PG-1 to PG-3, GW-7 | 4 | NFR-AVL-001, NFR-CST-001 |
| Stream (Kinesis) | KS-1 to KS-3 | 3 | NFR-AVL-001/002, NFR-PERF-004 |
| Consumer workers | WK-1 to WK-6 | 6 | NFR-PERF-005, NFR-AVL-002 |
| Object storage (S3) | OS-1 to OS-4 | 4 | NFR-AVL-001/002, FR-STO-001 |
| Compaction job | Not built (§3.12); see QS-1, QS-4 | 0 | — |
| Query store (ClickHouse) | QS-1 to QS-7 | 7 | NFR-PERF-005/006, NFR-AVL-002, NFR-CST-001 |
| Query API | QA-1 to QA-4 | 4 | NFR-PERF-006, NFR-SEC-001 |
| Scores API | SC-1 to SC-3 | 3 | FR-ING-007, NFR-AVL-001 |
| UI | UI-1, UI-2 | 2 | NFR-AVL-001, FR-QRY-004 |
| Usage rollup (ADR-0004, not yet in §2) | RU-1, RU-2 | 2 | NFR-CST-001 |

## 5. Scenario index

| Scenario | Rows | Deep dive |
|---|---|---|
| Hot tenant at 10× rate limit | GW-1 | — |
| Pro tenant at 50 MB/s | GW-2, WK-4 | — |
| Retry storms | GW-3, KS-2, PG-2 | §6.4 |
| Out-of-order spans | WK-5 | — |
| Client clock skew in span timestamps | GW-6 (server clocks: QC-3) | — |
| Worker crash and replay | WK-1, WK-6 | — |
| Kinesis throttling | KS-1 | — |
| One AZ lost | GW-4, QC-1, WK-1, QS-2, QS-3, PG-1 | §6.1 |
| ClickHouse outage and backlog replay | QS-3, WK-3, KS-3, RU-1, RU-2, SC-3 | §6.2 |
| Platform at 1.5× capacity | GW-1, GW-3, QS-5 | §6.3 |
| Noisy query neighbour | QA-1 | — |
| Score before its trace is visible | SC-2 | — |

## 6. Deep dives

Each walks one large scenario through every component, using the rows above.

### 6.1 One AZ lost

**Setup:** three AZs; peak load (336 MB/s); 7 gateways, 17 workers; ClickHouse with 2 replicas per shard in different AZs (P19); Keeper with one node per AZ; Redis and Postgres primaries with standbys in another AZ.

| Time | What happens | Automatic response |
|---|---|---|
| 0 s | AZ-a goes dark. Requests in flight on its gateways fail without an ack. Its workers stop. ClickHouse replicas in AZ-a are gone. If Redis or Postgres has its primary there, failover starts | Exporters retry unacknowledged requests (GW-4) |
| 10–30 s | Load-balancer health checks remove AZ-a gateways. ≈ 5 gateways carry ≈ 67 MB/s each: above the 50 MB/s target, below the ≈ 100 MB/s ceiling (HL-A2). KCL leases from lost workers expire after ≈ 10 s and move: ≈ 11 workers at ≈ 30 MB/s, below ≈ 40 MB/s | Autoscaling starts gateways and workers in the other AZs, from the config snapshot (P23) |
| 30–60 s | Inserts to shards that lost a replica fail `insert_quorum = 2` | Workers drop to quorum 1 and log the window (P19). Keeper keeps quorum with 2 of 3 nodes (QS-3). Redis fails over (QC-1); rate limits use limit ÷ N meanwhile |
| 1–2 min | Postgres finishes failing over (PG-1); gateways ran on cached config throughout (GW-7) | — |
| 1–5 min | New gateways and workers are serving. Shards with one replica serve all reads, so searches are slower | Long-range queries are shed first if latency burns its SLO (§7.2) |
| Hours later | AZ-a returns | Replicas fetch missing parts; quorum goes back to 2; the window closes |

**Tenants see:** up to ≈ 1 min of 503s and timeouts that exporter retries absorb; a freshness bump of about a minute; slower searches until capacity is back.

**Requirements:** NFR-AVL-002 holds: acknowledged data is in S3 and Kinesis, both multi-AZ; ClickHouse writes before the failure reached two AZs; during the quorum-1 window, `raw/` re-drive covers a second failure. Ingest RTO is about a minute (NFR-AVL-003: 15 min). RPO 0.

### 6.2 ClickHouse stops accepting inserts for 30 minutes

**Setup:** Keeper loses quorum at average load (84 MB/s). Replicated tables go read-only (QS-3). Reads still work.

| Time | What happens | Automatic response |
|---|---|---|
| 0 | Inserts fail. Ingest acks are unaffected: they need only S3 and Kinesis | Workers retry with backoff, don't checkpoint, and stop reading (WK-3). Score writes get 503 + `Retry-After` (SC-3). The rollup fails (RU-1) |
| 1 min | Iterator age passes 1 min | Warning alert. The UI starts showing "new traces delayed" (P25) |
| 15 min | Iterator age passes 15 min | Page. Operator works on Keeper |
| 30 min | Keeper quorum restored. Backlog ≈ 30 min × 84 MB/s ≈ 150 GB, held as references in Kinesis and objects in S3 | Workers scale up and drain with 60 s flushes (fewer, bigger parts), capped so query latency holds (P12) |
| 30–60 min | Draining at ≈ 2× average (≈ 170 MB/s, net ≈ 85 MB/s) clears the backlog in ≈ 30 min. Duplicates from replays are absorbed (ADR-0004) | The rollup's next run rewrites the affected days (RU-1). Score writes resume |
| ≈ 60 min | Freshness back under 120 s | Alerts clear |

**Tenants see:** ingest works throughout. New traces stop appearing for about 30 minutes, then catch up; the oldest wait ≈ 35 min, within NFR-AVL-003's 1 h during replay. Existing traces stay searchable. Score writes fail for 30 minutes, then succeed on retry. Cost reports are stale until the rollup runs.

**If it lasts longer:** past ≈ 1 h, freshness exceeds the replay bound, and §7.2 flips: ingest drains at full rate and queries are shed. Past 24 h, records expire (KS-3); the gap is re-driven from `raw/` (P9), and the rollup is rerun for those days (RU-2).

### 6.3 Platform at 1.5× capacity

**Setup:** offered ingest is 1.5× what the current fleet can serve (NFR-ISO-003): a launch day when many tenants peak together, plus a few over-quota tenants. Autoscaling needs several minutes to catch up, or the fleet is already at its maximum.

| Step | Trigger | What is shed | Who notices |
|---|---|---|---|
| 0 | Always on | Over-limit traffic (429); over-quota traffic sampled 1-in-10 | Tenants above their limit or quota |
| 1 | Gateway fleet in-flight bytes > 80% for 1 min | Over-quota sampling tightens to 1-in-100, then to none kept (P17) | Over-quota tenants only |
| 2 | Still above 80% | Bursts trimmed to the steady rate | Tenants bursting above their steady rate |
| 3 | In-flight cap reached on an instance | Within-quota tenants above their fair share of in-flight bytes get 503 + jittered `Retry-After` (P18) | The largest senders; small tenants keep their share |
| 4 | ClickHouse insert pressure from the extra admitted load | Freshness, not queries: P12 lengthens flushes, then lets Kinesis buffer | Everyone sees new traces a little later |
| Exit | Autoscaling catches up, or load falls | Steps are undone in reverse order, each after 5 min below its trigger | — |

**Requirements:** NFR-ISO-003 holds: over-quota and burst traffic is shed before anyone within quota, and within-quota tenants keep their fair share with no acknowledged data lost. Nothing is acknowledged and then dropped.

### 6.4 Retry storm after a Kinesis outage

**Setup:** Kinesis rejects writes for 10 minutes at peak (KS-2). Thousands of exporters queue spans and retry with backoff.

**Without the mitigations, it cascades** (SRE, "Addressing Cascading Failures"):
1. On recovery, retries and every queued backlog arrive at once: several times normal load.
2. Gateways slow down; requests time out; exporters retry sooner; load climbs further.
3. Busy gateways fail their health checks, the load balancer removes them, and the rest take their traffic.
4. Replacements start cold, all load config from Postgres at once (PG-2), and fail readiness too.
5. The fleet collapses while load is still above normal.

**With them:**

| Time | What happens | Mitigations in play |
|---|---|---|
| 0–10 min | Every request gets 503 + jittered `Retry-After` (1–10 s). Exporters queue spans and back off | P3; KS-2 |
| 10 min | Kinesis is back. Offered load jumps | Requests over the in-flight cap get 503 from headers alone, without reading the body (P2). Retries are spread by jitter (P3). Each tenant's retries still pass its rate limit (GW-1) |
| 10–15 min | Gateways at full but stable load; health checks pass, because they check liveness, not load (P14). Autoscaled instances start from the config snapshot (P23). Gateways retry Kinesis and S3 only inside the ack deadline; the load balancer never retries (P4) | P2, P4, P14, P23 |
| ≈ 15 min | Exporter queues drain; load returns to normal | — |

**Tenants see:** 10 minutes of 503s, then a few minutes of slow or rejected requests while retries drain. Exporters whose queues overflowed dropped spans. Those were never acknowledged, so this is within NFR-AVL-002, but tenants see gaps for those minutes.

**Pass criteria:** the GW-3 test (ack p99 back under 500 ms within 5 min of recovery; no gateway crash; zero acknowledged loss).

## 7. Degradation order

Two resources can saturate: gateway admission (ingest volume) and ClickHouse (inserts and queries share it). Each has its own order. Both follow one rule: shed the cheapest-to-lose work first, and never lose acknowledged data.

### 7.1 Gateway fleet saturated

| Order | Shed | Lever | Undone when |
|---|---|---|---|
| 1 | Traffic over the rate limit | 429 + `Retry-After` (always on) | — |
| 2 | Over-quota traffic | Sampling 1-in-10 → 1-in-100 → none kept (P17) | Fleet in-flight < 70% for 5 min |
| 3 | Bursts | Token-bucket bursts trimmed to the steady rate | Same |
| 4 | Within-quota tenants above their fair share | 503 + jittered `Retry-After` for the excess (P18) | Same |
| 5 (last) | Everyone | 503 + jittered `Retry-After` from headers alone (P2) | Load falls below capacity |

### 7.2 ClickHouse saturated

Ingest gives way before queries, because Kinesis can hold ingest for 24 h and a user's query can't wait.

| Order | Shed or delayed | Lever | Who notices |
|---|---|---|---|
| 1 | Batch work | Rollup interval stretched from 5 to 30 min; re-drives and backfills paused (P27) | Cost reports a little staler |
| 2 | Ingest freshness and score writes | Workers lengthen flushes to 60 s and cap their drain rate, then stop reading; Kinesis buffers. Score writes wait longer in async inserts, then get 503 + `Retry-After` (P12) | New traces appear later, up to p99 1 h |
| 3 | Expensive queries | Long-range searches and cost aggregates get tighter limits, then 503 (P16) | Users running broad searches |
| 4 | Payload reads | Opening prompts and completions gets tighter limits, then 503 | Users opening spans |
| 5 (last) | Trace list and trace by ID | Fail only when ClickHouse is down (QA-4) | Everyone |

**The order flips** when the oldest unprocessed record passes 1 h (NFR-AVL-003's replay bound). Ingest then drains at full rate and queries are shed from step 3 upward, because the 24 h Kinesis retention is a hard limit on data loss (KS-3).

### 7.3 Never shed

- **Acknowledged data.** Nothing is acknowledged before it's durable, and nothing acknowledged is dropped (NFR-AVL-002).
- **ClickHouse merges and TTL drops.** Starving them causes too many parts (QS-1) and full disks (QS-4), which turn a slowdown into an outage.
- **Health checks.** They report liveness only; overload is answered with 503, never by failing health checks (P14).

## 8. Design changes from this document

Each still has to be folded into the document named in the last column.

| # | Change | Rows | Status | Lands in |
|---|---|---|---|---|
| P1 | Per-request (L7) load balancing for gRPC and a server-side max connection age | GW-2 | Accepted 2026-12-12 | 02-high-level §2 |
| P2 | Per-instance in-flight bytes cap: 503 before reading the body | GW-3, GW-4 | Accepted 2026-12-12 | 02-high-level §2, §7.1 |
| P3 | Jittered `Retry-After` on 429 and 503 | GW-3, KS-2 | Accepted 2026-12-12 | 02-high-level §7.1 |
| P4 | Retry at one layer: gateway retries inside the ack deadline, load balancer never retries | GW-3, KS-1 | Accepted 2026-12-12 | 02-high-level §5.1 |
| P5 | Parallel S3 and Kinesis writes; retry slow S3 PUTs | GW-5, OS-1 | Accepted 2026-12-12 | ADR-0002 §5.1 |
| P6 | Trace lookup range = the trace's own `[min start_time, max end_time]` from `traces`, not ± 1 h | GW-6 | Accepted 2026-12-12 | 02-high-level §5.2, ADR-0002 §5.4 |
| P7 | Quota: extrapolate from last known share while Redis is down; keep unsent deltas and replay them | QC-1 | Accepted 2026-12-12 | 02-high-level §2 |
| P8 | Quota counters keyed by date with a 48 h TTL; no reset job | QC-3 | Accepted 2026-12-12 | 02-high-level §2, §6 |
| P9 | Re-drive tool for `raw/` objects over a time window | KS-3, WK-2, QS-2 | Accepted 2026-12-12 | New runbook |
| P10 | Dead-letter prefix `dlq/` after N attempts; grace period for missing objects | WK-2 | Accepted 2026-12-12 | 02-high-level §2 |
| P11 | `session_id` and `user_id` in `traces` from any span that has them, not only the root | WK-5 | Accepted 2026-12-12 | ADR-0004 §4.2 |
| P12 | Under ClickHouse pressure, ingest gives way first: longer flushes, a capped drain rate, then workers stop reading. Flips after 1 h of backlog | QS-1, QS-5, §6.2, §7.2 | Accepted 2026-12-15 | 02-high-level §5.1, ADR-0004 §4.1 |
| P13 | Scores API: no trace existence check; scores for traces not seen yet are stored and join later; 404 removed from the contract | SC-2 | Accepted 2026-12-15 | 02-high-level §5.3, §7.3 |
| P14 | Health checks report liveness only; overload is answered with 503 | §6.4, §7.3 | Proposed | 02-high-level §2 |
| P15 | Deadlines passed from the query API to ClickHouse (`max_execution_time`); a circuit breaker fails fast when ClickHouse is down | QA-1, QA-4 | Proposed | 02-high-level §5.2 |
| P16 | Per-tenant query admission: concurrent-query cap, `max_execution_time`, `max_memory_usage`, `max_rows_to_read`, maximum time range | QA-1, §7.2 | Proposed | 02-high-level §8 |
| P17 | Overload sampling ladder for over-quota tenants: 1-in-10 → 1-in-100 → none kept | §6.3, §7.1 | Proposed | 02-high-level §2 |
| P18 | Fair-share admission at the gateway when saturated | §6.3, §7.1 | Proposed | 02-high-level §2, §8 |
| P19 | 2 replicas per shard in different AZs, `insert_quorum = 2`; quorum 1 with a logged window while a replica is down (self-hosted) | QS-2, §6.1 | Proposed | ADR-0004 §4.1, managed vs self-hosted decision |
| P20 | Row policies keyed on a per-query tenant setting set by the query API | QA-2 | Proposed (verify on ClickHouse) | 02-high-level §8 |
| P21 | Per-tenant rate limit and a batch endpoint on the Scores API | SC-1 | Proposed | 02-high-level §7.3 |
| P22 | `usage_requests` TTL 3 → 7 days; the re-drive runbook reruns the rollup for every day it touched | RU-1, RU-2 | Proposed | ADR-0004 §4.2 |
| P23 | Gateways start from a config snapshot in S3, then refresh incrementally with jitter from the Postgres read replica | PG-2, §6.1, §6.4 | Proposed | 02-high-level §2 |
| P24 | Lifecycle rules in infrastructure code with build-time checks; alarms on KMS key disable or scheduled deletion | OS-2, OS-3 | Proposed | 02-high-level §2, ADR-0002 |
| P25 | UI shows degraded states: stale cost data, unavailable messages, delayed traces, limited search | UI-2, §6.2 | Proposed | 02-high-level §2 |
| P26 | Price-change validation, and a recompute job for cost in `usage_requests` | PG-3 | Proposed | 02-high-level §2 |
| P27 | Batch work (rollup, re-drives, backfills) is the first thing paused under ClickHouse pressure | §7.2 | Proposed | 02-high-level §2 |

## 9. Follow-ups

- [ ] Fold P1–P27 into 02-high-level and the ADRs (§8), once P14–P27 are accepted.
- [ ] 02-high-level §2: add the usage rollup as a component; mark the compaction job as not built.
- [ ] ADR-0001 §6.4, ADR-0002 §6.4, ADR-0004 §6.4: tick their 03-failure-modes items.
- [ ] Decide managed vs self-hosted ClickHouse: it decides whether P19, QS-2 and QS-3 apply as written.
- [ ] Verify on ClickHouse: row policies using a per-query setting (P20); settings-profile limits per tenant (P16).
- [ ] Monitoring: one dashboard per component with the detection signals above; alert thresholds reviewed after the load tests.
- [ ] Load-test plan: collect every test scenario into one plan, ordered by NFR, and add the four deep dives as game days.
- [ ] Gateway sizing: add the cost of rejected traffic (TLS, inbound bandwidth) for Q5.

## 10. References

- Kleppmann, *Designing Data-Intensive Applications*, Ch. 8, "Unreliable Clocks": time-of-day vs monotonic clocks, clock skew, why not to order or expire data by client timestamps.
- Beyer et al., *Site Reliability Engineering*, "Handling Overload": per-customer limits, cheap rejection, retry budgets, retrying at one layer only.
- Beyer et al., *Site Reliability Engineering*, "Addressing Cascading Failures": load shedding and graceful degradation, deadlines, health checks under load, slow startup and cold caches, removing batch load first.
- OpenTelemetry, OTLP specification: retryable responses (429, 503) and `Retry-After` / `RetryInfo`.
- AWS, Kinesis Data Streams: shard limits, `PutRecords` partial failures, iterator age, retention. KCL: lease failover and checkpointing.
- AWS, S3: request-rate guidelines, lifecycle rules, Bucket Keys for SSE-KMS. KMS: key deletion waiting period.
- ClickHouse docs: replication and `insert_quorum`, ClickHouse Keeper, parts thresholds, TTL, row policies, settings profiles and quotas.

## 11. Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-12 | Hossam Hosny | Part 1: gateway, quota counter store, Kinesis, consumer workers; scenario index; proposed design changes P1–P11 |
| 2026-12-12 | Hossam Hosny | Accepted P1–P11 |
| 2026-12-15 | Hossam Hosny | Part 2: S3, ClickHouse, usage rollup, query API, Scores API, Postgres, UI, compaction job (not built); coverage matrix; deep dives; degradation order; P12–P13 accepted, P14–P27 proposed |
