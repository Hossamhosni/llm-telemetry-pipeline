# ADR-0003 — Partition keys and hot-tenant isolation

| | |
|---|---|
| **Status** | Accepted |
| **Owner** | Hossam Hosny |
| **Date** | 2026-12-05 |
| **Deciders** | Hossam Hosny |
| **Related docs** | [01-requirements.md](../../01-requirements.md) (C1, FR-ING-003, FR-PRC-004, NFR-ISO-001–004, Q5), [02-high-level.md](../../02-high-level.md) (§3, §5.1, §6, §8, HQ3, HQ7), [ADR-0001](0001-storage-engine.md), [ADR-0002](0002-large-payloads.md) |
| **Supersedes / superseded by** | — |

## 1. Context

This ADR picks one partitioning key per layer (Kinesis, S3, ClickHouse) and decides how the gateway limits a tenant across instances (HQ7). Each choice is justified separately.

**What changed since 02-high-level §3.** The tenant-salted stream key (`tenant_id#(hash mod k)`) was proposed for two reasons:

1. **To limit the file count.** With per-tenant buffers, the stream key decided how many files each worker wrote. ADR-0001 removed that: workers make one ClickHouse insert across all tenants.
2. **To avoid hot shards on bytes.** ADR-0002 removed that too. Kinesis now carries only references (< 1 KB), so even a Pro tenant at 50 MB/s is ≈ 50–200 records/s, well under a shard's 1,000 records/s.

**What can still overload.** The work behind each reference can: GET the object, decode it, split messages, insert. A KCL shard is read by exactly one worker, and a worker handles ≈ 20 MB/s (HL-A1). A Pro tenant at 50 MB/s pinned to one shard would be 2.5× one worker's capacity. Every tenant sharing that shard would then fall behind on freshness. **Isolation at the stream layer therefore means spreading one tenant's bytes across workers.**

**Load and constraints:**

| Input | Value | Source |
|---|---|---|
| Average / peak ingest | ≈ 84 / 336 MB/s | NFR-PERF-001 |
| Rate limits | Normal 5 MB/s, Pro 50 MB/s | C1 |
| Hot-tenant scenarios | Normal tenant offering 10× its limit while over quota; Pro tenant at its full 50 MB/s | NFR-ISO-001, NFR-ISO-002 |
| Targets for other tenants | Freshness p99 ≤ 5 min, ack p99 ≤ 500 ms, zero acknowledged spans lost | NFR-ISO-001 |
| Worker capacity | ≈ 20 MB/s (50% of ≈ 40 MB/s) | HL-A1 |
| Workers at average / peak | ≈ 5 / 17 | 02-high-level §3 |
| Kinesis shard limits | 1 MB/s or 1,000 records/s written; one KCL worker per shard | AWS quota, KCL |
| Gateway instances at peak | ≈ 7 | 02-high-level §3 |

## 2. Decision drivers

1. No single tenant can push any shard, worker or ClickHouse node past its capacity (NFR-ISO-001, NFR-ISO-002).
2. Gateway limits are the first line of isolation and are accurate across instances (FR-ING-003, NFR-ISO-004).
3. Dedup works (FR-PRC-004): duplicates must meet where dedup happens.
4. Tier changes and resharding need no data migration and no coordinated key change.
5. Simplicity: no per-tier parameters unless they earn their place.

## 3. Options and comparison

### 3.1 Kinesis partition key

A record is one request: one S3 object holding the kept spans of many traces (ADR-0002).

| Key | Spread of one tenant's bytes | Retries land on the same shard? | Tier upgrade / resharding | Verdict |
|---|---|---|---|---|
| Random | Even across all workers | No | Nothing to do | Good spread, no locality |
| `trace_id` | Not usable: a record holds many traces, so it would have to be split per trace | — | — | Rejected |
| `tenant_id` | One worker. A Pro tenant at 50 MB/s overloads it | Yes | Nothing to do, but hot shards | Rejected (NFR-ISO-002) |
| `tenant_id#(hash mod k)`, k per tier | k workers. Pro needs k ≥ 3–4 | Only with a deterministic salt | k changes on a tier upgrade. Harmless, since no per-tenant ordering is needed | Works, but the per-tier k buys nothing now that inserts cross tenants |
| **Digest of the request body** | Even across all workers | **Yes**: an exporter retry resends the same bytes | Nothing to do | **Chosen** |

This is DDIA's hot-spot advice ("Skewed Workloads and Relieving Hot Spots"): add a random component to a hot key. Here no key needs to be shared at all. Nothing downstream reads by tenant from the stream, and nothing needs per-tenant ordering. So the key can be fully spread, as long as it stays deterministic.

### 3.2 S3 key layout

| Layout | Hot spots | Delete a tenant's raw data | Verdict |
|---|---|---|---|
| Date first: `raw/{date}/{tenant_id}/…` | All current writes go into one key range | Per date, then per tenant | Rejected |
| **Tenant first: `raw/{tenant_id}/{date}/…`** | Writes spread across tenant prefixes | Delete one prefix | **Chosen** |
| Hash bucket first: `raw/{hash(tenant) mod 64}/{tenant_id}/…` | Most even | Delete one prefix (inside its bucket) | Not needed at our rate |

S3 handles ≈ 3,500 PUT/s per prefix and splits busy prefixes on its own. The whole platform is a few hundred PUT/s on average. One Pro tenant is ≈ 50–200 PUT/s. Hash buckets would only matter at ~10× our request rate.

### 3.3 ClickHouse partition and sharding keys

**Partition key** (data within one node):

| Option | Partitions over 14 days | Verdict |
|---|---|---|
| `toDate(received_at)` | 14 per table | **Chosen** (as in ADR-0001) |
| `(tenant_id, toDate(received_at))` | ≈ 70,000 per table, far beyond what ClickHouse handles well | Rejected. Tenant locality comes from `ORDER BY`, which already starts with `tenant_id` |

**Sharding key** (which node a row goes to, through Distributed tables):

| Option | Dedup (ReplacingMergeTree merges only within a shard) | One tenant's load | Trace lookup | Verdict |
|---|---|---|---|---|
| `rand()` | **Broken**: a retried span can land on a different shard and never merges with its original | Even | Every shard | Rejected |
| `tenant_id` | Works | **Hot node**: each Pro tenant on one shard | One shard | Rejected (NFR-ISO-002) |
| **`cityHash64(tenant_id, trace_id)`** | Works: every copy of a span goes to the same shard | Even | One shard (`tenant_id` and `trace_id` are both in the query) | **Chosen** |

### 3.4 Gateway rate limiting across instances (HQ7)

| Option | Accuracy | Latency / dependencies | Verdict |
|---|---|---|---|
| Per-instance share (limit ÷ N) | Wrong with gRPC: long-lived connections pin a tenant to one gateway, which then admits only 1/N of the limit | None | Rejected as the main mode; kept as the fallback |
| Shared Redis token bucket on every request | Exact | A Redis round trip on every request. Redis outage = ingest outage | Rejected |
| Load-balancer affinity (tenant → one gateway) | Exact while the instance count is stable | Needs tenant-aware routing. One gateway carries a Pro tenant's full 50 MB/s | Rejected |
| **Local bucket, synced through Redis every ~1 s** | Within ≈ 1 s of the limit (the burst allowance in FR-ING-003) | No Redis call on the request path | **Chosen** |

## 4. Decision

### 4.1 Kinesis: request digest key, shards ≥ workers

- **Partition key.** SHA-256 of `tenant_id` + the request body as received, in hex. Kinesis hashes the partition key again to pick a shard, so records spread evenly.
- **Shard count.** Shards ≥ the maximum number of autoscaled workers, because each shard is read by one worker. Run a **fixed ≈ 32 shards** (≈ $350/month at list price) and scale workers between ≈ 5 and 17. At low load each worker holds several shards. This avoids routine resharding.
- **No per-tier k.** A tier upgrade changes nothing in the stream.
- **Retry locality.** An exporter retry resends the same bytes, so it gets the same digest, the same shard and the same worker. Dedup doesn't depend on this: ADR-0004 makes every table idempotent, and rejected a per-shard digest cache on top of it.

### 4.2 S3: tenant first

- **Raw objects:** `raw/{tenant_id}/{yyyy-mm-dd}/{digest}.pb.zst`. Using the digest as the object name makes a retry overwrite the same object with the same bytes, instead of creating a second copy.
- **Large-message objects** (ADR-0002): `payloads/{yyyy-mm-dd}/{worker_id}/{batch_id}.zst`. These mix tenants, but there is only one per worker flush (a few PUT/s), so the date-first prefix is not a hot spot. A tenant's data in them is removed only by the 14-day expiry (NFR-SEC-005).
- **No hash buckets.** Revisit if S3 returns `503 SlowDown` on `raw/`.

### 4.3 ClickHouse: partition by day, shard by trace

| Table | Partition key | Sharding key |
|---|---|---|
| `spans`, `traces`, `scores`, `payload_messages` | `toDate(received_at)` (`created_at` for `scores`) | `cityHash64(tenant_id, trace_id)` |
| `usage` | `toYYYYMM(day)` (longer retention, Q2) | `cityHash64(tenant_id)`. A small table; each tenant's usage stays on one shard |

- **Trace data stays together.** All rows of a trace, including its scores and payload messages, are on one shard. The score filter's `IN` subquery (ADR-0001 §5.2) and payload reassembly (ADR-0002 §5.4) run locally (`distributed_product_mode = 'local'`).
- **Trace lookups go to one shard** (`optimize_skip_unused_shards = 1`). Tenant-wide searches fan out to all shards and run in parallel. Both this and the local joins above assume rows are placed by the current sharding key; §5.3 covers the period after a shard is added, when that isn't true.
- **The key is set from day one,** even if launch runs a single shard, so adding shards later doesn't change the schema.

### 4.4 Gateway: local token buckets synced through Redis (closes HQ7)

- **Synced buckets.** Each gateway keeps a token bucket per tenant. Every ~1 s it sends each tenant's admitted bytes to Redis, as one pipelined round trip, and reads back the tenant's global rate. Its local allowance is the tenant's limit × this instance's share of the tenant's recent traffic, never below limit ÷ N. This is the same pattern as the quota counters (NFR-ISO-004).
- **Reject before reading the body.** The API key and bucket check use only the headers, with `Content-Length` (HTTP) or the message length (gRPC). Over-limit requests get 429 / `RESOURCE_EXHAUSTED` without the body being read or decoded.
- **If Redis is down, fall back to limit ÷ N.** N is the gateway group's current size. This can under-admit a tenant whose traffic is pinned to few instances, but never lets a Pro tenant reach N × 50 MB/s. Quota counting already continues on local counts (02-high-level §3).
- **Tier changes** take effect when the gateway refreshes its cached tenant config from Postgres. No key anywhere depends on the tier.

## 5. Hot tenants

### 5.1 How the requirements are met

- **NFR-ISO-001:** a Normal tenant offering 10× its rate limit is rejected at the gateway before its request bodies are read. Over-quota sampling then keeps 10% of the 5 MB/s it is allowed, so ≈ 0.5 MB/s reaches the stream. The digest key spreads that over all ≈ 32 shards, too little for any worker, shard or ClickHouse node to notice. Other tenants keep their freshness, ack latency and durability.
- **NFR-ISO-002:** a Pro tenant at its full 50 MB/s is admitted. The digest key spreads it to ≈ 1.6 MB/s per shard, ≈ 3 MB/s per worker at 17 workers, inside each worker's 50% headroom (HL-A1). `cityHash64(tenant_id, trace_id)` spreads its ClickHouse writes evenly across shards. No component runs hotter than its neighbours, so other tenants are unaffected.

### 5.2 Tier upgrade

When a tenant moves from Normal to Pro, its rate limit and quota change in Postgres, and gateways pick them up on their next config refresh. No partition key, shard count or table layout depends on the tier, so nothing else changes and no data moves.

### 5.3 Resharding

- **Kinesis.** The fixed ≈ 32 shards cover the worker range, so resharding (`UpdateShardCount`, which AWS rate-limits per day) happens only when capacity planning changes. KCL finishes a parent shard before reading its children. We don't rely on ordering, so splits and merges need no special handling. During a reshard, a retry may land on a different Kinesis shard from its original. That is harmless: the ClickHouse sharding key doesn't depend on the stream, so the retry still reaches the same ClickHouse shard, and ADR-0004's tables are idempotent.
- **ClickHouse.** Adding a shard sends new rows to all shards by the new weights. Existing rows are never rebalanced: they expire through the 14-day TTL. Until they do, rows are no longer placed by the current sharding key, which breaks both §4.3 optimisations:
  - **Trace lookups miss old traces.** `optimize_skip_unused_shards` sends a lookup to the shard the *new* layout picks, so a trace written before the change is not found. The ClickHouse docs state the setting assumes "the data is distributed by sharding key, otherwise a query yields incorrect result".
  - **Local joins miss rows.** With `distributed_product_mode = 'local'`, a trace's spans, scores and payload messages are matched only within one shard. A score or message written after the change can sit on a different shard from the trace's older rows.
  - **Copies of one span can sit on two shards** if a retry crosses the change. ReplacingMergeTree can't merge them, but ADR-0004's reads (`LIMIT 1 BY`, merged on the initiator) remove them.

  **Runbook for adding a shard:** set `optimize_skip_unused_shards = 0` and `distributed_product_mode = 'global'` for the query API, Scores API and usage rollup before the change. Keep them for 14 days plus the 24 h deletion lag (FR-STO-001), until TTL has removed every row placed under the old layout. During that time every trace lookup fans out to all shards, which is cheap with a handful of shards.

## 6. Consequences

### 6.1 Positive

- **No per-tier parameters.** Tier upgrades and downgrades touch only gateway config.
- **Even load by construction.** One tenant's bytes spread across every shard, worker and ClickHouse node, so isolation doesn't depend on tuning k.
- **Retry locality.** Identical retries meet on the same shard and worker, and overwrite the same S3 object.
- **Dedup-safe ClickHouse sharding.** Every copy of a span lands on the shard where ReplacingMergeTree can collapse it.
- **No Redis call on the request path** for rate limiting.

### 6.2 Negative

| Consequence | Impact | Mitigation |
|---|---|---|
| Shards are set by worker count, not Kinesis throughput | ≈ 32 shards when ≈ 3–5 would carry the records | ≈ $350/month. Fixed count avoids resharding |
| Every worker processes every tenant | A malformed request from one tenant can stall any shard | Poison records go to a dead-letter queue after N failed attempts (03-failure-modes) |
| Tenant-wide searches touch every ClickHouse shard | More fan-out per search as shards are added | Parallel execution. Per-tenant query limits in the query API (02-high-level §8) |
| Rate limiting is approximate | A tenant can exceed its limit by up to ≈ 1 s of traffic at sync boundaries | Within FR-ING-003's burst allowance |
| Redis outage tightens limits | Tenants pinned to few gateways are under-admitted (limit ÷ N) | Acceptable: errs on the side of isolation. Alert on it |
| Retries across a reshard miss locality | Duplicates reach different shards or nodes | ADR-0004: tables are idempotent and reads deduplicate across shards, so locality isn't needed |
| Adding a ClickHouse shard needs a 14-day transition | Trace lookups and trace-level joins fan out to every shard until the old layout expires | Runbook in §5.3. Shards are added rarely; plan capacity ahead |

### 6.3 Harder later

- **Per-tenant stream isolation** (e.g. a dedicated shard or stream for one very large customer) would need a second key scheme. Not needed at C1 limits.
- **Rebalancing ClickHouse data** after adding shards is not planned. It relies on TTL expiry, so a new shard takes up to 14 days to reach an even share of the data, and queries run without shard pruning for that time (§5.3).

### 6.4 Follow-up changes

- [ ] 02-high-level §3: remove the files/day rows and the "stream key decides the file count" note. Kinesis sized at ≈ 32 shards (≥ max workers).
- [ ] 02-high-level §5.1: partition key = request digest; S3 key `raw/{tenant_id}/{date}/{digest}`; rate-limit check before reading the body.
- [ ] 02-high-level §8: Kinesis row (digest key spreads every tenant). ClickHouse row (sharding by `cityHash64(tenant_id, trace_id)`). Gateway row (synced token buckets).
- [ ] 02-high-level §9: NFR-ISO-001 and NFR-ISO-002 point to §5.1 of this ADR.
- [ ] 02-high-level §10: close HQ3 and HQ7.
- [x] ADR-0004: dedup that tolerates retries across reshards (the per-shard digest cache was rejected).
- [ ] 03-failure-modes: Redis down (limit ÷ N), poison record on a shard (DLQ), S3 `503 SlowDown`, adding a ClickHouse shard (§5.3 runbook).
- [ ] Monitoring: iterator age per shard, bytes/s per worker, inserts/s per ClickHouse shard, under-admission while Redis is down.
- [ ] Load tests: NFR-ISO-001 and NFR-ISO-002 as specified, plus a tier upgrade during load.

## 7. References

- Kleppmann, *Designing Data-Intensive Applications*, Ch. 6, "Partitioning of Key-Value Data" and "Skewed Workloads and Relieving Hot Spots".
- AWS, Kinesis Data Streams: resharding a stream, `UpdateShardCount` limits, and KCL handling of parent and child shards.
- AWS, S3 performance guidelines: request rates per prefix.
- ClickHouse docs: Distributed table engine (sharding key) and [Distributed settings](https://clickhouse.com/docs/reference/settings/session-settings/distributed) (`optimize_skip_unused_shards`, `distributed_product_mode`).

## 8. Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-05 | Hossam Hosny | First version: request-digest stream key, tenant-first S3 layout, ClickHouse sharding by `(tenant_id, trace_id)`, synced gateway token buckets (HQ7) |
| 2026-12-07 | Hossam Hosny | Fixed §5.3: after a ClickHouse shard is added, `optimize_skip_unused_shards` and local joins miss rows placed under the old layout; added a 14-day runbook. Dropped the per-shard digest cache (ADR-0004) |
