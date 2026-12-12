# ADR-0004 — Delivery guarantees and deduplication

| | |
|---|---|
| **Status** | Accepted |
| **Owner** | Hossam Hosny |
| **Date** | 2026-12-07 |
| **Deciders** | Hossam Hosny |
| **Related docs** | [01-requirements.md](../../01-requirements.md) (FR-ING-006, FR-ING-007, FR-PRC-002, FR-PRC-004, FR-QRY-003, NFR-AVL-002, NFR-AVL-003, NFR-CST-001, NFR-PERF-006), [02-high-level.md](../../02-high-level.md) (§5.1, §6, §7.3), [ADR-0001](0001-storage-engine.md), [ADR-0002](0002-large-payloads.md), [ADR-0003](0003-partition-keys.md) |
| **Supersedes / superseded by** | — |

## 1. Context

The pipeline delivers at least once: the gateway acks after the Kinesis write (FR-ING-006), and workers checkpoint after the ClickHouse insert (02-high-level §5.1). Anything that fails between "written" and "recorded as written" is retried, so duplicates are normal. FR-PRC-004 requires that a span sent 3 times "appears once in queries and is counted once in cost".

**What earlier ADRs already settled:**

| Topic | Where |
|---|---|
| Idempotency key `(trace_id, span_id)`; `spans` is a ReplacingMergeTree | 02-high-level §6, ADR-0001 |
| Every copy of a span goes to one ClickHouse shard: `cityHash64(tenant_id, trace_id)` | ADR-0003 §4.3 |
| An exporter retry gets the same request digest, Kinesis shard and S3 object | ADR-0003 §4.1–4.2 |
| Payload messages are content-addressed, so repeated writes collapse | ADR-0002 §5.2 |
| Scores are idempotent on the client's `score_id`; the 200 for an existing one is best-effort | ADR-0001 §5.2 |

**What is still wrong.** Two tables count every inserted row, and merges never undo a count:

- **`traces`** (AggregatingMergeTree fed by a materialized view) sums tokens and cost per inserted span. A replayed span adds its cost twice.
- **`usage`** (SummingMergeTree) gets one record per request from the gateway, including sampled-out spans (FR-PRC-002). An exporter retry is a second request, so it bills twice. Usage can't be deduplicated by span, because sampled-out spans are never stored: its idempotency key has to be the request digest.

Also, ReplacingMergeTree collapses duplicates only when parts merge, at an unknown time, so a plain query can return a span twice.

**Where duplicates come from:**

| Source | What is duplicated | How often |
|---|---|---|
| Exporter retry after 503 (Kinesis retries exhausted) or a client timeout | The whole request (same digest) | Rare; on errors |
| Gateway `PutRecords` call that times out but was written | Records of one request | Rare |
| Worker crash after the insert, before the checkpoint | Up to one buffer (≤ 10 s) per shard | Per crash |
| Lease moved while a worker still has a buffer (scale-in, slow worker) | Up to one buffer per shard | Per rebalance |
| Retry during a Kinesis reshard or a ClickHouse shard addition | The whole request, possibly on another node | Rare |

## 2. Decision drivers

1. Zero acknowledged spans lost under single-node or single-AZ failure (NFR-AVL-002, RPO 0 in NFR-AVL-003).
2. A duplicate appears once in queries and is counted once in trace cost and tenant cost (FR-PRC-004, NFR-CST-001 ±5%).
3. Correct under every duplicate source above, including the rare ones, without relying on where a duplicate lands.
4. No coordination on the hot path: no extra round trip per request or per span.
5. Query latency targets still hold (NFR-PERF-006: trace by ID ≤ 2 s, cost aggregates ≤ 3 s).
6. Simplicity.

## 3. Options and comparison

### 3.1 Delivery guarantee

| Option | How | Verdict |
|---|---|---|
| At most once | Checkpoint before the insert | Rejected: a worker crash loses acknowledged spans (NFR-AVL-002) |
| Exactly-once inserts | Deterministic batch per Kinesis shard: `prepareCheckpoint()` records the batch end before the insert, the insert carries `insert_deduplication_token = (shard, first_seq, last_seq)`, and a new owner rebuilds the same batch from `pendingCheckpointSequenceNumber` (both confirmed in the KCL source). ClickHouse drops the repeated block | Rejected: covers only crash replay. Exporter retries are new Kinesis records and still duplicate. Forces one insert per Kinesis shard instead of one per worker flush, and adds rules around ClickHouse's dedup window |
| **At least once + idempotent tables** | Let duplicates reach storage and make every table absorb them. Reads deduplicate (DDIA Ch. 11, "Idempotence") | **Chosen**: one mechanism covers every source in §1 |

### 3.2 Where dedup happens

| Layer | What it catches | Verdict |
|---|---|---|
| Worker batch: drop repeated `(trace_id, span_id)` within one flush | Duplicates in the same ≤ 10 s buffer (most exporter retries on the same shard) | **Kept** as a cheap optimisation, not relied on |
| Worker cache of recent request digests per shard (ADR-0003 §4.1) | Exporter retries on the same shard within the cache's lifetime. Lost on crash or lease move | **Rejected**: retries are rare, and idempotent tables absorb them anyway |
| Storage merges (ReplacingMergeTree; "compaction" in ClickHouse) | Every duplicate on the same shard, eventually | **Kept**: bounds storage, but merge timing is unknown |
| Idempotent aggregates (§4.2, §4.3) | Duplicates in counts and sums, regardless of shard or timing | **Chosen** for `traces` and `usage` |
| Query time (`LIMIT 1 BY`, `GROUP BY`) | Unmerged duplicates, including copies on different shards | **Chosen** for every read |

### 3.3 `traces` summary

| Option | Correct under duplicates | Cost | Verdict |
|---|---|---|---|
| `sum` states (current) | No: replays add cost | Smallest | Rejected |
| **Set of `(span_id, tokens, cost)` per trace** (`groupUniqArray`) | Yes: a duplicate adds the same tuple to a set. States from different parts or shards merge into one set | ≈ 21 tuples ≈ 1 KB per trace, ≈ 2 GB/day | **Chosen** |
| No summary table: aggregate `spans` at query time | Yes (with `LIMIT 1 BY`) | Every trace list aggregates up to ≈ 4.5M spans for a Pro tenant. The Scores API loses its existence check table | Rejected |
| Periodic rebuild (refreshable view over `spans`) | Yes, between rebuilds | Re-reads 14 days of spans on every refresh; stale between them | Rejected |

`min`, `max` and "any value of the root span" are already idempotent: applying them to a duplicate changes nothing. Only the sums needed a new design.

### 3.4 Tenant usage

| Option | Correct under duplicates | Size / query cost | Verdict |
|---|---|---|---|
| `SummingMergeTree` per `(tenant, day, model)` (current) | No: a retried request is summed twice | Small | Rejected |
| One row per request, keyed by digest, kept 13 months | Yes | ≈ 300 requests/s (ADR-0003 §3.2) ≈ 26M requests/day ≈ 10B+ rows and hundreds of GB over 13 months. A Pro tenant's monthly report scans ≈ 500M rows, putting the 3 s target (NFR-PERF-006) at risk | Rejected |
| **One row per request for 3 days + idempotent daily rollup** | Yes: the rollup deduplicates by digest and rewrites whole days | ≈ 80M short-lived rows; reports read ≈ 30 rows per model per month | **Chosen** |

### 3.5 Read-time dedup

| Option | Across shards | Verdict |
|---|---|---|
| `FINAL` | No: runs per shard, so copies on two shards both survive | Rejected |
| **`LIMIT 1 BY <key>`, or `GROUP BY <key>` with `argMax`** | Yes: the initiator applies it after merging shard results | **Chosen** |

## 4. Decision

### 4.1 At least once, end to end

```mermaid
sequenceDiagram
    autonumber
    participant C as Exporter
    participant G as Gateway
    participant K as Kinesis
    participant W as Worker
    participant S3 as S3
    participant CH as ClickHouse
    C->>G: POST /v1/traces
    G->>S3: PUT raw/{tenant_id}/{date}/{digest}
    G->>K: PutRecords (partition key = digest)
    G-->>C: 200 only after both writes succeed
    Note over C,G: 503 or timeout means the exporter resends the same bytes
    W->>K: GetRecords (several shards per worker)
    W->>W: buffer ≤ 10 s, drop repeated (trace_id, span_id)
    W->>S3: PUT large messages (ADR-0002)
    W->>CH: INSERT payload_messages, then spans, then usage_requests
    Note over W,CH: acknowledged by replicas in two AZs
    W->>K: checkpoint each shard at its last record in the flush
```

- **The gateway acks only after S3 and Kinesis both succeed** (FR-ING-006, ADR-0002). Kinesis replicates across three AZs. On 503 or a timeout the exporter resends the same bytes.
- **Workers checkpoint only after the insert.** One flush holds records from several shards. After the inserts succeed, the worker checkpoints each shard at the last of its records in that flush. A crash or lease loss before that replays the records from the last checkpoint.
- **Insert order: `payload_messages`, then `spans`, then `usage_requests`.** A span is never visible before the messages it references. If any insert fails, the whole flush is retried; the parts that already succeeded become duplicates, which are harmless.
- **The insert must survive a node or AZ loss before the checkpoint.** Self-hosted: ReplicatedMergeTree with replicas in different AZs and `insert_quorum = 2`. ClickHouse Cloud: confirm that an acknowledged insert is already in object storage. Decided with managed vs self-hosted (ADR-0001 §6.4).
- **Lease handoff.** On a graceful shutdown request, the worker flushes and checkpoints before releasing its shards, which avoids most replays during scale-in. If it loses a lease instead (`ShutdownException` on checkpoint), it drops that shard's buffer. The new owner replays it, and the replay is absorbed.
- **Kinesis retention (24 h default) is the recovery budget.** If workers stay down longer than that, acknowledged records expire unread. That is far beyond the 15-minute ingest RTO (NFR-AVL-003), and iterator age is alerted on (NFR-OPS-002). As a last resort, `raw/` objects stay for 3 days and can be re-driven. Re-driving is safe because every table is idempotent.

### 4.2 Idempotent tables

| Table | Idempotency key | Engine and how duplicates are absorbed | Sharding |
|---|---|---|---|
| `spans` | `(tenant_id, trace_id, span_id)` | ReplacingMergeTree. Merges collapse copies; reads use `LIMIT 1 BY span_id` | `cityHash64(tenant_id, trace_id)` |
| `payload_messages` | `(tenant_id, trace_id, hash)` | ReplacingMergeTree. Reads deduplicate by hash (ADR-0002 §5.4) | same |
| `scores` | `(tenant_id, trace_id, score_id)` | ReplacingMergeTree. Reads use `LIMIT 1 BY score_id` (ADR-0001 §5.2) | same |
| `traces` | `(tenant_id, trace_id)` + `span_id` inside the set | AggregatingMergeTree with idempotent states only (below) | same |
| `usage_requests` (new) | `(tenant_id, day, model, request_digest)` | ReplacingMergeTree, TTL 3 days | `cityHash64(tenant_id)` |
| `usage` (changed) | `(tenant_id, day, model)` | ReplacingMergeTree with a `version` column, written only by the rollup. Reads take `argMax(…, version)` | `cityHash64(tenant_id)` |

**`traces` columns** (replacing 02-high-level §6):

| Column | State | Why it's idempotent |
|---|---|---|
| `start_time`, `end_time`, `max_received_at` | `SimpleAggregateFunction(min / max)` | min and max ignore repeats |
| `has_error`, `sample_rate` | `SimpleAggregateFunction(max)` | same |
| `root_name`, `session_id`, `user_id` | `anyIf(…, parent_span_id = '')` | every copy of the root span has the same values |
| `span_usage` | `AggregateFunction(groupUniqArray, Tuple(FixedString(8), UInt32, UInt32, Decimal(18, 9)))`: `(span_id, input_tokens, output_tokens, cost_usd)` | a set: a duplicate adds a tuple that is already there |

Read with `groupUniqArrayMerge(span_usage)` and derive `span_count = length(…)`, `input_tokens = arraySum(x -> x.2, …)`, `cost_usd = arraySum(x -> x.4, …)`. The tuple state type and the dedup on merge were tested on ClickHouse 26.12: five rows for two spans, three of them duplicates, gave 2 spans and the correct cost, and merging separately built states gave the same result.

**Usage rollup.** A refreshable materialized view (or a scheduled query), every 5 minutes:

1. Read `usage_requests` for the last 3 days (today, and the two days records can still arrive for, given 24 h Kinesis retention).
2. Keep one row per `(tenant_id, day, model, request_digest)`.
3. Sum per `(tenant_id, day, model)` and insert into `usage` with `version = now()`.

Each run rewrites those days completely, so running it twice or late changes nothing (the rollup is idempotent too). Cost reports (FR-QRY-003) read `usage` and are at most ≈ 5 minutes behind ingest. Older days stay as the last run left them. `usage_requests` rows expire after 3 days; `usage` keeps 13 months (Q2).

### 4.3 Reads deduplicate, and never use `FINAL`

- **Span reads:** `SELECT … FROM spans WHERE tenant_id = ? AND trace_id = ? AND start_time BETWEEN … LIMIT 1 BY span_id`. The rows of one trace are one sort-key range, so the extra cost is small.
- **Scores:** `LIMIT 1 BY score_id` for display. Score filters use `IN`, which is unaffected by duplicates.
- **Usage:** `GROUP BY tenant_id, day, model` with `argMax(…, version)`.
- **Why not `FINAL`:** it deduplicates only within one shard ([issue #70131](https://github.com/ClickHouse/ClickHouse/issues/70131)). `LIMIT BY` and `GROUP BY` are finalised on the initiator after shard results merge, so they also remove copies that landed on two shards after a ClickHouse shard was added (ADR-0003 §5.3).
- **Keep the `LIMIT BY` key free of the full sharding key.** If it contains both `tenant_id` and `trace_id`, ClickHouse can run it per shard only (`optimize_distributed_group_by_sharding_key`), which skips the cross-shard step. `LIMIT 1 BY span_id` inside a query that already filters on the trace avoids this.

### 4.4 Exporter retries and quota

- **A retry is just a duplicate.** It overwrites the same `raw/` object, lands on the same Kinesis shard, and its spans and usage record are absorbed by §4.2. No digest cache is needed (§3.2), which closes the ADR-0003 follow-up.
- **Retries count toward quota.** Quota counts raw bytes received at the gateway (ADR-0002 §5.3), so a retried request is counted twice. This is accepted: retries are rare, and quota is an ingest limit, not a bill. Billing comes from `usage`, which counts each request once.

### 4.5 Scores API

No change from ADR-0001 §5.2. The client's `score_id` is the idempotency key. Inserts use `async_insert = 1` with `wait_for_async_insert = 1`, so 201 is returned only after the score is written. A retry with the same `score_id` is collapsed on merge and deduplicated on read. The 200-vs-201 distinction stays best-effort under concurrent retries.

## 5. How the requirements are met

- **FR-PRC-004:** a span sent 3 times may be stored up to 3 times, but every table is idempotent on its key. Reads return it once (`LIMIT 1 BY span_id`). The trace's cost counts it once, because `traces` keeps `(span_id, tokens, cost)` in a set. The tenant's cost counts it once, because the usage rollup counts each request digest once.
- **NFR-AVL-002:** the gateway acks only after the payload is in S3 and the reference is in Kinesis, both replicated across AZs. A worker checkpoints a shard only after ClickHouse has the insert on replicas in two AZs. Losing a gateway, a worker, a ClickHouse node or an AZ therefore either replays records, which the idempotent tables absorb, or loses nothing.

## 6. Consequences

### 6.1 Positive

- **One mechanism for every duplicate source.** Crash replays, lease moves, exporter retries, Kinesis reshards, ClickHouse shard additions and manual re-drives are all handled the same way.
- **No coordination on the hot path.** No extra round trip per request, no dedup store, no exactly-once protocol between KCL and ClickHouse.
- **Workers stay simple.** One insert per table per flush across all tenants (ADR-0001), and checkpoint after.
- **Safe recovery.** Replaying from a checkpoint or re-driving `raw/` objects can never double-count.

### 6.2 Negative

| Consequence | Impact | Mitigation |
|---|---|---|
| Duplicates are stored until merges run | Extra rows and disk for a while | Duplicates are rare; merges collapse them |
| Every read must deduplicate | A query that forgets `LIMIT 1 BY` can show a span twice | The query API builds every span and score query; add a test that inserts duplicates and checks each endpoint |
| `traces` state is larger than a sum | ≈ 1 KB per trace, ≈ 2 GB/day uncompressed | Small next to payloads (ADR-0002) |
| Duplicates whose values differ count twice in `traces` | Only if a span's tokens or cost differ between copies (e.g. the price table changes between the original and the retry) | Vanishingly rare; inside NFR-CST-001's ±5% |
| A retry that crosses midnight counts on both days | The two copies have different `day` keys | Seconds of traffic per day; inside ±5% |
| Cost reports lag ingest by up to ≈ 5 minutes | Usage comes from the rollup | No freshness target on cost reports; quota uses Redis, not `usage` |
| Retries count toward quota | A tenant near its quota is charged for the retried bytes | Accepted (§4.4) |
| Two identical request bodies are treated as one request | Usage counts them once | Identical bodies carry identical span IDs, so they are the same spans |

### 6.3 Harder later

- **Exactly-once inserts** (§3.1) can be added later without changing tables, if a downstream consumer ever needs a duplicate-free stream. The KCL pieces exist (`prepareCheckpoint`, `pendingCheckpointSequenceNumber`).
- **New aggregates** must be idempotent (min, max, sets) or come from the rollup. A plain `sum` materialized view over `spans` reintroduces the bug.

### 6.4 Follow-up changes

- [ ] 02-high-level §2: worker row (dedup within a flush, insert order, checkpoint per shard); add the usage rollup.
- [ ] 02-high-level §5.1: diagram per §4.1; the gateway's usage record goes to `usage_requests`.
- [ ] 02-high-level §6: `traces` columns per §4.2; `usage_requests` (new) and `usage` (rollup); replace the "Dedup gap" bullet with a pointer to this ADR.
- [ ] 02-high-level §9: FR-PRC-004 and NFR-AVL-002 point to §5 of this ADR.
- [ ] ADR-0001 §6.4: tick "ADR-0004: dedup and an idempotent `traces` summary".
- [x] ADR-0003 §5.3 and §6.4: shard-addition runbook and the ADR-0004 item (ADR-0003's 2026-12-07 revision).
- [ ] 03-failure-modes: worker crash after insert and before checkpoint; lease lost mid-flush; ClickHouse replica lost before quorum; workers down longer than Kinesis retention; rollup not running.
- [ ] Decide `insert_quorum` (self-hosted) or confirm Cloud insert durability, with managed vs self-hosted (ADR-0001 §6.4).
- [ ] Verify on a real cluster: `groupUniqArray` tuple state through the `traces` materialized view; `LIMIT 1 BY` removing cross-shard copies on a Distributed table (`EXPLAIN`); refreshable materialized view for the rollup.
- [ ] Tests: insert each span 3 times (same batch, separate batches, two shards) and check every query endpoint and the cost totals; kill a worker between insert and checkpoint under load.
- [ ] Revisit after DDIA Ch. 9, "Distributed Transactions in Practice" (ST-40).

## 7. References

- Kleppmann, *Designing Data-Intensive Applications*, Ch. 11, "Fault Tolerance": "Microbatching and checkpointing" and "Idempotence".
- KCL source: [`RecordProcessorCheckpointer.prepareCheckpoint()`](https://github.com/awslabs/amazon-kinesis-client/blob/master/amazon-kinesis-client/src/main/java/software/amazon/kinesis/processor/RecordProcessorCheckpointer.java) and [`InitializationInput.pendingCheckpointSequenceNumber`](https://github.com/awslabs/amazon-kinesis-client/blob/master/amazon-kinesis-client/src/main/java/software/amazon/kinesis/lifecycle/events/InitializationInput.java).
- ClickHouse docs: [`groupUniqArray`](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/groupuniqarray), [AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree), [`LIMIT BY`](https://clickhouse.com/docs/sql-reference/statements/select/limit-by), [Distributed settings](https://clickhouse.com/docs/reference/settings/session-settings/distributed).
- ClickHouse [PR #121495](https://github.com/ClickHouse/ClickHouse/pull/121495) (`LIMIT BY` merges on the initiator) and [issue #70131](https://github.com/ClickHouse/ClickHouse/issues/70131) (duplicates on different shards).

## 8. Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-07 | Hossam Hosny | First version: at least once with idempotent tables, set-based `traces` summary, per-request usage with a daily rollup, read-time dedup with `LIMIT 1 BY` |
