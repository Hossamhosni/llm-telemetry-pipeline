# ADR-0001 — Storage engine for the query store

| | |
|---|---|
| **Status** | Accepted |
| **Owner** | Hossam Hosny |
| **Date** | 2026-11-29 |
| **Deciders** | Hossam Hosny |
| **Related docs** | [01-requirements.md](../../01-requirements.md), [02-high-level.md](../../02-high-level.md) (§1, §3, §4, §5–6, §7.3, HQ1, HQ6), [03-failure-modes.md](../../03-failure-modes.md) |
| **Supersedes / superseded by** | — |

## 1. Context

The query store serves trace lookup, search and cost aggregates for the UI. Two shapes are possible (02-high-level §1):

- **File-based:** Parquet files on S3, a table format (e.g. Iceberg) and a query engine (e.g. Athena/Trino). Needs our own compaction job.
- **Database-based:** an OLAP database (e.g. ClickHouse) as the query store, with S3 for raw events and large payloads. The database merges small inserts itself.

Sections 5–9 of 02-high-level assume ClickHouse. This ADR confirms that choice. It also settles where eval scores and feedback are stored (HQ6), since that depends on the query store.

**Load and constraints at the design point:**

| Input | Value | Source |
|---|---|---|
| Sustained / peak ingest | ≈ 550 / ≥ 2,200 spans/s (≈ 84 / 336 MB/s) | NFR-PERF-001 |
| Tenants | 5,000 | NFR-PERF-007 |
| Retention | 14 days traces; aggregates longer (Q2) | FR-STO-001, FR-STO-002 |
| Freshness | p99 ≤ 120 s ingest → queryable | NFR-PERF-005 |
| Query latency (p95) | Trace by ID ≤ 2 s; 14-day search ≤ 5 s; aggregates ≤ 3 s | NFR-PERF-006 |
| Files/day (file-based, k = 1) | ≈ 6.8M + Pro | 02-high-level §3 |
| Traces/day | ≈ 2.24M | 01-requirements §9 |
| Scores | Attached at any time within retention, usable as a search filter | FR-ING-007, FR-QRY-002 |

## 2. Decision drivers

1. Meets query latency at design-point volume (NFR-PERF-006).
2. Meets the freshness budget (NFR-PERF-005, 02-high-level §4).
3. Tenant isolation on reads (FR-TEN-001, NFR-SEC-001).
4. Correct dedup and cost aggregates (FR-PRC-004, NFR-CST-001).
5. Retention and expiry (FR-STO-001, FR-STO-002).
6. Infrastructure cost per GB (NFR-CST-002).
7. Operational load for a small team.

## 3. Options considered

### Option A — File-based: Parquet + table format + query engine

- **How it works:**
  - Workers buffer spans per tenant (≤ 60 s or 2 MB) and write Parquet files to S3, partitioned by tenant and day.
  - An Iceberg table (catalog e.g. Glue) records each batch of files as an atomic commit every ≤ 30 s.
  - Athena (or Trino) serves the query API. `OPTIMIZE` / `VACUUM` jobs compact small files and expire old snapshots.
  - The `traces` and `usage` summaries are built by a separate batch job.
- **Pros:**
  - **Cheapest storage.** S3 replicates data itself, so the ≈ 101 TB raw 14-day footprint (01-requirements §9) carries no extra replication factor. Parquet compresses span metadata well.
  - **Storage and compute are separate.** Each scales on its own. There are no disks to size and no stateful node that can lose data. Durability comes from S3.
  - **Serverless queries.** Athena has no idle cost: we pay only when someone queries.
  - **Open format, no lock-in.** Athena, Trino, Spark and DuckDB can all read the same files. Tenant exports, offline analysis and eval jobs need no extra pipeline.
  - **Iceberg features.** Atomic commits, schema changes without rewrites, hidden partitioning, and time travel, which helps when debugging a bad deploy.
  - **Deleting a tenant is cheap.** With tenant-aware partitioning, deleting a tenant means dropping its files, not running a mutation.
  - **Runs locally.** MinIO + DuckDB/Trino in Docker.
- **Cons:**
  - **Small files.** Per-tenant buffering produces ≈ 6.8M files/day with k = 1, or ≈ 122M with a random stream key (02-high-level §3). Query latency and cost grow with file count until compaction catches up.
  - **We own compaction and table upkeep.** Athena's `OPTIMIZE` / `VACUUM` mean we don't write the logic ourselves, but we still schedule the jobs, pay for them and monitor them. Compaction can conflict with incoming commits.
  - **Commit contention.** Many workers committing to one Iceberg table clash: when two commits race, one is rejected and retried. In practice that means a single committer or batched commits, which adds a hop and delays freshness.
  - **Metadata growth.** Every commit adds a snapshot and manifest files. Snapshot expiry and orphan-file cleanup must stay in step with the S3 lifecycle rules, or metadata points at deleted files.
  - **Tight freshness.** ≤ 60 s buffer + ≤ 30 s commit leaves ≈ 23 s of headroom in the 120 s budget (02-high-level §4). Consumer lag uses it up.
  - **Query latency.** Athena's queueing and planning cost about a second or more per query. Parquet has no index, and trace_id is random, so lookups by trace_id rely on sorting within files or bloom filters. Trace by ID ≤ 2 s p95 is hard.
  - **Concurrency limits.** Athena has per-account limits on concurrent queries, and UI traffic from 5,000 tenants can reach them. A Trino cluster avoids the limits, but that brings back a cluster to run.
  - **Cost follows UI use.** Athena charges per TB scanned. Large tenants re-running 14-day searches, plus poorly compacted data, make cost unpredictable.
  - **Dedup is expensive.** Parquet files can't be changed in place, so dedup means copy-on-write `MERGE`, merge-on-read delete files, or dedup at query time.
  - **No materialized views.** `traces` and `usage` need their own batch pipeline, so cost views lag behind ingest.
- **Would win if:** retention were months or years and queries were rare and analytical. Storage would then dominate cost. A possible later hybrid: Parquet on S3 as the archive and export format behind ClickHouse's 14 hot days.


### Option B — Database-based: ClickHouse

- **How it works:**
  - Each consumer worker keeps **one buffer for all tenants** and flushes it as a single `INSERT` every ~5–10 s or at a size cap. With ~17 workers that is ≈ 3–4 inserts/s for the whole cluster (02-high-level §5).
  - Four MergeTree tables, all with `tenant_id` first in the sort key (02-high-level §6):
    - `spans` (ReplacingMergeTree, `(tenant_id, start_time, trace_id, span_id)`);
    - `traces` (AggregatingMergeTree fed by a materialized view on `spans`);
    - `scores` (ReplacingMergeTree);
    - `usage` (SummingMergeTree, `(tenant_id, day, model)`).
  - Daily partitions on `received_at`. A TTL of `received_at + 14 days` drops expired data. `usage` has a longer TTL (Q2).
  - S3 still holds the 3-day raw copy for replay (FR-STO-004) and large payloads (ADR-0002).
  - The query API adds `tenant_id = ?` to every query. Row policies are a second line of defence.
- **Pros:**
  - **No small-files problem.** The database merges inserted parts in the background, so there is no compaction job to build or run. The ≈ 6.8M files/day from 02-high-level §3 never exist.
  - **Freshness.** Inserted rows can be queried as soon as the insert returns. The buffer stage drops from ≤ 60 s to ≤ 10 s, which leaves a large margin in the 120 s budget (02-high-level §4).
  - **Query latency.** With `tenant_id` leading the sort key, a query reads only that tenant's part of the table (sparse primary index). Trace lookup with a time hint and filtered search over 14 days fit the p95 targets without a separate serving layer.
  - **Built-in aggregates.** Materialized views keep `traces` and `usage` up to date on insert, so cost queries read pre-summed rows instead of scanning spans.
  - **Expiry is declarative.** TTL plus daily partitions delete old data without a separate job (FR-STO-001, FR-STO-002).
  - **Compression.** Column storage compresses repetitive span metadata well, which cuts the ≈ 101 TB raw 14-day footprint (01-requirements §9) before replication.
  - **Runs locally.** The same engine runs in Docker for development and tests.
- **Cons:**
  - **Dedup happens late.** ReplacingMergeTree collapses duplicates only when parts merge, at an unknown time. Until then, queries can see duplicates, and the `traces` view sums every inserted row, so a replayed span inflates that trace's cost (02-high-level §6). Mitigated by dedup in the worker. The full fix goes to ADR-0004.
  - **A stateful cluster to operate.** Shards, replicas, Keeper, disk and merge pressure, upgrades. Managed ClickHouse moves most of this to the vendor at a higher price per GB.
  - **Sort key choices are hard to change.** Changing `ORDER BY` on a large table means rewriting it, so the keys in 02-high-level §6 need to be right early.
  - **Few inserts but large ones.** Throughput depends on keeping the batch pattern. Many small inserts (e.g. per tenant, per request) would create too many parts and slow merges.
- **Open points:**
  - Managed (ClickHouse Cloud) or self-hosted (EC2/EKS): decided with the cost estimate (NFR-CST-002).
  - Cluster size and replication factor at design-point volume, to be confirmed by the load test (§6.4).
  - Payload placement in a column or in S3 (ADR-0002) changes the cluster's storage size.
  - Making the `traces` summary idempotent (ADR-0004).

### Option C — Data warehouse: Snowflake / Redshift

- **How it works:**
  - **Redshift:** a streaming materialized view reads Kinesis directly and refreshes every few seconds. Tables are sorted by `(tenant_id, start_time)`.
  - **Snowflake:** Snowpipe Streaming (or Firehose) loads rows into tables clustered by `(tenant_id, received_at)`.
  - In both, the query API runs SQL on a warehouse (Snowflake) or cluster (Redshift) that stays running. Scheduled jobs handle dedup and retention.
- **Pros:**
  - **Fully managed; no small-files problem for us.** Snowflake's micro-partitions and automatic clustering, and Redshift's auto vacuum and auto sort, organise storage. No compaction job and no cluster internals to tune.
  - **Built-in streaming ingest.** Redshift reads Kinesis natively. Snowflake has Snowpipe Streaming, and Firehose can deliver to Snowflake. Both make rows queryable within seconds, well inside the 120 s budget.
  - **Full SQL and strong joins.** Scores-to-traces joins, ad-hoc filters and cost reports are straightforward.
  - **Mature governance.** Row access policies (Snowflake) or row-level security (Redshift) add a second layer of tenant isolation. Column masking can protect payloads.
  - **Elastic concurrency.** Multi-cluster warehouses (Snowflake) and concurrency scaling (Redshift) add capacity during spikes.
  - **Optimised for heavy analytical queries** such as large scans and aggregations across tenants.
- **Cons:**
  - **Built for BI, not for serving a product.** Each query pays fixed overhead (compilation, planning), typically hundreds of ms or more. Trace by ID ≤ 2 s p95 is reachable but not comfortable. Point lookups on random trace_id need paid add-ons, such as Snowflake's Search Optimization Service.
  - **Concurrency is capped per warehouse or cluster.** A Snowflake warehouse runs only a few queries at once by default, and Redshift queues queries through workload management (WLM). UI traffic from 5,000 tenants means scaling out, and every extra cluster is billed.
  - **Compute effectively never turns off.** Billing is per second while running (Snowflake: 60 s minimum on each resume). UI traffic plus the freshness canary every 10 s keep the warehouse running 24/7, and ingest adds always-on compute of its own.
  - **Dedup is our job.** Primary keys are not enforced. Dedup means `MERGE` on every batch (expensive on large tables), a dedup view applied on every read, or scheduled cleanup.
  - **Retention needs DELETE jobs.** There is no row TTL. In Snowflake, deleted rows also stay in Time Travel and Fail-safe storage (≈ 7 extra days on permanent tables) unless tables are transient. In Redshift, deletes need a vacuum, or one table per day so whole tables can be dropped.
  - **Payload size (Redshift).** `VARCHAR` is capped at 64 KB, but spans go up to 1 MB. Payloads go to `SUPER` or S3 (ADR-0002).
  - **Hot-tenant skew (Redshift).** `DISTKEY tenant_id` puts each Pro tenant on one slice. `EVEN` distribution avoids that, but joins then move data between nodes.
  - **Lock-in and no local version.** Storage formats are proprietary (Snowflake now also supports Iceberg tables). There is no official local version for development or CI.
- **Would win if:** the product leaned toward analytics (tenants running their own SQL, data sharing, BI dashboards, few concurrent queries), or the team already ran a warehouse and shared its cost.

## 4. Comparison

| Driver | A — File-based | B — ClickHouse | C — Snowflake / Redshift |
|---|---|---|---|
| Query latency (NFR-PERF-006) | Engine start-up and S3 file listing/reads add seconds to every query. Trace by ID ≤ 2 s is hard without a separate serving cache. Depends on how well compaction keeps up | Sparse index on `tenant_id`-first sort keys reads only the tenant's ranges. Trace lookup with a time hint, search and pre-summed aggregates fit the targets | Fast for large scans, but built for few heavy BI queries. Many small, concurrent UI queries from 5,000 tenants need extra concurrency capacity to hold p95 |
| Freshness (NFR-PERF-005) | ≤ 60 s buffer + ≤ 30 s commit interval. Fits 120 s, but with ≈ 23 s headroom | ≤ 10 s buffer, rows visible on insert. Large headroom | Streaming ingest (Redshift from Kinesis, Snowpipe Streaming) can reach seconds to a minute. Fits, but adds a refresh step we don't control directly |
| Tenant isolation (FR-TEN-001, NFR-SEC-001) | Tenant partitions/prefixes. The query API must add the tenant filter. Engine-level enforcement depends on the catalog (e.g. Lake Formation) | `tenant_id` first in every sort key, filter added by the query API, row policies as a second layer | Tenant filter in the query API, plus row-level security policies. Clustering/sort key on `tenant_id` |
| Dedup / aggregate correctness (FR-PRC-004, NFR-CST-001) | Dedup in the worker, then merge-on-read or an upsert in the table format. Aggregates are a separate batch job | Dedup in the worker + ReplacingMergeTree. Duplicates are visible until a merge, and the `traces` view can double-count on replay (ADR-0004) | Unique keys are not enforced. Dedup needs `MERGE` jobs or dedup at query time. Aggregates via materialized views or scheduled jobs |
| Retention / expiry (FR-STO-001, FR-STO-002) | S3 lifecycle + table snapshot expiry. Must stay in step so metadata does not point at deleted files | TTL per table on `received_at`, daily partitions dropped whole. Longer TTL on `usage` | No row TTL. Scheduled `DELETE` jobs, followed by vacuum/reclustering |
| Cost per GB (NFR-CST-002) | Lowest storage cost (S3). Query cost is per TB scanned, which grows with UI traffic and poor compaction | Cluster disk + compute paid all the time. Columnar compression reduces it; managed costs more than self-hosted | Compute billed while the warehouse runs. A user-facing UI keeps it running almost constantly, so it is the most expensive option |
| Operational load | No database to run, but we build and run compaction, snapshot expiry and catalog maintenance for ≈ 6.8M+ files/day | One stateful cluster (or a managed service). No compaction job. Merges and TTL are built in | Fully managed, lowest ops. But we own dedup and retention jobs, and there is no local version for development and tests |

## 5. Decision

**Chosen: Option B — ClickHouse** as the query store, with S3 kept for the 3-day raw copy and large payloads (ADR-0002).

ClickHouse handles the two hardest requirements without extra machinery. Rows are visible as soon as they are inserted, which leaves wide headroom in the freshness budget. Sort keys that start with `tenant_id`, plus materialized views, give the query latencies we need for trace lookup, search and cost aggregates. The file-based option is cheapest to store but makes us build and run compaction for millions of files a day, and it struggles to look up one trace within 2 s. A warehouse (Snowflake/Redshift) is the least work to run, but it is built for BI, not for many small user-facing queries. Keeping it running for the UI makes it the most expensive option, and it has no local version. The costs we accept with ClickHouse are running a stateful cluster (or paying for a managed one) and late dedup in ReplacingMergeTree, which worker-side dedup covers for now and ADR-0004 will settle. Sections 5–9 of 02-high-level stay as written.

### 5.1 Future analytics workload (not decided here)

If we later need internal analytics (usage trends, model mix, cost across tenants), the preferred direction is **Parquet on S3 queried by Athena**, not a warehouse.

- **Why Athena:** the reasons Option A loses as a query store don't apply to analytics. Analytics needs no freshness, so files can be written hourly or daily and stay large, which removes the small-files problem. Latency and concurrency limits don't matter for a few internal users. There's no idle cost, nothing to run, and the data sits in one or two tables partitioned by tenant and date, with no complex joins.
- **Where Snowflake/Redshift would win instead:** frequent or dashboard-heavy analytics. Per-TB-scanned billing then costs more than an always-on warehouse. A warehouse also wins for heavy multi-table joins, or if tenants get direct SQL access.
- **Start with ClickHouse itself.** Internal queries on the existing tables (especially `usage`) may be enough before adding a second store.
- **Retention constraint.** Span-level data in an analytics copy must also expire at 14 days (FR-STO-001, NFR-SEC-005). Only aggregates, such as `usage` with its Q2 retention, can be kept longer.

### 5.2 Scores store (HQ6)

**Chosen: a `scores` table in ClickHouse**, as in 02-high-level §5.3 and §6. Postgres stays limited to tenant configuration.

**What drives it.** Scores must work as a search filter combined with session, user, model, error status and time (FR-QRY-002). A score attached days after ingest must still be filterable (FR-ING-007). That makes scores part of trace search, not a separate dataset.

**Size.** The requirements give no score volume. Assuming 1–3 scores per trace: ≈ 2–7M scores/day, ≈ 30–95M rows over 14 days, ≈ 25–80 writes/s on average. In Postgres that is ≈ 10–30 GB including indexes. In ClickHouse it is a few GB compressed. Either database handles this easily.

| | ClickHouse `scores` table | Postgres, existing config instance | Postgres, separate instance |
|---|---|---|---|
| Extra infrastructure cost | ≈ $0. A few GB on a cluster sized for ≈ 101 TB of spans | ≈ $0–small. Possibly a larger instance or more IOPS | A small Multi-AZ RDS instance + storage, roughly a few hundred $/month at list price |
| Score filter in search | One subquery in the same store: `trace_id IN (SELECT trace_id FROM scores WHERE tenant_id = ? AND name = ? AND value …)` | Cross-store join in the query API: fetch matching trace_ids from Postgres (up to ≈ 217k for a Pro tenant over 14 days), pass them to ClickHouse, rebuild sorting and pagination | Same as the existing instance |
| Idempotency (`score_id`) | ReplacingMergeTree collapses duplicates on merge. Uniqueness is not enforced, so the 201/200 distinction is best-effort under concurrent retries | `INSERT … ON CONFLICT` is atomic | Same as the existing instance |
| Retention | TTL `created_at + 14 days`, like other tables | Daily partitions + a drop job | Same as the existing instance |
| Blast radius | A score write spike competes with span queries | A score write spike competes with the config database the gateway depends on | Isolated |
| Operational load | Nothing new | Partition maintenance on a critical database | One more instance to patch, back up and monitor |

**Why ClickHouse.** In every option the infrastructure cost is small next to the query-store cluster. The real cost of Postgres is the cross-store filter logic in the query API. It has to be written, tested against pagination and sorting edge cases, and extended for every new score-based filter. Postgres's advantages are atomic idempotency and cheap edits to single scores. They don't outweigh a split search path for a workload that is append-mostly.

**Conditions:**
- **Batch score writes.** Scores arrive one per API call, which is the small-insert pattern ClickHouse handles badly (§6.2). The Scores API uses async inserts (`async_insert = 1`, `wait_for_async_insert = 1`) so the server batches them.
- **The 200 response is best-effort.** The API returns 201 when the write succeeds and 200 when a `score_id` was already visible. Concurrent retries may both get 201. Resending a `score_id` is always safe, because duplicates collapse and reads use `FINAL` or `argMax` on `scores`.

**Revisit if** scores gain a rich edit workflow (human review queues, frequent updates, per-score history). That would justify Postgres as the system of record, with a copy streamed into ClickHouse for search.

## 6. Consequences

### 6.1 Positive

- **No compaction job.** ClickHouse merges inserted parts in the background, so the pipeline has no component of its own for compaction, snapshot expiry or file upkeep.
- **Tenant separation in the storage layout.** `tenant_id` leads every sort key, so each tenant's rows are stored together and queries read only that tenant's ranges (02-high-level §6, §8).
- **Summaries maintained on insert.** Materialized views keep `traces` and `usage` up to date as spans arrive. No batch job, and cost views are as fresh as the spans.
- **Retention is declarative.** A TTL on `received_at` plus daily partitions enforce FR-STO-001 and FR-STO-002 without scheduled delete jobs.
- **Freshness headroom.** The worker buffer drops from ≤ 60 s to ≤ 10 s, which leaves most of the 120 s budget for lag and retries (NFR-PERF-005).

### 6.2 Negative

| Consequence | Impact | Mitigation |
|---|---|---|
| Duplicates are visible until merges run | Queries can briefly return a span twice. The `traces` view sums every inserted row, so a replayed span inflates that trace's tokens and cost (NFR-CST-001) | Dedup in the worker before insert. The full design goes to ADR-0004 |
| Deleting one tenant is an expensive mutation | Offboarding or an explicit erasure request rewrites the affected parts of every table | Rely on the 14-day TTL where possible (NFR-SEC-005). Whether an explicit delete API is needed is Q7 |
| Inserts must stay batched | Many small inserts create "too many parts", slow merges and eventually make ClickHouse reject inserts | One insert per worker per ~5–10 s across all tenants (02-high-level §5). Alert on part count per partition |
| A stateful cluster to run | Shards, replicas, Keeper, disk capacity, merge pressure and upgrades become our responsibility | Decide managed vs self-hosted with the cost estimate (NFR-CST-002). Capacity is confirmed by the load test (§6.4) |
| Score writes are single rows | One insert per API call would create too many parts | Async inserts on the Scores API (§5.2) |
| Score idempotency is not atomic | Concurrent retries of one `score_id` may both return 201 | Duplicates collapse on merge. Reads deduplicate by `score_id`. The contract treats 200 as best-effort (§5.2) |

### 6.3 Harder later

- **Changes to sort or partition keys on large tables.** Adding a column is cheap, but changing `ORDER BY` or `PARTITION BY` means rewriting the table. The keys in 02-high-level §6 need to be right before launch.
- **Multi-region.** Replication across regions is not part of this design. Adding it later affects Keeper placement, latency and data-residency rules.

### 6.4 Follow-up changes

- [ ] 02-high-level: change the status line from "pending ADR-0001" to "ClickHouse per ADR-0001", and the §5 note to match.
- [ ] 02-high-level §10: close HQ1 (ClickHouse) and HQ6 (scores in ClickHouse, §5.2).
- [ ] 02-high-level §7.3: note that 200 for an existing `score_id` is best-effort, and that resending is always safe.
- [ ] 02-high-level header: fix the `adr/` link to point to `design/adr/`.
- [ ] 03-failure-modes: add ClickHouse failure modes (too many parts, replica lag, Keeper unavailable, disk full, insert rejection).
- [ ] ADR-0002: decide where payloads live (a column or S3). This affects cluster storage size.
- [ ] ADR-0004: dedup and an idempotent `traces` summary.
- [ ] Choose managed (ClickHouse Cloud) or self-hosted, with a cost estimate.
- [ ] Load test at design-point volume (NFR-PERF-001, NFR-PERF-007) to confirm cluster size. Pass criteria: NFR-PERF-006 latencies, p99 freshness ≤ 120 s (NFR-PERF-005), and a part count per partition that stays stable.

## 7. Change history

| Date | Author | Change |
|---|---|---|
| 2026-11-29 | Hossam Hosny | Boilerplate created |
| 2026-11-29 | Hossam Hosny | Filled Option B (ClickHouse), comparison and decision; ClickHouse chosen |
| 2026-11-29 | Hossam Hosny | Expanded Options A and C; added §5.1 on a future analytics workload |
| 2026-11-29 | Hossam Hosny | Formalized consequences (§6) |
| 2026-11-29 | Hossam Hosny | Added scores store decision (§5.2, closes HQ6). Status → Accepted |
