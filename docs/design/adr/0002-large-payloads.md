# ADR-0002 — Large payloads: transport, storage layout and quota

| | |
|---|---|
| **Status** | Accepted |
| **Owner** | Hossam Hosny |
| **Date** | 2026-12-01 |
| **Deciders** | Hossam Hosny |
| **Related docs** | [01-requirements.md](../../01-requirements.md) (A5, A7, §9, FR-ING-002, FR-ING-006, FR-STO-003, Q11), [02-high-level.md](../../02-high-level.md) (§3, §5.1, §5.2, §6, HQ2), [ADR-0001](0001-storage-engine.md) |
| **Supersedes / superseded by** | — |

## 1. Context

Payloads (prompts, completions, tool inputs and outputs) are almost all of the bytes. Under A5, a typical trace is ≈ 3.23 MB across 21 spans, and **≈ 83% of those bytes are repeated history**: each LLM call resends the system prompt, the user input and every earlier completion and tool result (01-requirements §9).

This ADR answers three questions that can be decided separately:

1. **Transport.** Do payloads travel through Kinesis, and what is the durable write the ack waits for?
2. **Storage layout.** Where do payload bytes live after processing, and is repeated history stored once?
3. **Quota (Q11).** Does the daily quota count raw bytes or unique bytes?

ADR-0001 chose ClickHouse as the query store. Its §6.4 left payload placement to this ADR.

**Load and constraints:**

| Input | Value | Source |
|---|---|---|
| Average / peak ingest | ≈ 84 / 336 MB/s | NFR-PERF-001 |
| Bytes per trace / spans per trace | ≈ 3.23 MB / 21 | A5, §9 |
| Repeated history share | ≈ 83% | §9 |
| Unique bytes per trace | ≈ 139,000 tokens × 4 B ≈ 0.56 MB | A5, A6 |
| Max span / request | 1 MB per span after truncation / 4 MB per request | FR-ING-002, NFR-PERF-003 |
| Max single prompt | ≈ 128k tokens (≈ 500 KB) in most runs | A7 |
| Ack latency | p99 ≤ 500 ms, including the durable write | NFR-PERF-004, FR-ING-006 |
| Storage at 14 days, raw | ≈ 101 TB | §9 |
| Kinesis shard write limit | 1 MB/s or 1,000 records/s | AWS quota |

## 2. Decision drivers

1. No acknowledged span is lost (FR-ING-006, NFR-AVL-002), within the ack latency target (NFR-PERF-004).
2. Kinesis capacity and cost (02-high-level §3).
3. Storage size and cost at 14-day retention (FR-STO-001).
4. Latency to open one span's payload (NFR-PERF-006).
5. Payload fidelity (FR-STO-003).
6. Retention stays correct when bytes are shared between spans (FR-STO-001).
7. Quota enforcement stays fast and accurate (NFR-ISO-004).
8. Complexity and operational load.

## 3. Options considered

The four options in the plan cover two separate choices: **transport** (T) and **storage layout** (L). Any transport can be combined with any layout.

### 3.1 Transport

#### Option T1 — Full spans in Kinesis

- **How it works:** the gateway writes each kept span, payload included, to Kinesis. The ack waits for that write (current 02-high-level §5.1). The worker writes the 3-day raw copy to S3.
- **Pros:**
  - **One durable write before the ack.** Matches FR-ING-006 as written.
  - **Simplest gateway.**
- **Cons:**
  - **≈ 440 shards.** The shard count is set by bytes (336 MB/s ÷ 1 MB/s × 1.3), ≈ $4.8k/month in shard-hours at list price.
  - **Large records.** A 1 MB span uses a shard's whole write budget for one second, and it is close to the per-record size limit.
  - **The raw copy is a second write** of every byte, by the worker.

#### Option T2 — S3-first, reference in Kinesis (Langfuse pattern)

- **How it works:** the gateway writes the kept spans of each request to S3 as one object, then puts a small record (S3 key, tenant, counts, usage record) into Kinesis. The ack waits for both writes. Workers read the reference, then GET the object.
- **Pros:**
  - **≈ 24–32 shards instead of ≈ 440.** Kinesis throughput would need only ≈ 3–5 shards for these records, but a KCL shard is read by exactly one worker. So the shard count must be at least the number of workers processing the bytes behind the references: ≈ 17 at peak (HL-A1) plus headroom (ADR-0003). That is ≈ $350/month at list price.
  - **Records are tiny** (< 1 KB), so Kinesis record size limits no longer matter.
  - **The S3 object is the raw copy** (FR-STO-004), so there is no second write.
  - **S3 durability.** Objects are stored redundantly across availability zones.
- **Cons:**
  - **Two durable writes in series before the ack.** S3 tail latency for objects up to 4 MB is the main risk to the 500 ms p99.
  - **S3 becomes an ingest dependency.** Before, only Kinesis was.
  - **PUT cost depends on request size.** ≈ $1.1k/month if requests average ~1 MB, ≈ $4.4k/month at ~256 KB (list price). Combining requests over a few ms at the gateway would cut it.
  - **FR-ING-006 must be reworded.** It says "durably written to the replicated queue".

### 3.2 Storage layout

#### Option L1 — Inline in ClickHouse, compressed

- **How it works:** payload columns on `spans` with a ZSTD codec.
- **Pros:**
  - **Simplest.** One store, and a span is one row.
- **Cons:**
  - **Compression does not remove the repetition.** It is between rows: step 7 repeats steps 1–6, those rows are hundreds of KB apart, and other traces sit between them in the sort order. Compression blocks are ~1 MB, and one prompt can fill a block. Storage stays near ≈ 101 TB ÷ an ordinary text ratio.
  - **Merge write amplification.** ≈ 7 TB/day of payload bytes are rewritten each time parts merge.

#### Option L2 — Object storage + reference

- **How it works:** the worker writes payloads for each flush into one S3 object. Each span row holds `(s3_key, offset, length)`. Reads use a byte-range GET.
- **Pros:**
  - **Cheap storage.** Bytes move to S3, and ClickHouse stays small.
  - **No merge cost** for payloads.
- **Cons:**
  - **The full ≈ 101 TB is still stored.** The repetition remains.
  - **An S3 round trip on every payload read** (+ tens of ms).
  - **Retention needs both a ClickHouse TTL and an S3 lifecycle rule**, kept in step.

#### Option L3 — Store history once

- **How it works:** the worker splits each LLM span's input and output into messages and stores each unique message once. The span stores only a list of references. There are two variants:
  - **L3a — content hash per message.** Each message is stored under the hash of its content, as Git stores objects. A span holds the ordered list of hashes (a "manifest").
  - **L3b — deltas between steps.** Each step stores only what changed since the previous step, as a chain of diffs.
- **Pros:**
  - **≈ 83% fewer payload bytes.** ≈ 101 TB → ≈ 17–18 TB at 14 days, before compression.
  - **Small enough to store inline in ClickHouse,** which removes the S3 round trip for most reads.
  - **Writes are idempotent (L3a).** Writing the same message twice is harmless, because it has the same hash and collapses on merge.
- **Cons:**
  - **Parsing is required.** Messages must be read from GenAI attributes, which depend on the pinned semconv version (C3). Payloads that don't parse are stored whole.
  - **Not byte-identical.** Messages are stored in a canonical form, so formatting can differ from what was sent (FR-STO-003 must change).
  - **Reads reassemble.** A span's payload is rebuilt from its messages.
  - **Deltas (L3b) break on context compaction.** A5 says agents compact their context. Compaction rewrites the shared prefix, so delta chains need a fresh snapshot after each compaction, and reads walk the chain. Hashing each message handles compaction: unchanged messages still match, and only the summary is new.

## 4. Comparison

### 4.1 Transport

| Driver | T1 — Full spans in Kinesis | T2 — S3-first + reference |
|---|---|---|
| Durability / ack (FR-ING-006, NFR-PERF-004) | One Kinesis write | S3 PUT + Kinesis write in series. S3 tail latency is the risk |
| Kinesis capacity | ≈ 440 shards, records up to ~1 MB | ≈ 24–32 shards (set by worker count), records < 1 KB |
| Raw copy (FR-STO-004) | Separate write by the worker | The S3 object itself |
| Cost (list price) | ≈ $4.8k/month in shard-hours | ≈ $350/month in shard-hours + ≈ $1.1k–4.4k/month in PUTs, depending on request size |
| Dependencies on the ingest path | Kinesis | S3 + Kinesis |

### 4.2 Storage layout

| Driver | L1 — Inline | L2 — S3 + reference | L3a — Hash per message | L3b — Deltas |
|---|---|---|---|---|
| Storage at 14 days | ≈ 101 TB ÷ text compression | ≈ 101 TB on S3 | ≈ 17–18 TB, inline | ≈ 17–18 TB + snapshots |
| Read one span | One row | Row + S3 range GET | Row + one range read of the trace's messages | Row + walk the delta chain |
| Fidelity | Byte-identical | Byte-identical | Canonical form | Canonical form |
| Compaction (A5) | n/a | n/a | Unchanged messages still match | Chain breaks; needs a snapshot |
| Retention | TTL | TTL + S3 lifecycle | TTL (per-trace scope, §5.2) | TTL, with chain dependencies |
| Complexity | Lowest | Low | Medium | Highest |

## 5. Decision

**Chosen: T2 (S3-first transport) + L3a (content hash per message, scoped per trace), stored in ClickHouse, with very large messages sent to S3. Quota counts raw bytes.**

### 5.1 Transport: S3-first

S3-first cuts the stream from ≈ 440 shards to ≈ 24–32, a number set by worker count rather than bytes, and makes the raw copy free. The cost is a second durable write before the ack, which the load test must show fits the 500 ms p99 (§6.4).

**Write path:**

```mermaid
sequenceDiagram
    autonumber
    participant C as Tenant exporter
    participant G as Gateway
    participant S3 as S3 (raw/)
    participant K as Kinesis
    participant W as Worker
    participant CH as ClickHouse
    C->>G: POST /v1/traces (≤ 4 MB)
    G->>G: auth, size, rate limit, quota (raw bytes), sampling, token counting, truncation
    G->>S3: PUT raw/{tenant_id}/{date}/{digest}.pb.zst (kept spans, SSE-KMS, key per ADR-0003)
    alt S3 PUT failed
        G-->>C: 503 + Retry-After
    end
    G->>K: PutRecords {tenant_id, s3_key, span_count, bytes, usage record}
    alt Kinesis write failed after retries
        G-->>C: 503 + Retry-After (the orphan object expires with the 3-day lifecycle)
    else both written
        G-->>C: 200
    end
    W->>K: GetRecords
    W->>S3: GET object for each reference
    W->>W: decode, dedup spans, split messages, canonicalise, hash
    W->>CH: INSERT spans (with manifests) + payload_messages (all tenants, one insert each)
    W->>K: checkpoint after the insert succeeds
```

- **Object layout:** one object per request, holding the kept spans after sampling and truncation (FR-ING-002). The key starts with `tenant_id`, which spreads PUTs across prefixes (S3 sustains ≈ 3,500 PUT/s per prefix). Encryption is SSE-KMS with S3 Bucket Keys, to limit KMS calls (FR-STO-003).
- **Lifecycle:** 3 days on `raw/` (FR-STO-004). This must stay longer than the Kinesis retention period, so every record still has its object when it is replayed.
- **Failure handling:** if the Kinesis write fails after the S3 PUT succeeded, the gateway returns 503 and the exporter retries. The orphan object is never referenced and expires. Retried spans are absorbed by dedup (ADR-0004).

### 5.2 Storage layout: hash per message, scoped per trace

- **Splitting.** For LLM spans, the worker reads input and output messages from the GenAI attributes of the pinned semconv version (C3), e.g. `gen_ai.input.messages` / `gen_ai.output.messages`.
- **Canonical form and hash.** Each message is serialised in a canonical JSON form (sorted keys, no extra whitespace, UTF-8; RFC 8785) and hashed with SHA-256.
- **Scope: `(tenant_id, trace_id)`.** Most of the 83% repeats within one trace as history grows step by step. Scoping per trace captures nearly all of it. Messages expire with their trace. No hash is shared across traces or tenants, so one tenant can never probe whether another has stored some content.
- **Output becomes input.** The completion of step k is stored once as an output message. Step k+1's prompt references the same hash, if the SDK sends the same content.
- **Fallback.** Payloads that don't parse (non-GenAI spans, unknown formats, truncated JSON) are stored as one `raw` message, hashed over their exact bytes. They stay byte-identical, and only exact repeats dedup.
- **Large messages.** Messages over a threshold (default 64 KB) are written to one S3 object per worker flush. The message row then holds `(s3_key, offset, length)` instead of the content. This keeps a few very large tool outputs or documents out of ClickHouse merges.

**Data model changes** (to 02-high-level §6):

| Table | Engine | Sort key | Partition / TTL | Columns |
|---|---|---|---|---|
| `payload_messages` (new) | ReplacingMergeTree | `(tenant_id, trace_id, hash)` | `PARTITION BY toDate(received_at)`, TTL `received_at + 14 days` | tenant_id, trace_id, hash `FixedString(32)`, received_at, kind (`message` / `raw`), role, content `String CODEC(ZSTD)`, s3_key, s3_offset, s3_length, size_bytes |
| `spans` (changed) | unchanged | unchanged | unchanged | `payload_ref` is replaced by `input_manifest` and `output_manifest` (`Array(FixedString(32))`, ordered hashes) |

**Size check (A5 trace):** 22 unique messages (S, U, 10 × C, 10 × T) ≈ 0.56 MB. Manifests across the 10 LLM spans hold 110 hashes ≈ 3.5 KB. Storage is ≈ 2.24M traces/day × ≈ 0.57 MB ≈ 1.3 TB/day, ≈ 18 TB at 14 days, before compression (vs ≈ 101 TB).

**Retention.** A message's `received_at` is the first time it was seen, so it can expire slightly before a later span of the same trace that references it. The gap equals the trace's duration, which is minutes for A5 runs. The read path shows a missing message as "expired". No message outlives FR-STO-001.

### 5.3 Quota (Q11): raw bytes

Quota counts the **raw bytes received**, as now.

- **It can be enforced at the gateway.** The quota check and the head-based sampling decision happen there. Unique bytes are known only after the worker deduplicates, which would break the ≤ 10 s counter staleness in NFR-ISO-004 and the gateway's sampling decision.
- **Tenants can predict it.** It matches what their exporter sends and how the rate limit is measured.
- **It matches our costs up to the storage layer.** Gateway, network and S3-first PUT costs scale with raw bytes. Dedup savings are margin, or a pricing lever later.

### 5.4 Read path for one span

```mermaid
sequenceDiagram
    autonumber
    participant U as UI
    participant Q as Query API
    participant CH as ClickHouse
    participant S3 as S3 (payloads/)
    U->>Q: GET /api/spans/{span_id}/payload?trace_id=…&start_time=…
    Q->>Q: tenant from the user's session
    Q->>CH: SELECT input_manifest, output_manifest, truncated FROM spans WHERE tenant_id = ? AND trace_id = ? AND span_id = ? AND start_time BETWEEN ? ± 1 h
    CH-->>Q: ordered hash lists
    Q->>CH: SELECT hash, kind, role, content, s3_key, s3_offset, s3_length FROM payload_messages WHERE tenant_id = ? AND trace_id = ? AND hash IN (…)
    CH-->>Q: unique messages (one contiguous range of the sort key)
    opt any message stored in S3
        Q->>S3: GET with Range: bytes=offset–(offset+length−1), in parallel
        S3-->>Q: message content
    end
    Q->>Q: rebuild input and output in manifest order, mark missing hashes as expired
    Q-->>U: prompt, completion, tool input/output (+ truncated flag)
```

- **Cost:** two ClickHouse reads: a point lookup on `spans`, and one range scan of the trace's messages, because `(tenant_id, trace_id)` leads the sort key. S3 is touched only for messages over the threshold. For the step-10 prompt in A5 (≈ 126k tokens, ≈ 500 KB), the read is ≈ 20 messages from one sort-key range.
- **Whole-trace view:** loading every payload in a trace is the same second query without the `hash IN` filter. It reads the trace's unique bytes (≈ 0.56 MB) instead of every span's full payload (≈ 3.2 MB).

## 6. Consequences

### 6.1 Positive

- **Kinesis shrinks from ≈ 440 shards to ≈ 24–32.** The count is set by worker parallelism, not bytes (ADR-0003). Record size limits stop mattering.
- **The raw copy comes free.** The S3-first object is the 3-day copy for replay (FR-STO-004). The worker no longer writes one.
- **≈ 83% less payload storage.** ≈ 18 TB instead of ≈ 101 TB at 14 days, before compression. That makes inline storage in ClickHouse affordable.
- **Fast payload reads.** Most reads need no S3 call. Loading a whole trace reads only its unique bytes.
- **Idempotent payload writes.** A replayed record writes the same hashes, which collapse on merge.

### 6.2 Negative

| Consequence | Impact | Mitigation |
|---|---|---|
| Two durable writes before the ack | S3 tail latency adds to ack latency (NFR-PERF-004) | Measure in the load test (§6.4). If needed, combine requests over a few ms, or tune the PUT timeout and retry |
| S3 is on the ingest path | An S3 outage or throttling fails ingest (503) | Tenant-prefixed keys stay below per-prefix limits. Add S3 failure modes to 03-failure-modes |
| Payloads are no longer byte-identical | Formatting (whitespace, key order) can differ from what was sent | FR-STO-003 reworded to semantically identical. Unparseable payloads stay byte-identical |
| Parsing depends on the GenAI semconv version | A semconv change can stop messages from splitting | Pinned semconv version (C3). Unknown formats fall back to `raw` with no data loss |
| Dedup depends on SDKs resending identical content | If an SDK rewrites earlier messages, they don't match and savings drop | Track the dedup ratio per tenant (NFR-OPS-001) |
| Messages can expire just before late spans of a long trace | A span's metadata can outlive part of its payload by the trace's duration | Shown as "expired" in the UI. Negligible for minute-long runs |
| Duplicate message rows until merge | Two workers may write the same message for one trace | ReplacingMergeTree collapses them. Readers deduplicate by hash |

### 6.3 Harder later

- **Cross-trace dedup** (e.g. system prompts shared by every trace) would need a per-tenant scope. Each shared message would then live as long as its newest reference.
- **Changing the canonical form or the hash** makes new hashes differ from stored ones. This is safe, but dedup in a trace that spans the change is lost.

### 6.4 Follow-up changes

- [ ] 01-requirements FR-ING-006: "Return success only after the spans are durably written: payloads to object storage and a reference to the replicated queue."
- [ ] 01-requirements FR-STO-003: stored payloads are semantically identical to what was sent (same messages, order and content; formatting may differ). Payloads that can't be parsed are stored byte-identical.
- [ ] 01-requirements Q11: close (raw bytes).
- [ ] 02-high-level §3: Kinesis shards ≥ peak workers (≈ 24–32, ADR-0003). Remove the worker's raw-copy write.
- [ ] 02-high-level §5.1: write path per §5.1 of this ADR.
- [ ] 02-high-level §5.2: payload read per §5.4.
- [ ] 02-high-level §6: add `payload_messages`; replace `payload_ref` with the manifests.
- [ ] 02-high-level §10: close HQ2.
- [ ] ADR-0001 §6.4: tick the ADR-0002 item.
- [ ] 03-failure-modes: S3 PUT failure or throttling at the gateway, orphan objects, a reference whose object has expired, KMS throttling.
- [ ] Load test: ack p99 ≤ 500 ms with S3 PUT + Kinesis at peak; measured dedup ratio on the instrumented sample app (A5).

## 7. References

- Pro Git, "Git Internals – Git Objects": content-addressed storage (objects stored by the hash of their content).
- AWS, Kinesis Data Streams quotas and limits: per-shard write throughput and maximum record size.
- RFC 8785, JSON Canonicalization Scheme.
- Langfuse v3 architecture: events written to S3 first, with references queued for workers.

## 8. Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-01 | Hossam Hosny | First version: S3-first transport, hash per message scoped per trace, raw-byte quota |
| 2026-12-01 | Hossam Hosny | Raw-byte quota confirmed (Q11). Status → Accepted |
| 2026-12-05 | Hossam Hosny | Corrected the Kinesis shard count: ≥ worker count (≈ 24–32), not ≈ 3–5. Raw objects are named by request digest (ADR-0003) |
