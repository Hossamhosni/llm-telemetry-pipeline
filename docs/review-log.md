# Review log — design attack (ST-42)

| | |
|---|---|
| **Status** | Dispositions set (2026-12-18); fixes scheduled in ST-44, ST-47 and the thin slice |
| **Reviewer** | Claude (staff-level design review) |
| **Date** | 2026-12-16 |
| **Scope** | 01-requirements, 02-high-level, ADR-0001 to ADR-0004, 03-failure-modes (parts 1 and 2, including the uncommitted part 2) |

**How to use:** for each finding, set **Disposition** to one of `fixed` · `accepted risk` · `open`, and add a one-line note (the commit, the doc section, or why the risk is accepted). Severity: **Major** = breaks a stated requirement, contradicts another doc, or would mislead a reader; **Medium** = a real gap with a contained fix; **Low** = numbers or wording.

## Summary

| ID | Severity | Finding | Where | Disposition |
|---|---|---|---|---|
| R-01 | Major | The docs no longer agree with the ADRs; 02-high-level describes a rejected design | 01, 02, all ADR §6.4, FM §8–9 | open |
| R-02 | Major | Prompt/completion content may not arrive on spans at all | A8, C3, NG9, ADR-0002 §5.2 | open |
| R-03 | Major | Compressed vs decompressed bytes are never defined; decompression bomb | C1, FR-ING-002/003, ADR-0003 §4.4, §9 | open |
| R-04 | Major | `raw/` re-drive can't rebuild usage | ADR-0002 §5.1, ADR-0004 §4.1, KS-3, RU-2, WK-2 | open |
| R-05 | Major | Any cost recompute double-counts trace cost | ADR-0004 §4.2, P26, PG-3 | open |
| R-06 | Major | Q9 contradicts FR-ING-004; "flag partial traces" has no mechanism | FR-ING-004, Q9, QC-2 | open |
| R-07 | Major | Q3 is open and blocks the NFR-ISO-002 test | Q3, C1, NFR-ISO-002 | open |
| R-08 | Major | Q7 closed as "build delete-by-user" but nothing designs it | Q7, NFR-SEC-005, ADR-0001 §6.2, ADR-0003 §4.2 | accepted risk |
| R-09 | Major | One API key reads and writes; UI auth is undefined | NFR-SEC-001, 02 §5.2, §8 | open |
| R-10 | Medium | Trace list merges every trace state of a tenant per page | 02 §6, ADR-0004 §4.2 | open |
| R-11 | Medium | Search by model isn't served by `traces` | FR-QRY-002, ADR-0004 §4.2 | open |
| R-12 | Medium | Dedup ratio is optimistic: tool results and outputs are stored twice | ADR-0002 §5.2 | open |
| R-13 | Medium | Rollup window and TTL interact badly; rollup is heavy | ADR-0004 §4.2, P22, RU-1 | open |
| R-14 | Medium | Usage dedup assumes byte-identical retries | ADR-0004 §1, §4.4 | open |
| R-15 | Low | Availability target vs two 99.9% services in series | NFR-AVL-001, ADR-0002, KS-2 | accepted risk |
| R-16 | Low | Numbers and limits not updated after Q5 and Q6 | 02 §3, ADR-0003, Q5, Q6 | open |
| R-17 | Low | Missing components and incomplete traceability | 02 §2, §9, FM §4 | open |
| R-18 | Low | Parallel writes (P5) put never-acked data in the DLQ | P5, WK-2 | open |

## Findings

### R-01 · Major · The docs no longer agree with the ADRs

**Evidence.** 02-high-level still shows full spans in Kinesis (≈ 440 shards), the worker writing the raw copy, `payload_ref`, sum-based `traces`, a SummingMergeTree `usage`, a 404 from the Scores API, 7 gateways, and HQ1–HQ7 open. Its status line still says "pending ADR-0001". 01-requirements still says FR-ING-006 "durably written to the replicated queue" and FR-STO-003 "byte-identical", Q11 is open, the header says last updated 2026-11-20, and the `adr/` link is broken. Counted: 46 unchecked follow-ups (ADR-0001: 9, ADR-0002: 11, ADR-0003: 8, ADR-0004: 10, FM §9: 8), plus P1–P27 still to fold in (14 of them still Proposed). Part 2 of 03-failure-modes is uncommitted.

**Why it matters.** This is a portfolio repo. A reader who goes in file order (01 → 02) learns a design you rejected, and only finds out in the ADRs. It also makes this review harder: every finding has to name which version of the truth it's checking.

**Suggested fix.** Commit FM part 2. Then do one fold-in pass before any new design work: rewrite 02 §3, §5, §6, §8, §9 and §10 to the ADR decisions, and apply the 01-requirements follow-ups. Until that's done, add a banner to the top of 02 saying "§3–§10 superseded in part by ADR-0002 to ADR-0004". Add a reading order to the README.

**Disposition:** open. Fold-in: 02-high-level in ST-44; requirements, follow-ups and README in ST-47. Commit 03-failure-modes part 2 first.

### R-02 · Major · Prompt/completion content may not arrive on spans at all

**Evidence.** ADR-0002 §5.2 reads messages from span attributes (`gen_ai.input.messages` / `gen_ai.output.messages`). Depending on the semconv version and the instrumentation library, content has been carried as span attributes, as span events, or as log-based events emitted through the Logs API, and some libraries use their own names (e.g. OpenInference's `llm.input_messages.*`). NG9 says v1 ingests traces only.

**Why it matters.** G1 (see every prompt and completion) fails silently for any tenant whose instrumentation sends content as logs: their spans arrive with tokens and latency, but no prompts. Libraries with their own attribute names fall back to `raw`, so they get no dedup either.

**Suggested fix.** Pin the semconv version in C3 and write down which carriers you accept (span attributes; span events?). Decide whether to accept OTLP logs for GenAI events only, or to document that content must be on spans (with a Collector transform as the escape hatch). In the thin slice, test with two popular instrumentation libraries and record where each puts content.

**Disposition:** open. ST-47: pin the semconv version in C3; accept content as span attributes and span events; logs stay out (NG9), with a Collector transform documented as the workaround. Verify in ST-62.

### R-03 · Major · Compressed vs decompressed bytes are never defined

**Evidence.** The rate limit (5/50 MB/s), the quota (5/50 GB), the 4 MB request cap and the "reject from `Content-Length` before reading the body" check (ADR-0003 §4.4) never say whether they count wire bytes or decompressed bytes. OTLP exporters commonly gzip. The §9 capacity math uses uncompressed token bytes. FR-ING-002 bounds memory as concurrent requests × 4 MB.

**Why it matters.** Text compresses several times over, so the same tenant uses several times more or less quota depending on the reading. `Content-Length` gives only the compressed size, so the header-only check can't enforce a decompressed limit. A 4 MB gzip body can inflate to hundreds of MB, which breaks the memory bound (a decompression bomb).

**Suggested fix.** Define every limit on decompressed bytes, which matches §9 and the tenant's mental model. Keep the header check as a cheap first gate on wire bytes, and enforce the 4 MB decompressed cap with a streaming limit that aborts mid-inflate. Say this in C1, FR-ING-002 and FR-ING-003.

**Disposition:** open. ST-47: every limit counts decompressed bytes; the header check stays as a cheap first gate on wire bytes. Built in ST-52.

### R-04 · Major · `raw/` re-drive can't rebuild usage

**Evidence.** The raw object holds the kept spans after sampling (ADR-0002 §5.1). The usage record, which covers every received span including sampled-out ones, travels only in the Kinesis record. KS-3, WK-2 (DLQ re-drive), RU-2 and ADR-0004 §4.1 all say a re-drive from `raw/` is safe and leaves cost totals unchanged.

**Why it matters.** After records expire unread (KS-3) or a DLQ re-drive, `usage_requests` has no rows for that window, so tenant cost is undercounted. The RU-2 test as written ("daily totals equal the sum of the original requests") would fail.

**Suggested fix.** Write the usage record into the raw object as well (a header in the object, or S3 user metadata, which fits in 2 KB). `raw/` then becomes a complete replay source, and the worker reads usage from the object rather than from the record.

**Disposition:** open. ST-44: amend ADR-0002 so the usage record goes inside the raw object. Built in ST-54.

### R-05 · Major · Any cost recompute double-counts trace cost

**Evidence.** `traces.span_usage` is a set of `(span_id, input_tokens, output_tokens, cost_usd)` (ADR-0004 §4.2). Copies with different values both stay in the set; ADR-0004 calls this "vanishingly rare". But P26 adds a recompute job for price mistakes, and any re-drive after a price change recomputes cost with the new table. The gateway (usage) and the worker (spans) may also hold different cached price versions for a while.

**Why it matters.** The rare case is now a designed workflow. A price fix or a re-drive inserts a second tuple for every affected span, which doubles those traces' cost permanently, and the reconciliation in QS-6 will fire.

**Suggested fix.** Store tokens and model, not cost: `(span_id, model, input_tokens, output_tokens)` in the set, and `tokens` in `usage_requests`. Compute cost at read time (and in the rollup) from a versioned price dictionary in ClickHouse, keyed by model and effective date. P26 then becomes "fix the price and rerun the rollup", and recompute never touches stored rows.

**Disposition:** open. ST-44: amend ADR-0004 to keep tokens and model in the `traces` set and compute cost at read time from a versioned price dictionary. P26 becomes "fix the price, rerun the rollup".

### R-06 · Major · Q9 contradicts FR-ING-004

**Evidence.** FR-ING-004's acceptance says "every stored trace has all of its spans". Q9 is closed as "accept partial traces, and flag them". Separately, gateways learn the global count up to 10 s apart (QC-2), so they switch to sampling at different moments, and even a kept trace can lose spans on a gateway that switched earlier. None of the docs say who sets the flag, or how: spans stored before the switch were written before anyone knew the trace would be cut.

**Why it matters.** The acceptance test can't pass as written, and the UI can't show the "partial" state FR-QRY-004 asks for.

**Suggested fix.** Reword FR-ING-004: complete for traces that start after sampling begins; partial allowed for traces in flight at the switch. For the flag, record per tenant the time sampling started (it's already in Redis). Then derive the flag at read time: a trace whose time range spans that moment, and whose trace-ID hash isn't a kept one, is partial.

**Disposition:** open. ST-47: reword the FR-ING-004 acceptance; derive the partial flag at read time from the time sampling started.

### R-07 · Major · Q3 is open and blocks the NFR-ISO-002 test

**Evidence.** At its rate limit, a tenant uses its daily quota in about 17 minutes: 5 GB ÷ 5 MB/s ≈ 1,000 s, and the same for Pro (50 GB ÷ 50 MB/s). NFR-ISO-002's test runs a Pro tenant at 50 MB/s for 1 hour, so it crosses quota at minute 17, and what happens to a Pro tenant over quota is Q3, still open.

**Why it matters.** The headline hot-partition test has undefined behaviour for its last 43 minutes. This also matters for the story you tell: rate limits are about 86× a tenant's average daily rate, so they only govern bursts, and quota is what caps sustained load.

**Suggested fix.** Close Q3: same sampling as Normal, or overage. Restate NFR-ISO-002 so it stays within quota (e.g. a test tenant with its quota lifted), and say in C1 that the rate limit governs bursts and the quota governs sustained volume.

**Disposition:** open. ST-47: close Q3 as same sampling as Normal, since billing is out of scope (§10). Restate NFR-ISO-002 with a quota-lifted test tenant.

### R-08 · Major · Delete-by-user is decided but not designed

**Evidence.** Q7 is closed as "we need a delete-by-user-id API", but there is no FR for it, NFR-SEC-005 still says erasure is satisfied by expiry, and ADR-0001 §6.2 still treats an explicit delete API as open. `raw/` objects hold many users' spans per request. `payloads/` objects mix tenants and users (ADR-0003 §4.2). Kinesis holds records for 24 h.

**Why it matters.** The requirements promise something the storage layout can't do quickly: raw and large-message objects can't be rewritten per user, so a user's data survives the "delete" until those objects expire (3 and 14 days).

**Suggested fix.** Either reopen Q7 and keep expiry-only for v1 (honest and cheap), or add an FR with a stated deletion SLA: ClickHouse lightweight deletes on `spans`, `traces`, `scores` and `payload_messages` for the user's trace IDs; `raw/` removed by its 3-day expiry; `payloads/` at 14 days, unless large messages move to per-tenant objects.

**Disposition:** accepted risk. Reopen Q7: v1 deletes only by 14-day expiry; a delete-by-user API moves to v2 as a non-goal with its reason (ST-47).

### R-09 · Major · One API key reads and writes; UI auth is undefined

**Evidence.** NFR-SEC-001: "every ingest and query request is authenticated by a tenant API key". 02 §5.2 takes the tenant "from the user's session", but no doc defines users, sessions or login, and the out-of-scope list excludes account management beyond keys.

**Why it matters.** Ingest keys live in application configs, Collectors and sometimes client-side code: they leak. With one key type, a leaked ingest key reads every prompt and completion the tenant ever sent.

**Suggested fix.** Scoped keys: ingest (write spans and scores only), read (query API), admin (keys and tiers). For the UI, pick a minimal login (OIDC/SSO, or a user table with a tenant role) and say how a session maps to a tenant. Update NFR-SEC-001 and the persona table.

**Disposition:** open. ST-47: ingest, read and admin key scopes in NFR-SEC-001; minimal OIDC login for the UI. Not accepted as a risk: a leaked ingest key would expose every prompt.

### R-10 · Medium · Trace list merges every trace state of a tenant per page

**Evidence.** `traces` is sorted by `(tenant_id, trace_id)` with no time (02 §6). "Newest first, paginated" needs `min(start_time)` for every trace of the tenant before it can sort. If the same query also selects tokens and cost, ClickHouse merges every `span_usage` set (≈ 1 KB each) before applying the `LIMIT`. One trace's states can also sit in several daily partitions (spans crossing midnight, late spans up to 3 days by Q10), so they never merge on disk.

**Why it matters.** A Pro tenant has ≈ 217k traces over 14 days, so each list page merges ≈ 200+ MB of set states. That's not obviously inside the 5 s p95 when several users of that tenant browse at once.

**Suggested fix.** Two-step query: page by `min(start_time)` reading only the small columns, then fetch the summaries for the 50 trace IDs on the page. Or add a projection ordered by `(tenant_id, start_time)`. Measure both in the thin slice.

**Disposition:** open. Two-step query is the default in ST-59; measure in ST-62.

### R-11 · Medium · Search by model isn't served by `traces`

**Evidence.** FR-QRY-002 filters by model. `traces` has `has_error` but no model column (ADR-0004 §4.2), so a model filter must scan `spans`.

**Suggested fix.** Add `models` as `groupUniqArray(model)`: it's a set, so it's idempotent and fits ADR-0004's rule.

**Disposition:** open. ST-44: add `models` as a `groupUniqArray` set in `traces`.

### R-12 · Medium · Dedup ratio is optimistic

**Evidence.** L3a splits messages only for LLM spans; other spans fall back to `raw` (ADR-0002 §5.2). Each tool result T is therefore stored once on the tool span (raw bytes) and again as a tool message in the next LLM span's input. Output messages also carry fields input history doesn't (e.g. a finish reason), so a completion won't hash equal to the same assistant message in the next prompt unless canonicalisation strips them.

**Numbers (A5).** Unique tokens rise from 139k to ≈ 139k + 110k (nT) + 20k (nC) ≈ 269k ≈ 1.08 MB per trace. That's ≈ 2.4 TB/day and ≈ 34 TB at 14 days, not ≈ 18 TB: about a 67% saving rather than 83%.

**Suggested fix.** Canonicalise tool-span results and output messages into the same form as input-history entries (role, content, tool call ID) before hashing. Measure the real ratio in the thin slice, and update ADR-0002 §5.2's size check.

**Disposition:** open. Canonicalise tool results and outputs in ST-57; measure in ST-62. Until then ADR-0002 states 18–34 TB as a range.

### R-13 · Medium · Rollup window and TTL interact badly; the rollup is heavy

**Evidence.** The rollup rewrites a fixed "last 3 days" (ADR-0004 §4.2). P22 raised `usage_requests` TTL to 7 days and RU-1 says "a multi-day outage loses nothing". Each run groups ≈ 80M rows by a 32-byte digest, every 5 minutes.

**Why it matters.** After a 5-day outage, the first run rewrites only 3 days, so days 4–5 are never rolled up. If an operator widens the window past the TTL, the rollup overwrites old days with partial sums. The steady load (several GB of hash table every 5 minutes) competes with queries, and §7.2 sheds the rollup first.

**Suggested fix.** Roll up every day changed since the last successful run (a watermark), and reject a window ≥ TTL − 1 day. Rewrite today and yesterday every 5 minutes, and older days hourly.

**Disposition:** open. ST-44: rollup works from a watermark, with a guard that the window stays under TTL − 1 day.

### R-14 · Medium · Usage dedup assumes byte-identical retries

**Evidence.** `usage_requests` dedups by request digest (ADR-0004 §1, §4.4). That holds only if a retry resends the same bytes. A Collector that re-marshals from its queue, replays its persistent queue after a restart, or splits a batch on retry produces a new digest for the same spans.

**Why it matters.** Those retries are billed twice. It may well fit inside NFR-CST-001's ±5%, but no doc has measured it.

**Suggested fix.** Measure digest stability with the SDK exporter and the Collector in the thin slice. If it's poor, carry span keys in the usage record and dedup by `(trace_id, span_id)` in the rollup.

**Disposition:** open. Measure in ST-62. Within ±5% it becomes accepted risk; above that, dedup by span key.

### R-15 · Low · Availability target vs two 99.9% services in series

**Evidence.** NFR-AVL-001 targets 99.9% ingest. Since ADR-0002, every ack needs both S3 and Kinesis (and KMS). Each has a 99.9% SLA, so in series that's ≈ 99.8% on paper.

**Suggested fix.** State the assumption that actual availability is well above the SLAs, or lower the target, or design KS-2's "ack on S3 alone, enqueue the reference later" fallback.

**Disposition:** accepted risk. ST-47: note on NFR-AVL-001 that real availability is well above the SLAs; the S3-only ack fallback is a future option.

### R-16 · Low · Numbers and limits not updated after Q5 and Q6

**Evidence.** Q5 sizes the gateway for peak + 3 Pro + 20 Normal tenants at full rate: 336 + 150 + 100 ≈ 586 MB/s ≈ 12 instances, but 02 §3 still says 7. Redis is sized at 3,500 ops/s for 10 s syncs, but ADR-0003 syncs rate limits every 1 s, which is up to ≈ 35k ops/s (still fine for Redis). Q6's span-count limits (1,000/10,000 spans/s) are not in C1, FR-ING-003 or ADR-0003. They also can't be checked from headers: a span count needs the body decoded.

**Suggested fix.** Update 02 §3. Add Q6 to C1 and FR-ING-003, enforced after decoding.

**Disposition:** open. ST-44 sizing (≈ 12 gateways, Redis ops); ST-47 adds the span-count limits, enforced after decoding.

### R-17 · Low · Missing components and incomplete traceability

**Evidence.** KCL's lease table (DynamoDB) is a hard dependency of the workers but isn't in 02 §2 or 03. FR-ADM-002 (quota notifications at 80% and 100%) has no component that sends them. 02 §9 maps about 15 of the ≈ 45 requirements.

**Suggested fix.** Add the lease table and a notifier (it can read Redis counters) to §2 and 03. Complete the traceability table during the R-01 fold-in pass.

**Disposition:** open. ST-44 adds the lease table and a quota notifier to §2; ST-47 completes traceability.

### R-18 · Low · Parallel writes (P5) put never-acked data in the DLQ

**Evidence.** With parallel writes, Kinesis can succeed while the S3 PUT fails. The gateway returns 503, but the reference is already in the stream. If the exporter retries, the object appears and all is well. If it gives up, the worker waits out the grace period and sends the record to `dlq/` (WK-2), where it looks like acknowledged data that was lost.

**Suggested fix.** Treat "object still missing after the grace period" as never acknowledged: count it and drop it, rather than sending it to the DLQ. Or keep the writes serial and hedge only the S3 PUT.

**Disposition:** open. ST-44: keep parallel writes; a reference whose object is still missing after the grace period counts as never acknowledged (count it and drop it, no DLQ).

## Change history

| Date | Author | Change |
|---|---|---|
| 2026-12-16 | Claude | First attack: R-01 to R-18 |
| 2026-12-18 | Hossam Hosny | Dispositions: 16 open (fixes scheduled), 2 accepted risk (R-08, R-15) |
