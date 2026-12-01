# llogr storage design: compacted S3 layout, prefix-per-month retention, billing from S3

| | |
|---|---|
| **Status** | Draft |
| **Date** | 2026-12-01 |
| **Replaces** | The hourly per-batch layout attempt (kept on branch `wip/hourly-layout`, not merged) |

## Problem

- Every ingest request creates its own object (and, in the old layout, a `.sessions` pointer object too). So the object count grows with traffic.
- Listing, search and session lookup all need `LIST` calls plus one `GET` per batch.
- ClickHouse keeps data for only 90 days, so billing for older months is lost. S3 holds the only long-term cost data (`cost`, `input_cost` and `output_cost` are written into every event by `_enrich_event`). It has no retention policy.

## Decisions

1. **Storage is Huawei OBS** (S3-compatible).
2. **No lifecycle rules.** Retention means dropping a whole month by name. The credentials can't create buckets (verified on OBS 2026-12-01: `CreateBucket` and `ListBuckets` → AccessDenied), so a month is a **key prefix** in the shared bucket, not a bucket of its own. Remove the `expiration_days` lifecycle code.
3. **Ingest stays exactly as it is now** (current key layout, current bucket). A compaction job merges each finished day into one Parquet file per owner per day, under that month's prefix, and deletes the originals. The object count then depends on owners × days, not on traffic.
4. **Migration is the same compaction job,** running through the existing backlog from the oldest day forward. There's no separate migration script.
5. **No pointer objects in compacted data.** The Parquet files (sorted by `session_id`) and the daily billing totals act as the index. The ingest bucket keeps writing `.sessions` pointers for now, and they are deleted together with their batches.
6. **S3 is the source of truth for billing.** Billing endpoints no longer need ClickHouse.

## Layout

Everything lives in the one shared bucket (`lt-tagme` on the load-test environment). There are two sibling prefixes, so listing the ingest data never walks over compacted data and the other way round:

```
{bucket}/
  {key_prefix}/                                   ingest (current layout, unchanged; drained by compaction)
    {pk}/{session}_{trace}_{type}_{hash}_{ts}_{uuid}.jsonl   one object per ingest request; ts = ingest time
    {pk}/.sessions/{session_id}/{uuid}                       session pointer (transient)
    {pk}/media/**                                            media (not compacted)

  {archive_prefix}/                               compacted; default {key_prefix}-archive
    2026-12/logs/dt=2026-12-01/{pk}/part-0.parquet           sorted by (session_id, start_time)
    2026-12/logs/dt=2026-12-01/_billing.parquet              daily billing totals (see below)
    2026-12/logs/dt=2026-12-01/_SUCCESS                      written last; marks the day as compacted
    billing/2026-11.parquet                                  billing totals for a closed month; never dropped
```

- **Days are assigned by ingest time,** the `ts` in the key, which `save_batch_to_s3` sets from `datetime.now()`. They are not assigned by the event's own timestamp. That way a late event never lands in a day that has already been compacted or a month that has already been closed. The event timestamp is still stored as a column (`start_time`).
- **`archive_prefix` must not start with `{key_prefix}/`:** super-admin listing and the compaction scan both list all of `{key_prefix}/`.
- **No bucket admin needed:** each month is just a new prefix, so nothing has to be created ahead of time and CORS is inherited from the bucket.
- Pointing the data at a dedicated bucket later (if the platform team grants one) only changes `bucket` + `archive_prefix` in config.

## Write path

1. **Ingest:** no change.
2. **Daily compaction** handles each day D whose end is more than a grace period in the past. It starts from the oldest such day under the ingest prefix. Steps:
   1. List the ingest prefix and take batch objects whose key `ts` falls in day D.
   2. Write `{archive_prefix}/YYYY-MM/logs/dt=D/{pk}/part-0.parquet`, sorted by `(session_id, start_time)`, aiming for row groups of about 64–128 MB.
   3. Write `{archive_prefix}/YYYY-MM/logs/dt=D/_billing.parquet`.
   4. Write `{archive_prefix}/YYYY-MM/logs/dt=D/_SUCCESS`.
   5. Delete those batch objects and their `.sessions` pointers from the ingest prefix.

   Running it again is safe: it overwrites the same keys, and originals are deleted only after `_SUCCESS` exists.

   A one-off job and the daily schedule both run the same loop ("compact every finished day still under the ingest prefix"). On the first run it chews through the historical backlog. After that it handles one day per run.

3. **Later (optional): buffering at ingest** to cut the number of ingest objects. A buffered batch mixes sessions, so it needs a new key format under the ingest prefix. Compaction will then learn to parse both formats.

## Read path

Each day is read from exactly one place:

```
for each day D in range:
    {archive_prefix}/YYYY-MM/logs/dt=D/_SUCCESS exists → compacted Parquet
    otherwise                                          → ingest prefix (current code path, filter by key ts)
```

This means a day caught mid-compaction is never read twice, so no event comes back twice. DuckDB answers the whole range in one query: `read_parquet([...compacted days]) UNION ALL read_json([...ingest keys])`. A range that crosses months reads from more than one month prefix.

While the backlog is being migrated, reads of not-yet-compacted history still go through the existing code. Once the backlog is drained, the ingest prefix holds only about the last day of data, so listing its whole contents is cheap.

**Session lookup:**
- **Compacted days:** read the `_billing.parquet` files for the window to find which days the session appears in. Then fetch only the matching row groups of those days' Parquet files, about 20 range GETs per week.
- **Days not yet compacted:** use the existing `.sessions` pointers.
- **Empty or `none` session ids are refused.**

## Billing (S3 as source of truth)

### Daily totals: `logs/dt=D/_billing.parquet`

The finest level of detail kept is one row per day, owner, session, **trace**, model and provider. Trace is included because most measured traffic has no session (see Measured):

| column | |
|---|---|
| `dt` | ingest day |
| `project_id` | `tenant/user` (public key) |
| `session_id` | `''` / `none` for events without a session |
| `trace_id` | always set; the drill-down key for sessionless traffic |
| `model`, `provider` | |
| `requests` | number of generation events |
| `input_tokens`, `output_tokens`, `total_tokens` | |
| `input_cost`, `output_cost`, `cost` | USD |
| `first_ts`, `last_ts` | first and last event time for this session in this group |

Size: one row per trace per model per day. On `lt-tagme` that's at most about 3k rows/day and about 100k rows/month, a few MB as Parquet.

### Month close: `{archive_prefix}/billing/YYYY-MM.parquet`

Once every day of month M has `_SUCCESS`, a close job joins that month's daily totals into one file under the permanent `billing/` prefix. The file has the same columns and the same level of detail. It is written once and never changed.

### Endpoints

`/api/public/billing/summary` and `/billing/export` use DuckDB:

- **Closed months:** read `{archive_prefix}/billing/YYYY-MM.parquet`.
- **The current month:** read `{archive_prefix}/YYYY-MM/logs/dt=*/_billing.parquet` for compacted days. For days not compacted yet, add up the cost columns from the ingest prefix (at most about a day of data once the backlog is drained).
- Totals per org and per user are a `GROUP BY` over these rows. Role scoping stays the same as now (filter on a `project_id` prefix).
- No dependency on ClickHouse. ClickHouse is still optional for dashboards and search.

### Retention

`llogr drop-month YYYY-MM` deletes everything under `{archive_prefix}/YYYY-MM/`, which is a few hundred objects after compaction: a handful of `DeleteObjects` calls. It also deletes that month's media (see open questions). **It refuses to run unless `{archive_prefix}/billing/YYYY-MM.parquet` exists.** So dropping logs never deletes billing history.

## Session download (drill-down from billing)

Going from a bill to the sessions behind it:

1. **Billing summary** shows totals by org and user.
2. **User breakdown** comes from the same billing totals at full detail: one line per session (traces grouped), plus one line per trace for sessionless traffic, with model, tokens and cost. This is cheap and works for any month, including dropped ones.
3. **Session / trace download:** `GET /api/public/sessions/{session_id}/export?period=YYYY-MM`, or `/traces/{trace_id}/export` for sessionless traffic (both scoped like billing), works like this:
   - Take the session's days and owner from the billing totals. That gives an exact list of days, so there's no lookback guesswork.
   - Read the matching row groups from `{archive_prefix}/YYYY-MM/logs/dt=D/{pk}/part-0.parquet`. Read the ingest prefix (via `.sessions` pointers) for days not yet compacted.
   - Return the events (with prompts, completions and cost per generation) as JSONL, or as CSV with one row per generation.

**Limit:** step 3 needs the month's prefix to still exist. After `drop-month`, the cost lines for each session (step 2) are still there, but the content of prompts and completions is gone. How long months are kept decides how far back full session download works.

Sessionless events are drilled into by `trace_id` instead (step 3, trace download). Parquet files are sorted by `(session_id, start_time)`; a trace lookup still prunes row groups by `start_time` using the billing row's `first_ts`/`last_ts`, but not by id. If trace downloads get slow, sort sessionless rows by `trace_id` within the file.

## Object count and request cost (example: 200k requests/day, 50 owners, 2 replicas)

| | Objects (90 days) | Requests per day |
|---|---|---|
| Old layout | ~36M | ~400k PUT |
| This design, ingest unchanged | ~4.5k Parquet + 90 `_billing` + ≤~400k in ingest prefix (1 day) | ~400k PUT at ingest + ~400k GET/DELETE by compaction |
| + buffering at ingest (later) | ~4.5k Parquet + 90 `_billing` + ≤~6k in ingest prefix | ~6k PUT + ~6k GET + ~6k DELETE |

## Measured: `lt-tagme` bucket, prefix `tagme-lt-ailogs/` (2026-12-01, `storage_probe.py count`)

| | objects | size |
|---|---|---|
| batch | 23,658 | 3.3 GB |
| batch with `/` in trace_type (reported as "other") | 8,683 | 2.2 GB |
| `.sessions` pointers | 11,686 | 2.3 MB |
| media | 26,039 | 1.9 GB |
| **total** | **70,066** | **~7.4 GB** |

- The data covers 108 days with data (2026-03-29 … 2026-10-29) and 11 owners, spread over 8 months. Ingest averages about 220 batches/day; the busiest days had about 2,800 batches and about 370 MB.
- **After compaction:** about 380 log objects (164 Parquet + 108 `_billing` + 108 `_SUCCESS`), down from about 44k batch+pointer objects. The largest daily Parquet file per owner would hold a few hundred MB of JSON before compression.
- **Listing is slow:** listing 70k objects took **66 s**, about 1,000 objects per second, which works out to one ~1 s page per 1,000 keys. Every current list/search request lists the whole prefix of an owner or org, so latency grows with history. At this scale that hurts more than the object count does.
- **Media (26k objects) is now the largest group,** and it isn't compacted. It needs its own retention decision (see open questions).
- **Keys with `/` in trace_type (pre-existing bug).** Model names such as `openai/gpt-4o` are used as the trace type. `sanitize_trace_type` replaces only `_`, so the `/` adds extra path segments to the key. `parse_key_meta` then fails on these keys, so the service's list, search and presign endpoints silently skip them: **8,683 batches / 2.2 GB are invisible today.** Compaction must parse these keys from the right (`storage_probe.parse_batch_key` shows how). Ingest should also replace `/`.
- **Most batches have no session, and that's real, not a key artifact.** `duckdb --sessions 200` found **no `fb-*` batches at all**, so Langfuse-protocol clients always send `X-Session-Id`. The sessionless batches are `none`. They come from OTEL ingest (`routes/otel.py`: header default `none`), where the spans carried no `session.id`, ADK `session_id` or `gen_ai.conversation.id` attribute. `processing.ingest` then stamps `none` into the body too. So bodies don't hold a hidden session: **billing drill-down must support `trace_id`** for this traffic. The long-term fix is on the client side (OTEL agents setting `session.id`).

## Migration

Migration isn't a separate step: the compaction job running over the existing backlog *is* the migration (see Write path).
- It skips `media/`, which stays under the ingest prefix unchanged.
- `.sessions/` pointers are deleted along with their batches.
- The `ts` in old keys is already ingest time, so historical days are partitioned the same way as new ones.
- Billing for historical months is closed once their days are compacted.

To watch during the backlog run: OBS request rate and cost. The job should be throttled, e.g. a limited number of days at once, and able to resume (`_SUCCESS` per day makes it resumable).

## Open questions / to verify

- ~~DuckDB `httpfs` against OBS~~ — confirmed working (2026-12-01, DuckDB 1.5.3, `url_style=path`, `ssl=true`).
- ~~Parquet range reads on OBS~~ — confirmed: a `session_id` filter on a 4.1 MB, 20-row-group file fetched **204 KB in 2 ranged GETs (0.16 s)**, against 0.90 s for a full scan. Row-group pruning works, so no session index is needed.
- **Compaction must pin the schema.** DuckDB infers `session_id` as `UUID` from the JSONL (`UUID('3d3e5fed-…')`). Other batches have non-UUID ids (`fb-…`, `none`, free text), so union-by-name across files would conflict. Read the JSONL with explicit `VARCHAR` columns for the id fields (`session_id`, `trace_id`, `id`, `project_id`, …), or cast them before writing Parquet.
- ~~Bucket per month~~ — not possible: `CreateBucket`/`ListBuckets` are denied on OBS (2026-12-01). The design uses month prefixes under `{archive_prefix}`.
- **Media retention:** 26k objects, not compacted. Keep media with its month (and drop it with that month), or keep it forever?
- **Drill-down unit:** by session or by trace, depending on the `--sessions` result.

- Grace period before compaction, and before month close (to allow for retries from clients that buffer).
- Find out whether any external client uses the presigned per-batch URLs (`/logs/urls`). Batches no longer exist as separate files.
- Freshness: whether daily compaction is enough, or hourly with a nightly merge is needed.
- Whether ingest-time `ts` in old keys is reliable for the whole history (clock skew between replicas).
- Billing numbers move from ClickHouse event time to S3 ingest time. Check how much they differ near month boundaries before switching.
