# llogr storage design: compacted S3 layout, bucket-per-month retention, billing from S3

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
2. **No lifecycle rules.** Retention means dropping a whole month's bucket by name. Remove the `expiration_days` lifecycle code.
3. **Ingest stays exactly as it is now** (current key layout, current bucket). A compaction job merges each finished day into one Parquet file per owner per day, in a monthly bucket, and deletes the originals. The object count then depends on owners × days, not on traffic.
4. **Migration is the same compaction job,** running through the existing backlog from the oldest day forward. There's no separate migration script.
5. **No pointer objects in compacted data.** The Parquet files (sorted by `session_id`) and the daily billing totals act as the index. The ingest bucket keeps writing `.sessions` pointers for now, and they are deleted together with their batches.
6. **S3 is the source of truth for billing.** Billing endpoints no longer need ClickHouse.

## Layout

```
{ingest bucket}  (current bucket, layout unchanged; never dropped, drained by compaction)
  {pk}/{session}_{trace}_{type}_{hash}_{ts}_{uuid}.jsonl     one object per ingest request; ts = ingest time
  {pk}/.sessions/{session_id}/{uuid}                         session pointer (transient)
  {pk}/media/**                                              media (not compacted, unchanged)

{bucket_prefix}-2026-12/                                     one bucket per calendar month, compacted data only
  logs/dt=2026-12-01/{public_key}/part-0.parquet             sorted by (session_id, start_time)
  logs/dt=2026-12-01/_billing.parquet                        daily billing totals (see below)
  logs/dt=2026-12-01/_SUCCESS                                written last; marks the day as compacted

{bucket_prefix}-billing/                                     permanent, never dropped
  2026-11.parquet                                            billing totals for a closed month
```

- **Days are assigned by ingest time,** the `ts` in the key, which `save_batch_to_s3` sets from `datetime.now()`. They are not assigned by the event's own timestamp. That way a late event never lands in a day that has already been compacted or a month that has already been closed. The event timestamp is still stored as a column (`start_time`).
- **Bucket limit:** OBS allows 100 buckets per account by default. Monthly buckets give more than 8 years; daily ones would run out in about 3 months. OBS bucket names are unique across all of OBS, so `bucket_prefix` must be one of our own.
- **Each month's bucket is created ahead of time** by the compaction job, with CORS applied.

## Write path

1. **Ingest:** no change.
2. **Daily compaction** handles each day D whose end is more than a grace period in the past. It starts from the oldest such day in the ingest bucket. Steps:
   1. List the ingest bucket and take batch objects whose key `ts` falls in day D.
   2. Write `logs/dt=D/{pk}/part-0.parquet` to bucket `{bucket_prefix}-YYYY-MM(D)`, sorted by `(session_id, start_time)`, aiming for row groups of about 64–128 MB.
   3. Write `logs/dt=D/_billing.parquet`.
   4. Write `logs/dt=D/_SUCCESS`.
   5. Delete those batch objects and their `.sessions` pointers from the ingest bucket.

   Running it again is safe: it overwrites the same keys, and originals are deleted only after `_SUCCESS` exists.

   A one-off job and the daily schedule both run the same loop ("compact every finished day still in the ingest bucket"). On the first run it chews through the historical backlog. After that it handles one day per run.

3. **Later (optional): buffering at ingest** to cut the number of ingest objects. A buffered batch mixes sessions, so it needs a new key format in the ingest bucket. Compaction will then learn to parse both formats.

## Read path

Each day is read from exactly one place:

```
for each day D in range:
    {bucket_prefix}-YYYY-MM/logs/dt=D/_SUCCESS exists → compacted Parquet
    otherwise                                         → ingest bucket (current code path, filter by key ts)
```

This means a day caught mid-compaction is never read twice, so no event comes back twice. DuckDB answers the whole range in one query: `read_parquet([...compacted days]) UNION ALL read_json([...ingest keys])`. A range that crosses months reads from more than one bucket.

While the backlog is being migrated, reads of not-yet-compacted history still go through the existing code. Once the backlog is drained, the ingest bucket holds only about the last day of data, so listing its whole contents is cheap.

**Session lookup:**
- **Compacted days:** read the `_billing.parquet` files for the window to find which days the session appears in. Then fetch only the matching row groups of those days' Parquet files, about 20 range GETs per week.
- **Days not yet compacted:** use the existing `.sessions` pointers.
- **Empty or `none` session ids are refused.**

## Billing (S3 as source of truth)

### Daily totals: `logs/dt=D/_billing.parquet`

The finest level of detail kept is one row per day, owner, session, model and provider:

| column | |
|---|---|
| `dt` | ingest day |
| `project_id` | `tenant/user` (public key) |
| `session_id` | `''` for events without a session |
| `model`, `provider` | |
| `requests` | number of generation events |
| `input_tokens`, `output_tokens`, `total_tokens` | |
| `input_cost`, `output_cost`, `cost` | USD |
| `first_ts`, `last_ts` | first and last event time for this session in this group |

Size: one row per active session per model per day, which is a few thousand rows and a few hundred KB.

### Month close: `{bucket_prefix}-billing/YYYY-MM.parquet`

Once every day of month M has `_SUCCESS`, a close job joins that month's daily totals into one file in the permanent billing bucket. The file has the same columns and the same level of detail. It is written once and never changed.

### Endpoints

`/api/public/billing/summary` and `/billing/export` use DuckDB:

- **Closed months:** read `{bucket_prefix}-billing/YYYY-MM.parquet`.
- **The current month:** read `logs/dt=*/_billing.parquet` for compacted days. For days not compacted yet, add up the cost columns from the ingest bucket (at most about a day of data once the backlog is drained).
- Totals per org and per user are a `GROUP BY` over these rows. Role scoping stays the same as now (filter on a `project_id` prefix).
- No dependency on ClickHouse. ClickHouse is still optional for dashboards and search.

### Retention

`llogr drop-month YYYY-MM` deletes everything in that month's bucket and then the bucket itself. **It refuses to run unless `{bucket_prefix}-billing/YYYY-MM.parquet` exists.** So dropping logs never deletes billing history.

## Session download (drill-down from billing)

Going from a bill to the sessions behind it:

1. **Billing summary** shows totals by org and user.
2. **User breakdown** comes from the same billing totals at full detail: one line per session with model, tokens and cost. This is cheap and works for any month, including dropped ones.
3. **Session download:** `GET /api/public/sessions/{session_id}/export?period=YYYY-MM` (scoped like billing) works like this:
   - Take the session's days and owner from the billing totals. That gives an exact list of days, so there's no lookback guesswork.
   - Read the matching row groups from `logs/dt=D/{pk}/part-0.parquet`. Read the ingest bucket (via `.sessions` pointers) for days not yet compacted.
   - Return the events (with prompts, completions and cost per generation) as JSONL, or as CSV with one row per generation.

**Limit:** step 3 needs the month's bucket to still exist. After `drop-month`, the cost lines for each session (step 2) are still there, but the content of prompts and completions is gone. How long buckets are kept decides how far back full session download works.

Events without a `session_id` are grouped under `''`. You can see their total cost, but you can't download them as a session. Exporting them by `trace_id` is a possible later addition.

## Object count and request cost (example: 200k requests/day, 50 owners, 2 replicas)

| | Objects (90 days) | Requests per day |
|---|---|---|
| Old layout | ~36M | ~400k PUT |
| This design, ingest unchanged | ~4.5k Parquet + 90 `_billing` + ≤~400k in ingest bucket (1 day) | ~400k PUT at ingest + ~400k GET/DELETE by compaction |
| + buffering at ingest (later) | ~4.5k Parquet + 90 `_billing` + ≤~6k in ingest bucket | ~6k PUT + ~6k GET + ~6k DELETE |

## Migration

Migration isn't a separate step: the compaction job running over the existing backlog *is* the migration (see Write path).
- It skips `media/`, which stays in the ingest bucket unchanged.
- `.sessions/` pointers are deleted along with their batches.
- The `ts` in old keys is already ingest time, so historical days are partitioned the same way as new ones.
- Billing for historical months is closed once their days are compacted.

To watch during the backlog run: OBS request rate and cost. The job should be throttled, e.g. a limited number of days at once, and able to resume (`_SUCCESS` per day makes it resumable).

## Open questions / to verify

- ~~DuckDB `httpfs` against OBS~~ — confirmed working (2026-12-01).

- Grace period before compaction, and before month close (to allow for retries from clients that buffer).
- Find out whether any external client uses the presigned per-batch URLs (`/logs/urls`). Batches no longer exist as separate files.
- Freshness: whether daily compaction is enough, or hourly with a nightly merge is needed.
- Whether ingest-time `ts` in old keys is reliable for the whole history (clock skew between replicas).
- Billing numbers move from ClickHouse event time to S3 ingest time. Check how much they differ near month boundaries before switching.
