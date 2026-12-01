# llogr storage design: one Parquet store, daily compaction, prefix-per-month retention, billing from S3

| | |
|---|---|
| **Status** | Draft |
| **Date** | 2026-12-01 |
| **Replaces** | The hourly per-batch layout attempt (kept on branch `wip/hourly-layout`, not merged) |

## Problem

- Every ingest request creates its own object, plus a `.sessions` pointer object. So the object count grows with traffic.
- Keys have no date in them, so listing, search and session lookup must `LIST` an owner's whole history and then `GET` each batch.
- ClickHouse keeps data for only 90 days, so billing for older months is lost. S3 holds the only long-term cost data (`_enrich_event` writes `cost`, `input_cost` and `output_cost` into every event), and it has no retention policy.

## Benefits

Numbers are from the `lt-tagme` measurements (see [Measured](#measured-lt-tagme-bucket-prefix-tagme-lt-ailogs-2026-12-01-storage_probepy)) and the OBS checks.

**Fewer objects**
- **About 70,000 objects become about 380.** Each day's batches collapse into one Parquet file per owner, plus a few billing and control files. The 11,686 `.sessions` pointer objects disappear completely.
- **Listing gets fast.** A full listing takes 66 s today. Afterwards a read lists only the days it needs.
- **The object count stops growing with traffic.** Today every request adds about 2 objects (a batch and a pointer), roughly 220–2,800 a day. Afterwards it grows only with the number of days and owners.

**Hidden data becomes visible**
- **8,683 batches (2.2 GB) come back.** They were written with a `/` in the trace type, so list and search can't see them today. The `sanitize_trace_type` fix stops new ones, and the migration brings the old ones back.

**Storage and read speed**
- **Files are about half the size.** A batch is 38.6 KB as Parquet against 72.6 KB as JSONL (median), and compacted day files compress further.
- **Reads fetch only the bytes they need.** A filtered query read 204 KB of a 4.1 MB file in 0.16 s, against 0.90 s for a full scan. Day files are sorted by session, so looking up one session touches only a small part of a file.
- **One format for every reader.** llogr, databridge and DuckDB all read the same Parquet files under one prefix (`{store_prefix}/logs/`).

**Billing**
- **S3 is the only source of truth.** Billing no longer depends on ClickHouse, which keeps data for only 90 days and doesn't remove duplicates.
- **Billing history is permanent.** `billing/monthly` is written when a month closes and is never deleted, even after that month's logs are dropped.
- **Client retries are no longer billed twice.** Compaction removes exact duplicates, and billing for uncompacted days applies the same rule, so a day's total doesn't change when it's compacted.
- **You can see what the money was spent on.** You can go from a billing row to its sessions and download them as JSONL or CSV through `/export`.

**Retention**
- **Freeing space is one command.** `drop-month YYYY-MM` deletes a month's logs and media by prefix, with no lifecycle rules. It shows what it would delete by default and refuses to drop billing that hasn't been closed.

**Safety**
- **Compaction doesn't lose data.** Steps run in a strict order with a check after writing, only originals listed in a manifest are moved, originals stay in trash for 7 days, and the `raw` column keeps every event exactly as it arrived. Legacy data can't be purged until the sign-off flag is set.

**What it costs**
- **Slower ingest writes:** about 91 ms more per batch at p50 and 194 ms at p95. Clients send in the background, so users don't notice.
- **A daily compaction job to run and monitor.** OBS has no atomic lock, so the CronJob's `concurrencyPolicy: Forbid` is the main guard against two runs at once.
- **More code:** compaction, the migration, `drop-month` and the per-day read path.
- **Brief duplicates in databridge while a day is being compacted** (accepted over a gap in the data).

## Decisions

1. **Storage is Huawei OBS** (S3-compatible).
2. **No lifecycle rules.** Retention means dropping a whole month by name. The credentials can't create buckets (verified on OBS 2026-12-01: `CreateBucket` and `ListBuckets` → AccessDenied), so a month is a **key prefix** in the shared bucket, not a bucket of its own. Remove the `expiration_days` lifecycle code.
3. **One store prefix for all event data, in one format (decided 2026-12-01).** Ingest writes each request as a small **Parquet** file into a dated folder under `{store_prefix}/logs/`. A daily compaction job merges each finished day into one Parquet file per owner in the same folder, then moves the small files to trash. So `logs/` always holds every event exactly once: compacted days plus the not-yet-compacted day. databridge can read it with **one datasource and no code change**.
4. **Migration is the same compaction job,** reading the legacy JSONL backlog from `{key_prefix}/` from the oldest day forward. There's no separate migration script.
5. **No pointer objects.** New batches are found by listing their dated folder. Compacted files are sorted by `session_id`, and the daily billing totals record which days each session and trace appears in. Legacy `.sessions` pointers are deleted together with their batches.
6. **Media moves to `{store_prefix}/media/` (decided 2026-12-01),** so after the migration llogr uses a single prefix and `{key_prefix}/` can be retired.
7. **S3 is the single source of truth for billing** (decided 2026-12-01). Billing endpoints no longer need ClickHouse. A ClickHouse + S3 hybrid was considered and declined. ClickHouse stays as an **analytics-only** store (see [ClickHouse](#clickhouse-after-the-change)).
8. **Compaction removes exact duplicates by event id (decided 2026-12-01).** Rows with the same event `id` **and** identical `raw` are kept once. Billing totals for uncompacted days apply the same rule, so totals don't change when a day is compacted.
9. **The store can live in a new bucket, and the migration can read the legacy data from the old one (decided 2026-12-01).** The production bucket is out of quota: OBS rejects every `PutObject` with `QuotaExceeded`. So the old bucket is treated as **read + delete only**, and nothing is ever written to it, not even trash. See [Migration from a separate bucket](#migration-from-a-separate-bucket).

## Layout

Everything lives in the one shared bucket (`lt-tagme` on the load-test environment):

```
{bucket}/
  {key_prefix}/                                         legacy prefix (today's layout); empty after the migration
    {pk}/{session}_{trace}_{type}_{hash}_{ts}_{uuid}.jsonl     legacy batches; compacted by the migration run
    {pk}/.sessions/{session_id}/{uuid}                         legacy pointers; deleted with their batches
    {pk}/media/{media_id}.meta.json | .bin                     legacy media; copied to {store_prefix}/media/ by the migration

  {store_prefix}/                                       default {key_prefix}-store
    logs/2026-12/dt=2026-12-01/{pk}/b-{ts}_{session}_{trace}_{type}_{hash}_{uuid}.parquet
                                                               one per ingest request, until the day is compacted
    logs/2026-12/dt=2026-12-01/{pk}/part-N.parquet             compacted day; sorted by (session_id, start_time)
    media/{pk}/{media_id}.meta.json | .bin                     media; not compacted, no date folder (see Retention)
    billing/daily/2026-12/dt=2026-12-01.parquet                daily billing totals (see Billing)
    billing/monthly/2026-11.parquet                            closed month's billing totals; never dropped
    _control/2026-12/dt=2026-12-01/_manifest-N.json            exact source keys + counts of part-N
    _control/2026-12/dt=2026-12-01/_SUCCESS                    written last; marks the day as compacted
    trash/dt=2026-12-01/{original key}                         moved originals (batches, legacy media), purged after trash_retention_days
```

- **Days are assigned by ingest time (UTC).** The folder and the `{ts}` in the file name both come from the same `datetime.now()` at write time, not from the event's own timestamp. A late event therefore never lands in a day that's already compacted or a month that's already closed. The event time is a column (`start_time`).
- **`logs/` holds event Parquet files and nothing else** (media sits next to it in `media/`, not inside). A reader that globs `{store_prefix}/logs/**/*.parquet` (databridge) never picks up billing totals, manifests or markers. Batch files start with `b-` and compacted files with `part-`, so llogr can tell them apart by name.
- **File names keep today's metadata fields** (session, trace, type, hash, ts, uuid). List filters and session lookup on not-yet-compacted days work from the name alone, without opening files.
- **`store_prefix` must not start with `{key_prefix}/`:** the legacy code and the migration scan list all of `{key_prefix}/`.
- **No bucket admin needed:** each month is just a new prefix, and CORS comes from the bucket. Moving to a dedicated bucket later only changes `bucket` + `store_prefix` in config.
- **The legacy prefix may be in another bucket** (`s3.legacy`, see [Migration from a separate bucket](#migration-from-a-separate-bucket)). Then `{store_prefix}/` sits in the new bucket and `{key_prefix}/` stays in the old one.

## Parquet columns

Batch files and compacted files share **one schema**. It's the same set of top-level fields as today's JSONL lines (the output of `_enrich_event`), with fixed types, plus `raw`:

| column | type | why |
|---|---|---|
| id-like (`id`, `session_id`, `trace_id`, `project_id`, `parent_span_id`, `input_hash`, `prompt_hash`, …) | `VARCHAR` | No type guessing; DuckDB infers `UUID` for some legacy JSONL |
| `timestamp`, `start_time`, `end_time` | `TIMESTAMP` | event time; databridge filters on `timestamp` by default |
| **`ingested_at`** | `TIMESTAMP` | ingest time: the same `now()` that picks the day folder and the `{ts}` in the file name. Billing, partial-day ranges and `/export` ranges use it, so day boundaries always match the day folders and `billing/daily`. For legacy JSONL it's the `ts` from the key. |
| `type`, `name`, `model`, `provider`, `finish_reason`, `retrieval_query` | `VARCHAR` | |
| `body`, `metadata` | `JSON` | Keeps nested paths like `body.input` working for existing queries and export mappings |
| cost columns / token, duration and count columns | `DOUBLE` / `BIGINT` | as computed by `_enrich_event` |
| **`raw`** | `VARCHAR` | The event exactly as `_enrich_event` would have written it as a JSONL line, so it can be reproduced byte for byte (see Safety) |

- The schema is defined once in code. Ingest, compaction and the legacy-JSONL reader all use it.
- **Schema version:** every Parquet file carries `llogr.schema_version` in its file metadata (key/value footer). Readers that need to handle a type change can branch on it instead of guessing.
- A new field means a new column. Older files are read with `union_by_name`, so it shows up as `NULL` in them.
- Full-text search (`search.py`, today `to_json(body) ILIKE`) runs over `raw` (or `body`) the same way.

## Write path

1. **Ingest** (`save_batch_to_s3`): build the enriched rows as today, write them as one Parquet file with the schema above, and `put_object` it to `{store_prefix}/logs/YYYY-MM/dt=D/{pk}/b-….parquet`. That's one object per request, as now, and **no pointer object**.
   - Parquet is written with DuckDB (already a dependency): `COPY … TO` a temp file, then `put_object` through the existing aioboto3 client, which keeps the OBS client config. Alternatively add `pyarrow` and write to a memory buffer. Either costs a few ms per request.
   - Media is written to `{store_prefix}/media/{pk}/{media_id}.meta.json | .bin`. `_media_key` in `routes/media.py` changes only its prefix; lookups stay direct by `pk` + `media_id`.

2. **Daily compaction** handles each day D whose end is more than a grace period (e.g. 2 h) in the past, oldest first. All the rules behind it are in [Safety](#safety-no-data-loss).

   **Compact** (D has no `_SUCCESS`, or has leftovers):
   1. List `logs/YYYY-MM/dt=D/` and take the `b-*` files that aren't in any manifest for D. During the migration, also take legacy JSONL keys under `{key_prefix}/` whose `ts` falls in D. Together these are the run's **source set**.
   2. Read the source set: Parquet with `union_by_name`, legacy JSONL with the explicit schema (no `ignore_errors`; parse keys from the right, which handles `/` in trace_type). A file that fails to read is dropped from the source set and reported; it stays where it is.
   3. **Remove exact duplicates:** rows with the same `id` and identical `raw` are kept once (earliest `ingested_at`). These come from client retries. Rows with the same `id` but different `raw` are **all kept** and counted in a conflict metric; they're never silently merged. For leftovers (`part-N+1`), duplicates are checked against D's existing parts too.
   4. Write `logs/YYYY-MM/dt=D/{pk}/part-N.parquet`, where N is the next free number for D (0 on the first run). Sort by `(session_id, start_time)` and aim for row groups of about 64–128 MB.
   5. **Verify:** read the new footers back and check, per owner, that `rows written = rows read − exact duplicates removed`.
   6. Write `billing/daily/YYYY-MM/dt=D.parquet`, rebuilt from all `part-*` files of D. It reads only the cost columns.
   7. Write `_control/YYYY-MM/dt=D/_manifest-N.json`: the exact source keys with sizes, row counts per owner, duplicates removed and conflicts seen.
   8. Write `_control/YYYY-MM/dt=D/_SUCCESS` (on the first run only).

   **Move to trash** (right after `_SUCCESS`, in the same run):
   - For each key in D's manifests: server-side `CopyObject` to `trash/dt=D/{original key}`, then delete the original (and, for legacy keys, its `.sessions` pointers).
   - Only manifest keys are touched; nothing is removed by prefix, by day or by re-listing.
   - A key that's already gone but present in trash is skipped, so the move can be retried after a crash.
   - The move is what keeps each event in `logs/` exactly once. Until it finishes, batch files and the compacted part sit side by side (see [databridge](#databridge)).
   - Moving can be switched off (`compaction.delete: false`) for the migration dry run.

   **Purge trash** (when `trash/dt=D/` is older than `trash_retention_days`, 7): delete everything under `trash/dt=D/`. Here D is the day the objects were moved, so one rule covers batches and the legacy media moved by the migration. During the migration, purging trash that holds **legacy** originals also waits for `LLOGR_MIGRATION_PURGE_LEGACY=true` (see [Rollback](#rollback)).

   One loop covers both the one-off backlog run and the daily schedule ("compact every finished day that still has batch files or legacy keys, move its originals to trash, purge old trash").

3. **Buffering at ingest, required for production (see [What production's scale changes](#what-productions-scale-changes)):** write one `b-*` file per replica per N seconds or N MB, instead of one per request. This cuts ingest objects. How a buffered request is acknowledged (wait for the flush, or acknowledge at once and risk losing the buffer on a crash) is an open question. Batch files already carry their metadata as columns, so only the file name changes: it would no longer hold a single session.

## Read path

Each day is read from exactly one place:

```
for each day D in range:
    _control/YYYY-MM/dt=D/_SUCCESS exists → logs/YYYY-MM/dt=D/**/part-*.parquet
    otherwise                            → logs/YYYY-MM/dt=D/**/b-*.parquet
                                            (+ legacy {key_prefix}/ keys with ts in D, until the migration is done)
```

- **No double counting in llogr:** a compacted day reads only `part-*`, an uncompacted day only `b-*`, even while both briefly exist during compaction.
- **One query, one format:** DuckDB reads the whole range with a single `read_parquet([...], union_by_name=true)`. A range that crosses months reads more than one month folder.
- **Listing is per day folder:** `logs/YYYY-MM/dt=D/` for all owners, or `…/dt=D/{pk}/` for one. A query never lists history it doesn't need, and media and pointers aren't in these folders.
- **Late batches** for an already-compacted day only show up after the next run compacts them into `part-N+1`, so at most one day of delay in those rare cases.

**Legacy prefix during the migration:** until the backlog is drained and legacy media is copied, days that still have legacy keys go through the existing code path. Listing `{key_prefix}/{pk}/` should use `Delimiter='/'` so that `media/` and `.sessions/` come back as two `CommonPrefixes` entries instead of thousands of objects (about 1,000 objects/s on OBS). This is worth doing in the current code right away. Old keys with `/` in trace_type sit deeper and are reached only by the migration scan, which lists without a delimiter.

### Freshness

**Results are always current:** today's batch files are in `logs/` the moment ingest writes them. Compaction frequency only decides how many small files a query over recent days opens:

| Window not yet compacted (daily run + 2 h grace) | `lt-tagme` average day | `lt-tagme` peak day (2026-10-15) |
|---|---|---|
| up to about 26 h | ~220 files: 1 LIST + ~220 GETs, under 1 s | ~2,800 files / ~300 MB: 3 LISTs + ~2,800 GETs, a few seconds (Parquet lets filters read fewer bytes) |

**Decision: daily compaction.** Hourly compaction with a nightly merge would shrink the window to about 2 h. But it creates 24 parts per owner per day, and the nightly merge would have to replace them. That conflicts with the "never rewrite an existing part" rule and needs a versioned swap. It isn't worth it at current volume. Measure p95 latency of queries touching today's data, and revisit only if it hurts. The layout already allows several `part-N` files per day.

### Session lookup

- **Compacted days:** read the `billing/daily` files for the window to find which days the session appears in. Then fetch only the matching row groups of those days' `part-*` files, about 20 range GETs per week.
- **Uncompacted days:** list the day folder and match the session in the `b-*` file names.
- **Empty or `none` session ids are refused.**

## Billing (S3 as single source of truth)

### Daily totals: `billing/daily/YYYY-MM/dt=D.parquet`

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
| `first_ts`, `last_ts` | first and last `ingested_at` in this group (used to pick days and prune row groups for downloads) |

Size: one row per trace per model per day. On `lt-tagme` that's at most about 3k rows/day and about 100k rows/month, a few MB as Parquet.

### Month close: `billing/monthly/YYYY-MM.parquet`

A close job joins month M's daily totals into one file under the permanent `billing/monthly/` prefix. The file has the same columns and the same level of detail. It runs only when:
- every day of M has `_SUCCESS`, **and**
- no day folder of M has `b-*` files left (no pending leftovers), **and**
- at least the month-close delay has passed since the end of M.

**Late leftovers after close** (a batch written at 23:59:59 that arrives after its day was compacted, e.g. through clock skew): compaction writes it as a leftover part as usual, then raises an alert and writes a new version `billing/monthly/YYYY-MM.v2.parquet` (v3, …). Earlier versions are never changed. Readers always take the highest version. `drop-month` requires that the latest version exists.

### Endpoints

`/api/public/billing/summary` and `/billing/export` use DuckDB:

- **Closed months:** `billing/monthly/YYYY-MM.parquet`.
- **The current month:** `billing/daily/YYYY-MM/dt=*.parquet` for compacted days. Uncompacted days come from **incremental totals** (below).
- **Partial days** (a `start`/`end` that isn't midnight-aligned): sum the cost columns of `logs/` Parquet filtered on `ingested_at`, which reads only a few columns. Exact duplicates are removed first, the same way compaction does it.
- Totals per org and per user are a `GROUP BY` over these rows. Role scoping stays as now (filter on a `project_id` prefix).
- No dependency on ClickHouse (today the endpoints return 503 without it). Answering open periods from ClickHouse was considered and **declined**: two sources could disagree, and yallmp's raise-only sync would keep the higher of the two.

### Incremental totals for uncompacted days

yallmp calls `/billing/summary` for the current month or week **every 300 s** (see Consumers). Re-reading today's batch files on every call would mean up to ~2,800 files every 5 minutes on a peak day. Batch files never change, so totals are cached per file:

- Each llogr replica keeps an in-memory cache of the uncompacted window, per batch file: its rows' `(id, hash(raw))`, `project_id`, cost/token columns and `ingested_at`. That's about one day of generation rows, a few MB.
- Totals are computed over the cached rows **after removing exact duplicates** (same `id` and `hash(raw)` across all cached files), the same rule compaction uses. So a day's total is identical before and after compaction.
- On each billing call:
  1. List the uncompacted day folders (`logs/YYYY-MM/dt=D/`, usually one or two LIST calls).
  2. **Read only files not yet in the cache.** That's a few per 5 minutes, and only the cost columns via range GETs.
  3. Evict keys that are no longer listed.
- **Then** read the `_control` markers for the window. A day with `_SUCCESS` uses `billing/daily`, and its cached batch keys are ignored. Listing before checking markers means a compaction finishing mid-request can't make a day disappear: it's either still listed or already marked.
- After a restart the cache is rebuilt by reading the uncompacted window once (about one day).

### Retention

`llogr drop-month YYYY-MM` deletes `logs/YYYY-MM/`, `billing/daily/YYYY-MM/` and `_control/YYYY-MM/`. After compaction that's a few hundred objects, a handful of `DeleteObjects` calls. It keeps `billing/monthly/YYYY-MM.parquet` and also deletes that month's media from `media/`. **It refuses to run unless `billing/monthly/YYYY-MM.parquet` exists**, so dropping logs never deletes billing history.

How it's run:
- `--dry-run` (the default) prints the prefixes, object counts and bytes it would delete. `--execute` deletes.
- Every executed drop writes an audit line (who, month, object count, bytes) to the log and to `_control/drops/YYYY-MM.json`.
- **It's always run by hand (decided 2026-12-01).** There's no CronJob and no `retention_months` setting: the operator decides which month to drop. It refuses to drop the current or previous month.

**Media lives and dies with its month (decided 2026-12-01), but has no month folder.** Media is looked up directly by `{store_prefix}/media/{pk}/{media_id}.meta.json` / `.bin` (`routes/media.py`). The media id is a content hash with no date in it, so putting media into month folders would break that direct lookup. Instead:
- Media lives flat under `media/{pk}/`, and compaction never touches it.
- `drop-month M` lists `media/` and deletes each `.meta.json` + `.bin` pair whose `.meta.json` `LastModified` falls in month M. That uses LIST data only. Migrated legacy media has its `.meta.json` rewritten during the copy (see Migration), so its `LastModified` is set accordingly.
- After the drop, media links in that month's events return 404, the same as the dropped logs.
- **Deduplication caveat (needs a code change before the first `drop-month`):** `POST /api/public/media` deduplicates by content hash for each owner, so a September upload can be referenced by December's events. Fix: on a dedup hit, rewrite `.meta.json` with `lastUsedAt`. That moves its `LastModified` into the current month, so a file lives as long as something within retention still references it.

**Why media isn't compacted:**
- Clients upload media **directly** via a presigned PUT and download it **directly** via a presigned GET by `media_id`. Packing files into archives would break both, and would need a `media_id` → day index.
- Blobs gain nothing from Parquet: there are no columns to prune, and they're already compressed.
- The count is bounded: about 120 objects/day, so about 3.5k per month, all removed by `drop-month`. If needed, folding `.meta.json` into the `.bin` object's user metadata halves it without changing access.

## Session download (drill-down from billing)

1. **Billing summary** shows totals by org and user.
2. **User breakdown** comes from the same billing totals at full detail: one line per session (traces grouped), plus one line per trace for sessionless traffic, with model, tokens and cost. This works for any month, including dropped ones.
3. **Session / trace download:** `GET /api/public/export?session_id=…` (or `trace_id=…` for sessionless traffic), scoped like billing (see [Log download API](#log-download-api-export-logs-logslist-logsurls)):
   - Take the days and owner from the billing totals; the UI passes them as `start`/`end`. That gives an exact list of days, with no lookback guesswork.
   - Read the matching row groups from `part-*` files, or `b-*` files for uncompacted days.
   - Return the events (prompts, completions, cost per generation) as JSONL (from `raw`), or with `format=csv` one row per generation.

**Limit:** step 3 needs the month to still exist. After `drop-month`, the cost lines (step 2) remain, but the content of prompts and completions is gone.

Trace lookups in `part-*` prune row groups by `start_time` using the billing row's `first_ts`/`last_ts`, but not by id (files are sorted by session). If trace downloads get slow, sort sessionless rows by `trace_id` within the file.

## Consumers

### databridge

| datasource | reads | affected? |
|---|---|---|
| ClickHouse / Trino | `llogr_events` | No |
| Langfuse-type pointed at llogr | `GET /api/public/traces` (ClickHouse-backed, `routes/sessions.py:79`) | No |
| **S3** | the bucket **directly**: lists a sample of `{key_prefix}/`, then `read_parquet` / `read_json_auto` over `s3://{bucket}/{prefix}**/*.{fmt}` (`databridge/src/databridge/adapters.py:699`) | **Config only** |

- **One datasource:** set `key_prefix: {store_prefix}/logs/`. Format detection finds `.parquet` (the only format there), and the glob sees today's batch files and compacted days, with the same columns as before. **No databridge code change.**
- **Every event appears exactly once** under `logs/`, except during the short window in each day's compaction between writing `part-N` and finishing the move of its batch files to trash (seconds; once a day). In that window a databridge query can see that day twice. **Accepted (decided 2026-12-01): a duplicate is better than a gap.** Duplicates can be removed later by the event `id` column; no staging step.
- **Cutover:** point the datasource at `{store_prefix}/logs/` when the new ingest is deployed. New data shows up there immediately. Legacy history shows up as the migration run compacts it (oldest first). Until then, the old datasource on `{key_prefix}/` can stay alongside.

### yallmp

`app/services/billing_sync.py` calls `GET /api/public/billing/summary?start=…&end=…` every `billing_sync_interval` (300 s) as `SUPER_ADMIN`, paging 500 users. It covers the current month, or the current week for weekly tiers, and writes the results into Redis budget counters with a **raise-only** Lua script.
- **Contract unchanged:** same parameters, same response shape (`groups`, `users`, `has_more`, `*_spent`, `request_count`), header-based roles. No change needed in yallmp.
- **Load:** handled by incremental totals.
- **No double counting:** each day is read from exactly one place (`_SUCCESS` routing). A double count would stick until the period resets, because the sync never lowers a counter. That's covered by the before/after compaction test in the migration rollout.
- **Weekly periods** can cross a month boundary; per-day routing handles that.

### Log download API (`/export`, `/logs`, `/logs/list`, `/logs/urls`)

Today `GET /api/public/logs`, `GET /api/public/logs/list` and `POST /api/public/logs/urls` hand out **presigned URLs to individual JSONL batch objects**. `GET /api/public/export` streams JSONL from ClickHouse. With Parquet storage a presigned URL can't serve JSONL: the stored object is Parquet, and for compacted days it covers a whole owner-day, not the requested batch or filter.

**Decision (2026-12-01): llogr streams JSONL itself, from `raw`, through one endpoint.** No production calls to the presigned endpoints were found. The only callers are llogr's own browser UI (`templates/browser.html`) and the load tests (`load-tests/test_llogr.py`).

- **`GET /api/public/export`** becomes the single JSONL download. It reads the S3 store, not ClickHouse (single source of truth).
  - Parameters: `start`, `end` (required), and optional `session_id`, `trace_id`, `trace_type`, `input_hash`, `type`.
  - It reads with the same per-day routing as everything else (`part-*` for compacted days, `b-*` otherwise) and streams `SELECT raw … ORDER BY timestamp`, one line per event.
  - No conversion logic: `raw` is the JSONL line exactly as `_enrich_event` would have written it.
  - Scoping is as today (header-based roles: own group, org admin, super admin with `superadmin_access`).
  - Optional `format=csv` gives one row per generation, for billing drill-down.
  - **Limits:** `start`/`end` filter on `ingested_at`. The range may span at most `export.max_range_days` (31), and a stream stops at `export.max_rows` (default 1,000,000, configurable) with a trailing marker line saying it was truncated. `session_id=none` / empty is refused, as in session lookup. Exact duplicates are removed, as in compaction.
- **Session / trace download** (billing drill-down) is this endpoint with `session_id` or `trace_id`, with the day range taken from the billing totals. There are no separate `/sessions/{id}/export` and `/traces/{id}/export` routes.
- **`/logs/list`** stays as a metadata listing: file name fields (ts, session, trace, type, hash) for uncompacted days, and per-session/trace rows from `billing/daily` for compacted days. No content, no URLs.
- **`/logs` and `/logs/urls`** return `410 Gone`, with a body pointing to `/export`, for one release. Then they're removed.
- **Behaviour change:** a presigned URL worked for an hour without auth headers; `/export` needs the caller's auth. If a link that works without auth is needed later, llogr can issue short-lived signed tokens for `/export`.
- **Load:** data flows through llogr instead of directly from OBS. That's fine at current volume (≤ ~300 MB/day); Parquet row-group pruning keeps filtered exports small.
- **Internal callers:** `browser.html` moves to `/export` and `/logs/list`; load tests are updated.

## Safety: no data loss

The only path that deletes content on purpose is `drop-month`, guarded by the billing file. Compaction must never lose an event:

| # | Failure mode | Rule |
|---|---|---|
| 1 | Crash after deleting, before the compacted file is durable | Strict order: write `part-N` → **verify** (footer row counts = rows read − exact duplicates removed) → daily billing → `_manifest-N.json` → `_SUCCESS` → move originals to trash. |
| 2 | A re-run after a partial move rebuilds `part-0` from what's left and overwrites good data | **Never rewrite an existing `part-N`.** Re-runs only add new parts from keys not in any manifest. The move works from manifests, not from what's currently listed. |
| 3 | Removing objects compaction never read (a late write, clock skew between replicas) | Move to trash **only the keys in a manifest**. Never remove anything from `logs/` or `{key_prefix}/` by prefix, by day or by re-listing. (Purging `trash/dt=D/` by prefix is fine: it only ever holds moved manifest keys.) |
| 4 | Late batches for a compacted day become invisible (readers take only `part-*` once `_SUCCESS` exists) | The next run picks them up as leftovers, writes `part-N+1` plus `_manifest-N+1.json`, and rebuilds D's daily billing file. |
| 5 | Unreadable data is silently dropped | No `ignore_errors`. A file that fails to read stays in place, is left out of the manifest (so it's never moved), and is reported in a metric and a log line. Keys that don't match a known layout are never touched. |
| 6 | Type guessing loses fields or precision (UUID typing, floats, new body fields) | One fixed schema with `VARCHAR` ids. Every row keeps the original event in **`raw`**, so it can always be reproduced. |
| 7 | Two compaction runs at once | k8s CronJob with `concurrencyPolicy: Forbid` is the main guard. **OBS ignores `If-None-Match: *` (measured 2026-12-01)**, so `_control/_LOCK` can't be an atomic lock. It's a best-effort check instead: if a fresh lock exists, exit; otherwise write it with a run id, wait 5 s, read it back, and exit if the run id isn't ours. Before writing any `part-N`, HEAD it and abort if it exists. A stale lock older than `activeDeadlineSeconds` may be taken over. Manual runs (`kubectl create job --from=cronjob/…` bypasses `Forbid`) only while the CronJob is suspended. |
| 8 | A bug in compaction itself | **Trash with retention:** originals stay in `trash/dt=D/` for `trash_retention_days` (e.g. 7). That's a window to fix the bug, delete the bad `part-*` files, move the originals back and re-compact. |
| 9 | Duplicate removal drops a distinct event | Only rows with the same `id` **and** byte-identical `raw` are removed. Same `id` with different content is kept and counted. The number removed is recorded in the manifest and checked in verification. |

## ClickHouse after the change

- llogr keeps writing ClickHouse (`store_backends`). It still feeds the dashboards, `GET /api/public/traces`, `/api/public/agents` and databridge's ClickHouse/Trino datasources.
- It's **analytics only**: never a billing source, and its numbers may differ from billing. It counts by event time, doesn't remove retry duplicates, and keeps data for 90 days. Billing pages and the yallmp sync read S3 only.
- Whether to keep ClickHouse at all is a separate decision, outside this design.

## Operations

**Compaction job:**
- A k8s CronJob in `chart/`: daily at 02:30 UTC (after the 2 h grace period), `concurrencyPolicy: Forbid`, `activeDeadlineSeconds` set, `backoffLimit` small.
- It runs `llogr compact` with the same config as the service, plus a `compaction:` section (`delete`, `grace_hours`: 2, `trash_retention_days`: 7, `month_close_delay_days`: 1, `max_days_per_run`). `LLOGR_MIGRATION_PURGE_LEGACY` comes from the CronJob env.
- Resources: DuckDB memory limit and an `emptyDir` temp volume of at least 2× the largest owner-day (~370 MB of JSON on `lt-tagme` → 1 GiB is enough today).
- Credentials need `PutObject`, `GetObject`, `ListBucket`, `CopyObject` and `DeleteObject`/`DeleteObjects` on `store_prefix` and `key_prefix`.

**OBS checks before the first run** (`scripts/obs_ops_probe.py`; writes and deletes only under `{key_prefix}/_probe/`). Run on `lt-tagme` on 2026-12-01 (botocore 1.40.61): everything passed except `If-None-Match`.
- `CopyObject` (including `MetadataDirective=REPLACE`) and multi-object `DeleteObjects` work with these credentials; LIST with `Delimiter` returns `CommonPrefixes`.
- Whether OBS honours `If-None-Match: *` on PUT. **It doesn't**, so the lock is best-effort (safety row 7).
- Newer botocore sends CRC32 checksums, which OBS may reject. With llogr's client config (`request_checksum_calculation="when_required"`), **`DeleteObjects` works on OBS**, so compaction uses batch deletes (up to 1,000 keys per call).
- `CopyObject` keeps size and ETag (checked on a 6 MB object) and sets a new `LastModified`, as the media decision assumed. `MetadataDirective=REPLACE` works. LIST with `Delimiter` returns `CommonPrefixes`.

**Metrics:**
- `llogr_compaction_last_success_day`: the newest day with `_SUCCESS`.
- `llogr_compaction_days_pending`: finished days that still have `b-*` or legacy keys.
- `llogr_compaction_unreadable_files_total`.
- `llogr_compaction_duplicates_removed_total` and `llogr_compaction_id_conflicts_total`.
- `llogr_compaction_trash_bytes`.
- `llogr_billing_open_months` and `llogr_billing_month_reopened_total` (a late leftover after close).

**Alerts:**
- No `_SUCCESS` for D−2.
- Any unreadable file.
- Any id conflict.
- A month reopened.
- `days_pending > 3`.
- A trash purge failing.

## Testing

Integration tests against moto (S3) and DuckDB, in CI:
- **Crash injection:** stop after each compaction step (1–8) and after each object moved to trash. Re-run and assert no lost events, no duplicate events, and identical `billing/daily`.
- **Leftovers:** a `b-*` file written after `_SUCCESS` becomes `part-N+1`, and `billing/daily` is rebuilt.
- **Leftover after month close:** a `billing/monthly` v2 is written and readers use it.
- **Duplicates:** retried batches (same ids, same content) are removed. Same id with different content is kept and counted.
- **Billing equality:** `/billing/summary` is identical before and after compaction for the same day.
- **Concurrency:** a second run while one holds the lock exits without writing.
- **Legacy reader:** keys with `/` in trace_type, UUID-looking and other ids, and JSONL lines that don't parse (the file stays and is reported).
- **Read path:** a day mid-compaction (both `b-*` and `part-*` present) is read exactly once by llogr.
- **drop-month:** a dry run deletes nothing; it refuses without `billing/monthly`; it deletes only month M's logs, billing/daily, _control and media.

## Rollback

- **Ingest:** `ingest.target: store | legacy` (config). Rolling back the new ingest means switching it to `legacy`. The per-day read path keeps reading both `b-*` files and legacy keys, so data written by either remains visible. This is why the per-day read path ships before, or together with, the new ingest.
- **Compaction:** stop the CronJob. Uncompacted days stay readable as `b-*`. To undo a bad compacted day: delete its `part-*`, `billing/daily` file and `_control` folder, and move its originals back from `trash/dt=…/`. That works within `trash_retention_days`.
- **Point of no return:** purging trash that holds **legacy** originals. It's blocked until the migration checks pass and the operator sets `LLOGR_MIGRATION_PURGE_LEGACY=true` in the compaction CronJob's env (Migration step 8). Before that, a full return to the legacy layout is possible.

## Migration

Migration is the compaction job reading the legacy backlog (see Write path), with this rollout:

1. **Deploy the new ingest.** New data goes to `{store_prefix}/logs/`. Point databridge's S3 datasource there.
2. **Backlog run with `compaction.delete: false`:** legacy JSONL → `part-*` files, daily billing, manifests, `_SUCCESS`. The `ts` in legacy keys is already ingest time, so historical days are partitioned the same way as new ones. On the cutover day, the source set has both legacy keys and `b-*` files.
3. **Check the result:**
   - **Row counts** per day and owner, legacy against compacted. They come for free from the manifests.
   - **Billing totals** per month: `billing/daily` against ClickHouse for the months ClickHouse still holds (a one-off check, not a second source).
   - **Billing totals before and after compaction** for the same day must be equal: incremental totals and compaction apply the same duplicate rule. yallmp only ever raises its counters.
   - **Duplicates and conflicts** reported in the manifests: review the conflict count (same `id`, different content) before going on.
   - **Spot checks:** about 20 random sessions and traces, comparing `raw` byte for byte with the legacy JSONL lines.
4. **Turn moving on** (`compaction.delete: true`). The trash still keeps originals for `trash_retention_days`.
5. **Copy legacy media** (about 13k pairs / 1.9 GB on `lt-tagme`):
   - For each `{key_prefix}/{pk}/media/{media_id}.meta.json` + `.bin`: server-side `CopyObject` to `{store_prefix}/media/{pk}/…`. Copying the `.bin` first keeps a pair from ever existing without its blob.
   - Verify size and ETag, then move the originals to `trash/dt=<copy day>/` (same purge rule as other originals).
   - `CopyObject` sets a new `LastModified`, which would make every copied pair look current to `drop-month`. **Decision:** the copied pairs are dropped by their **copy month**, not their original month. Old media then lives one retention period longer than its logs, but `drop-month` keeps working from LIST data alone, with no special case. The original times stay in the `.meta.json` body (`createdAt`, `uploadedAt`) for reference. At ~1.9 GB, the extra retention costs little.
   - Until the copy finishes, media lookups and the dedup check try `{store_prefix}/media/` first, then the legacy path. This fallback is removed with the legacy read path. (Same-bucket case only; with a separate legacy bucket the service has no fallback, see below.)
   - About 26k copy requests plus the same number of deletes: cheap at this scale.
6. **Close historical months** (`billing/monthly`).
7. **Switch billing to S3.** Until the backlog covers the current and previous period, `/billing/summary` stays on ClickHouse, because S3 would be missing the current month's legacy days. Switch when every day of those periods has `_SUCCESS`, after the totals check against ClickHouse (step 3). Expect S3 to be slightly **lower** than ClickHouse: ClickHouse doesn't remove retry duplicates, and it counts by event time rather than ingest time. **That difference is accepted (decided 2026-12-01).** The check is about explaining it (duplicates removed, boundary events), not about matching to the cent.
8. **Sign-off, then retire the legacy prefix.** After the step 3 checks pass, set `LLOGR_MIGRATION_PURGE_LEGACY=true` in the compaction CronJob's env so trash holding legacy originals can be purged. That's the point of no return (see [Rollback](#rollback)). When `{key_prefix}/` is empty, remove the legacy read path and the media fallback. From then on llogr only uses `store_prefix`.

Watch the OBS request rate during the backlog run. The job should be throttled (a limited number of days per run) and resumable (`_SUCCESS` per day).

### Migration from a separate bucket

Production's bucket is out of quota (2026-12-01: `PutObject` → `QuotaExceeded`; ingest and media uploads fail). The store therefore goes into a **new bucket**, and the legacy data is read from the old one.

**Config:**
```yaml
s3:                      # the store: new bucket (ingest, compaction output, media, billing)
  bucket: <new bucket>
  store_prefix: tagme-ailogs-store
  ...
  legacy:                # CronJob config only; defaults to the s3 connection above (same-bucket case)
    bucket: <old bucket>
    key_prefix: tagme-ailogs/
    access_key_id: vault:S3_LEGACY_ACCESS_KEY_ID
    secret_access_key: vault:S3_LEGACY_SECRET_ACCESS_KEY
    endpoint / region     # optional, default to s3.*
```

**Who gets which credentials (decided 2026-12-01; the quota is per bucket):**
- **The llogr service** gets only the **new** bucket's credentials. Its `s3.legacy` is unset.
- **The compaction CronJob** gets both: `s3` for the new bucket and `s3.legacy` for the old one. Both come from vault, through `vault:` references in its own config map.
- So only the CronJob ever touches the old bucket: it reads legacy batches and media, and deletes them after sign-off.

**Rules for the old bucket: read and delete only.** A full bucket rejects every write, including a `CopyObject` into its own `trash/`. So with `s3.legacy` set:
- **Originals aren't moved to trash.** They stay where they are, and the manifests record them. That's the rollback copy: nothing in the old bucket changes until sign-off.
- **After sign-off** (`LLOGR_MIGRATION_PURGE_LEGACY=true`, step 8), compaction deletes the legacy keys listed in manifests with `DeleteObjects`. Deletes need no quota, and they free the old bucket. Pointers are deleted the same way. Nothing is ever deleted by prefix.
- **Media copy** (step 5) goes from the old bucket to `{store_prefix}/media/` in the new one. The two buckets have separate credentials, so a server-side `CopyObject` (signed by one set of credentials, which must be able to read the source) isn't available. The copy is **GET with the legacy credentials, then PUT with the new ones**, through the CronJob pod (~1.9 GB on `lt-tagme`; production to be counted). If the admin later grants the new credentials read access on the old bucket, it switches to server-side copy. Originals are deleted after sign-off, like batches.
- **The service has no legacy read path.** It doesn't have the old bucket's credentials, so data still in the old bucket isn't visible in llogr (list, search, sessions, `/export`, media) until the migration has compacted it into the new bucket. Nothing is lost; it appears day by day as the backlog run progresses. Because of this:
  - The backlog runs **newest day first**, so recent data comes back first. Per-day `_SUCCESS` makes the order irrelevant for correctness.
  - **Media is copied early,** before or alongside the first backlog run, since media lookups for old traces fail until their pair is in the new bucket. No media fallback is needed in the service.
  - **Billing stays on ClickHouse** until the current and previous period are compacted (step 7, unchanged).
- **databridge** points its S3 datasource at the new bucket's `{store_prefix}/logs/`.

**Before rollout, check with the OBS admin:**
- ~~Is the quota per bucket or per account?~~ **Per bucket** (confirmed 2026-12-01), so a new bucket helps.
- **Who creates the bucket?** llogr's credentials can't (`CreateBucket` → AccessDenied). It also needs CORS for presigned media uploads, like the old one.
- **Optional:** read access for the new credentials on the old bucket would allow server-side media copy. Not required.

**Until the new ingest ships**, production is unblocked by giving the service the new bucket's credentials (`s3.bucket` + credentials only). New batches then land in the new bucket in the legacy layout under `{key_prefix}/`. Data older than the switch is invisible in llogr and databridge until the migration has run; nothing is lost. The migration then reads `{key_prefix}/` from **both** buckets: through `s3.legacy` for the old bucket, and through `s3` for the batches written to the new bucket after the switch.

### Sharded migration (Indexed Job)

At production scale (4.5M batches, 2.26M media objects, ~3 days at one pod's ~42 requests/s), the migration runs as a **one-time Kubernetes Job** with several pods in parallel, separate from the daily CronJob.

**1. Index pass (one pod, `llogr migrate index`):**
- Lists the old bucket's `{key_prefix}/` once (45 min on production). It also lists `{key_prefix}/` in the new bucket, for batches written there in the legacy layout after the bucket switch.
- Writes `_control/migration/index/dt=D.jsonl` (bucket, key, size, ts) per day, plus `_control/migration/index/media-K.jsonl` for media pairs split by owner.
- Writes the **shard plan** `_control/migration/plan.json`: contiguous day ranges with roughly equal batch counts (e.g. 6 shards of ~750k batches), plus media shards. Splitting by month would be uneven: September alone is about a third of all batches.
- Records the **cutover day**, the last day the migration owns. Days after it belong to the daily CronJob, so the two never touch the same day.

**2. Indexed Job (`llogr migrate run`):** `completionMode: Indexed`, `completions` = number of shards, `parallelism` as many as OBS allows, `backoffLimitPerIndex` so a failed shard retries alone (needs a recent Kubernetes; check the OpenShift version).
- Each pod reads `JOB_COMPLETION_INDEX`, looks up its shard in the plan, and processes only those days (or those media owners), reading keys from the index instead of listing.
- **Per-shard lock** `_control/migration/shard-K/_LOCK` (best-effort, as OBS has no atomic PUT). The plan guarantees that no two shards share a day.
- **Idempotent:** days with `_SUCCESS` are skipped, so a retried or restarted shard continues where it stopped. Media pairs already present in the new bucket with the same size are skipped.
- Each pod has its own DuckDB memory limit and temp volume, sized for its largest owner-day (several GB on the biggest days; parts are size-capped).
- Progress per shard (days done, batches, bytes) goes to `_control/migration/shard-K/progress.json` and to metrics.

**3. Finish (one pod, `llogr migrate finish`):** after all shards succeed, it checks that every day in the plan has `_SUCCESS`. It then closes the historical months (`billing/monthly`) and writes `_control/migration/_DONE`. Months are closed here rather than inside the shards, so no two pods race to close the same month.

**4. Purge (after sign-off):** with `LLOGR_MIGRATION_PURGE_LEGACY=true`, the same Indexed Job shape deletes the legacy keys listed in manifests, one shard per day range. At ~950 keys/s per pod for batch deletes, ~10M keys take about 3 h in one pod.

**Does parallelism help?** Only if the ~42 requests/s limit comes from the pod (CPU, connection pool), not from OBS. Check by running `obs_ops_probe.py --timing --parallel 16` in **two pods at the same time** on the new bucket. If each pod still gets ~42/s, the migration scales with the number of pods: 6 pods bring ~3 days down to about 12 h. If the two pods share 42/s, OBS is the limit, and the plan uses fewer shards with no loss.

## Compaction time estimate

Measured on `lt-tagme` with `scripts/obs_ops_probe.py --timing` (2026-12-01, 64 objects of 170 KB, the average legacy batch size):

| Operation | 1 thread | 16 threads |
|---|---|---|
| GET | p50 22 ms, p95 100 ms → **23 obj/s** | p50 298 ms, p95 811 ms → **42 obj/s** |
| CopyObject | p50 30 ms, p95 143 ms → **21 obj/s** | p50 195 ms, p95 707 ms → **43 obj/s** |
| DeleteObjects | 128 keys in 0.13 s → ~950 obj/s | |

- **Parallel requests help only about 2×.** Throughput tops out at ~42 obj/s for both GET and the server-side copy, while latency grows ~10×, so the limit is a request rate (OBS throttling or the pod's CPU limit), not bandwidth. Compaction uses **4–8 threads**; more only adds latency.
- **Batch delete is cheap:** a 1,000-key `DeleteObjects` takes about 1 s.
- Other inputs: a full LIST runs at ~1,000 objects/s, and the largest owner-day is ~370 MB of JSON.

**Daily run** (at ~42 obj/s):

| Step | Typical day (~220 files) | Peak day (~2,800 files) |
|---|---|---|
| List the day folder | <1 s | ~3 s |
| Read the files | ~5 s | ~70 s |
| DuckDB: dedup, sort, write Parquet (~40 MB / ~400 MB) | ~5 s | ~30–60 s |
| Verify, billing file, manifest, `_SUCCESS` | ~2 s | ~5 s |
| Move originals to trash (copy, then batch delete) | ~5 s | ~70 s |
| **Total** | **~20 s** | **~3–4 min** |

**Migration of the `lt-tagme` backlog** (one time; S3 time as printed by the probe, plus DuckDB):

| Work | Objects | Time |
|---|---|---|
| Read legacy batches | 32,341 (5.5 GB) | ~13 min |
| DuckDB processing of 108 days | 5.5 GB JSON | ~5–10 min |
| Move batches to trash | 32,341 copies + batch deletes | ~13 min |
| Delete pointers | 11,686 (12 batch deletes) | ~15 s |
| Copy media, check it, move originals to trash | 26,039 objects × ~3 operations | ~30 min |
| **Total** | | **~1–1¼ h** (about 2 h one at a time) |

- The migration runs in chunks (`max_days_per_run`, e.g. 30 days) so each run stays within `activeDeadlineSeconds` (e.g. 1 h). Four runs cover 108 days. Media can be copied in its own run.
- The trash purge 7 days later is about 60 batch-delete calls, about a minute.
- **Production gets its own estimate:** run `storage_probe.py count` there, then `obs_ops_probe.py --timing --est-batches … --est-pointers … --est-media …` with those counts.

## Object count and request cost

| | Objects kept | Requests per day |
|---|---|---|
| Today (legacy) | batch + pointer per request, forever | 2 PUT per request |
| This design | owners × days `part-*` + 1 daily billing + 1 `_SUCCESS` per day, plus ≤ ~1 day of `b-*` files | 1 PUT per request at ingest; compaction: 1 GET + 1 COPY + 1 DELETE per batch file, once |
| + buffering at ingest (later) | same, with fewer `b-*` files | 1 PUT per buffer flush |

## Measured: `lt-tagme` bucket, prefix `tagme-lt-ailogs/` (2026-12-01, `storage_probe.py`)

| | objects | size |
|---|---|---|
| batch | 23,658 | 3.3 GB |
| batch with `/` in trace_type (reported as "other") | 8,683 | 2.2 GB |
| `.sessions` pointers | 11,686 | 2.3 MB |
| media | 26,039 | 1.9 GB |
| **total** | **70,066** | **~7.4 GB** |

- The data covers 108 days with data (2026-03-29 … 2026-10-29) and 11 owners, spread over 8 months. Ingest averages about 220 batches/day; the busiest days had about 2,800 batches and about 370 MB.
- **After compaction:** about 380 log objects (164 Parquet + 108 daily billing + 108 `_SUCCESS`), down from about 44k batch+pointer objects.
- **Listing is slow:** listing 70k objects took **66 s**, about 1,000 objects/s. Today every list/search request lists an owner's or org's whole prefix. Day folders fix this.
- **Keys with `/` in trace_type (pre-existing bug, fixed for new writes in `6b89fbd`):** model names such as `openai/gpt-4o` added path segments, so `parse_key_meta` failed and the service's list, search and presign silently skipped **8,683 batches / 2.2 GB**. The migration parses legacy keys from the right (`storage_probe.parse_batch_key`).
- **Most traffic has no session, and that's real.** `duckdb --sessions 200` found no `fb-*` batches, so Langfuse-protocol clients always send `X-Session-Id`. The sessionless batches are OTEL ingest (`routes/otel.py`, header default `none`) whose spans carry no `session.id`, ADK `session_id` or `gen_ai.conversation.id`. So billing drill-down supports `trace_id`. The long-term fix is client side: OTEL agents setting `session.id`.
- **OBS checks:** DuckDB `httpfs` works (DuckDB 1.5.3, `url_style=path`, `ssl=true`). Parquet range reads work: a `session_id` filter on a 4.1 MB, 20-row-group file fetched **204 KB in 2 ranged GETs (0.16 s)**, against 0.90 s for a full scan. `CreateBucket` / `ListBuckets` are denied.

## Measured: production bucket `p-tagme-x`, prefix `p-tagme-x-ailogs/` (2026-12-01, `storage_probe.py count`)

| Kind | Objects | Size |
|---|---|---|
| Batches | 4,513,320 | 616.1 GB |
| — of which `trace_type` contains `/` (invisible to list/search) | **3,064,160 (68 %)** | |
| `.sessions` pointers | 3,206,620 | 671.9 MB |
| Media | 2,263,884 | 86.5 GB |
| **Total** | **9,983,824** | **~703 GB** |

- **163 days, 2026-04-02 … 2026-09-30.** **No batch is dated after 2026-09-30**, which matches the bucket running out of quota then: production S3 has had no new logs for two months. ClickHouse keeps 90 days, so its October data starts expiring around **2026-12-29**.
- 523 owners over all time; 40–60 on a working day.
- Batches per day: 27,689 on average, **61,372 over the last 7 days**. The peak was 160,111 (2026-09-15, 19.7 GB); the largest day by size was 21.6 GB (2026-09-16).
- Average batch: 143 KB. 533,239 batches have the `none` session (OTEL without session attributes); none have `fb-*`.
- A full LIST took **2,689 s (45 min)** at ~3,700 objects/s.
- After compaction: ~4,850 objects (one Parquet file per owner-day plus billing and control files).

### What production's scale changes

Timings below use the `lt-tagme` rates (~42 requests/s for GET or copy, ~950 keys/s for batch delete). Production's own rates are still to be measured on the new bucket.

**Migration (one time, old bucket → new bucket):**

| Work | Requests | Time at ~42/s |
|---|---|---|
| Read legacy batches (616 GB) | 4.5M GET | ~30 h |
| Copy media (86.5 GB): GET old + PUT new | 4.5M | ~30 h |
| DuckDB processing of 616 GB JSON | | ~3–6 h |
| Delete legacy keys after sign-off (batches, pointers, media) | ~10M keys | ~3 h |
| **Total** | | **~2.5–3 days of continuous running** |

The batch backlog and the media copy run as shards of one Indexed Job ([Sharded migration](#sharded-migration-indexed-job)). If the request limit is per pod rather than per bucket, N pods take about 1/N of the time.

**Changes to the design that follow from this:**
1. **List the legacy bucket once.** A full LIST takes 45 min, and legacy keys have no date in their path. So the migration starts with one listing pass that writes a key index per day (key, size, ts) into the new bucket (`_control/migration/index/dt=D.jsonl`). Each run then reads the index instead of listing again. See [Sharded migration](#sharded-migration-indexed-job).
2. **Split large owner-days.** A day can hold 21.6 GB, and one owner can have several GB of it. Compaction writes an owner-day as several parts with a size cap (`part-N` of at most ~1 GB). DuckDB gets a memory limit and spills to its temp volume. Parts are numbered within a run, and the manifest lists them all.
3. **Ingest buffering moves into v1.** At 61k requests a day (peak 160k), the daily run would have to read and move 61k–160k small files: ~25–65 min of GETs plus the same again for the move to trash. Buffering on each replica (one `b-*` file per replica every N seconds or M MB) cuts that to a few thousand files a day. It also shrinks the incremental billing cache and the object count.
4. **Daily run time** with buffering: a few minutes. Without it: about 1 h on a typical day and up to 2–3 h at the peak. That still fits a daily window, but leaves little margin.

## Open questions / to verify

Decided (kept for the record):
- ~~databridge duplicate window~~: accept brief duplicates over a gap; dedupe by event `id` downstream if needed.
- ~~`/logs/urls` consumers~~: none in production; replaced by JSONL streaming from `/export`.
- ~~Duplicate handling~~: compaction (and incremental billing totals) remove exact duplicates (same `id` and identical `raw`).
- ~~Same id, different content~~: keep both, count them as conflicts.
- ~~Copied media timestamps~~: copied legacy media is dropped by its copy month.
- ~~Retention~~: `drop-month` is always run by hand; the operator picks the month.
- ~~Timing values~~: grace period 2 h, `trash_retention_days` 7, month close once all days are compacted + 1 day.
- ~~Billing tolerance vs ClickHouse~~: S3 slightly lower (duplicates removed, ingest time) is accepted.
- ~~`/export` limits~~: `max_range_days` 31, `max_rows` 1,000,000 (configurable).
- ~~Migration sign-off~~: after the migration checks pass, the operator sets `LLOGR_MIGRATION_PURGE_LEGACY=true` in the compaction CronJob env.

To verify on OBS (scripts in `scripts/`):
1. ~~**OBS operations**~~ (`obs_ops_probe.py`, 2026-12-01): CopyObject, DeleteObjects, single delete and LIST with Delimiter work. `If-None-Match` is ignored → best-effort lock (safety row 7).
2. ~~**Ingest latency with Parquet**~~ (`parquet_write_bench.py`, 200 real batches, 2026-12-01): median 2 rows / 72.6 KB JSONL per batch, Parquet 38.6 KB (−47 %). DuckDB adds **p50 91 ms, p95 194 ms, max 393 ms** per batch (temp files + `read_json_auto` type inference). **Accepted:** ingest is ~220 batches/day (peak ~2,800), and SDK clients flush in the background. Two rules for the implementation:
   - Run the Parquet write in `asyncio.to_thread`: DuckDB is synchronous and would otherwise block the event loop for the whole write.
   - Use the fixed schema (`read_json(columns=…)`) instead of `read_json_auto`, which skips type inference and should cut most of the cost. pyarrow (not installed today) is the fallback if latency matters later.
3. ~~**Legacy key timestamps**~~ (`legacy_ts_check.py`, 2026-12-01): across all 32,341 legacy batch keys, OBS `LastModified` − key `ts` is min 0.2 s, p50 1.4 s, p99 3.3 s, max 7.9 s. No replica clock ran ahead, and no batch would change day or month. **The key `ts` is reliable** as `ingested_at` and for assigning legacy batches to days.

Open (2026-12-01, production bucket out of quota):
1. ~~**Quota scope**~~: per bucket. The service gets new credentials for the new bucket; the CronJob also gets the legacy credentials.
2. **New bucket:** its name, who creates it, CORS.
3. ~~**Production counts**~~: measured (see above). **Production timing** is still to do: `obs_ops_probe.py --timing --parallel 4/8/32` on the new bucket, with `--est-batches 4513320 --est-pointers 3206620 --est-media 2263884`, watching the pod's CPU to see whether the ~42/s limit comes from OBS or from the pod.
4. **The October–November gap:** S3 has no logs after 2026-09-30. Should those two months be recovered from ClickHouse (event rows, cost) into the new store before they expire around 2026-12-29? And does anything bill from them?
5. **Ingest buffering parameters:** flush interval and size (e.g. 30 s / 32 MB), and how ingest acknowledges buffered events.
