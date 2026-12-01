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

## Decisions

1. **Storage is Huawei OBS** (S3-compatible).
2. **No lifecycle rules.** Retention means dropping a whole month by name. The credentials can't create buckets (verified on OBS 2026-12-01: `CreateBucket` and `ListBuckets` → AccessDenied), so a month is a **key prefix** in the shared bucket, not a bucket of its own. Remove the `expiration_days` lifecycle code.
3. **One store prefix for all event data, in one format (decided 2026-12-01).** Ingest writes each request as a small **Parquet** file into a dated folder under `{store_prefix}/logs/`. A daily compaction job merges each finished day into one Parquet file per owner in the same folder, then moves the small files to trash. So `logs/` always holds every event exactly once: compacted days plus the not-yet-compacted day. databridge can read it with **one datasource and no code change**.
4. **Migration is the same compaction job,** reading the legacy JSONL backlog from `{key_prefix}/` from the oldest day forward. There's no separate migration script.
5. **No pointer objects.** New batches are found by listing their dated folder. Compacted files are sorted by `session_id`, and the daily billing totals record which days each session and trace appears in. Legacy `.sessions` pointers are deleted together with their batches.
6. **Media moves to `{store_prefix}/media/` (decided 2026-12-01),** so after the migration llogr uses a single prefix and `{key_prefix}/` can be retired.
7. **S3 is the single source of truth for billing** (decided 2026-12-01). Billing endpoints no longer need ClickHouse. A ClickHouse + S3 hybrid was considered and declined.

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
    trash/dt=2026-12-01/{original key}                         compacted originals, purged after trash_retention_days
```

- **Days are assigned by ingest time (UTC).** The folder and the `{ts}` in the file name both come from the same `datetime.now()` at write time, not from the event's own timestamp. A late event therefore never lands in a day that's already compacted or a month that's already closed. The event time is a column (`start_time`).
- **`logs/` holds event Parquet files and nothing else** (media sits next to it in `media/`, not inside). A reader that globs `{store_prefix}/logs/**/*.parquet` (databridge) never picks up billing totals, manifests or markers. Batch files start with `b-` and compacted files with `part-`, so llogr can tell them apart by name.
- **File names keep today's metadata fields** (session, trace, type, hash, ts, uuid). List filters and session lookup on not-yet-compacted days work from the name alone, without opening files.
- **`store_prefix` must not start with `{key_prefix}/`:** the legacy code and the migration scan list all of `{key_prefix}/`.
- **No bucket admin needed:** each month is just a new prefix, and CORS comes from the bucket. Moving to a dedicated bucket later only changes `bucket` + `store_prefix` in config.

## Parquet columns

Batch files and compacted files share **one schema**. It's the same set of top-level fields as today's JSONL lines (the output of `_enrich_event`), with fixed types, plus `raw`:

| column | type | why |
|---|---|---|
| id-like (`id`, `session_id`, `trace_id`, `project_id`, `parent_span_id`, `input_hash`, `prompt_hash`, …) | `VARCHAR` | No type guessing; DuckDB infers `UUID` for some legacy JSONL |
| `timestamp`, `start_time`, `end_time` | `TIMESTAMP` | databridge filters on `timestamp` by default |
| `type`, `name`, `model`, `provider`, `finish_reason`, `retrieval_query` | `VARCHAR` | |
| `body`, `metadata` | `JSON` | Keeps nested paths like `body.input` working for existing queries and export mappings |
| cost columns / token, duration and count columns | `DOUBLE` / `BIGINT` | as computed by `_enrich_event` |
| **`raw`** | `VARCHAR` | The event exactly as `_enrich_event` would have written it as a JSONL line, so it can be reproduced byte for byte (see Safety) |

- The schema is defined once in code. Ingest, compaction and the legacy-JSONL reader all use it.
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
   3. Write `logs/YYYY-MM/dt=D/{pk}/part-N.parquet`, where N is the next free number for D (0 on the first run). Sort by `(session_id, start_time)` and aim for row groups of about 64–128 MB.
   4. **Verify:** read the new footers back and check that the row count per owner equals the number of rows read.
   5. Write `billing/daily/YYYY-MM/dt=D.parquet`, rebuilt from all `part-*` files of D. It reads only the cost columns.
   6. Write `_control/YYYY-MM/dt=D/_manifest-N.json`: the exact source keys with sizes, plus row counts per owner.
   7. Write `_control/YYYY-MM/dt=D/_SUCCESS` (on the first run only).

   **Move to trash** (right after `_SUCCESS`, in the same run):
   - For each key in D's manifests: server-side `CopyObject` to `trash/dt=D/{original key}`, then delete the original (and, for legacy keys, its `.sessions` pointers).
   - Only manifest keys are touched; nothing is removed by prefix, by day or by re-listing.
   - A key that's already gone but present in trash is skipped, so the move can be retried after a crash.
   - The move is what keeps each event in `logs/` exactly once. Until it finishes, batch files and the compacted part sit side by side (see [databridge](#databridge)).
   - Moving can be switched off (`compaction.delete: false`) for the migration dry run.

   **Purge trash** (when `trash/dt=D/` is older than `trash_retention_days`, e.g. 7): delete everything under `trash/dt=D/`.

   One loop covers both the one-off backlog run and the daily schedule ("compact every finished day that still has batch files or legacy keys, move its originals to trash, purge old trash").

3. **Later (optional): buffering at ingest** (write one `b-*` file per N seconds or N MB instead of per request) to cut ingest objects. Batch files already carry their metadata as columns, so only the file name changes: it would no longer hold a single session.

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
| `first_ts`, `last_ts` | first and last event time in this group |

Size: one row per trace per model per day. On `lt-tagme` that's at most about 3k rows/day and about 100k rows/month, a few MB as Parquet.

### Month close: `billing/monthly/YYYY-MM.parquet`

Once every day of month M has `_SUCCESS`, a close job joins that month's daily totals into one file under the permanent `billing/monthly/` prefix. The file has the same columns and the same level of detail. It is written once and never changed.

### Endpoints

`/api/public/billing/summary` and `/billing/export` use DuckDB:

- **Closed months:** `billing/monthly/YYYY-MM.parquet`.
- **The current month:** `billing/daily/YYYY-MM/dt=*.parquet` for compacted days. Uncompacted days come from **incremental totals** (below).
- **Partial days** (a `start`/`end` that isn't midnight-aligned): sum the cost columns of `logs/` Parquet filtered on `timestamp`, which reads only a few columns.
- Totals per org and per user are a `GROUP BY` over these rows. Role scoping stays as now (filter on a `project_id` prefix).
- No dependency on ClickHouse (today the endpoints return 503 without it). Answering open periods from ClickHouse was considered and **declined**: two sources could disagree, and yallmp's raise-only sync would keep the higher of the two.

### Incremental totals for uncompacted days

yallmp calls `/billing/summary` for the current month or week **every 300 s** (see Consumers). Re-reading today's batch files on every call would mean up to ~2,800 files every 5 minutes on a peak day. Batch files never change, so totals are cached per file:

- Each llogr replica keeps an in-memory map from batch key to per-`project_id` sums (cost, tokens, requests) and the key's ingest `ts`.
- On each billing call:
  1. List the uncompacted day folders (`logs/YYYY-MM/dt=D/`, usually one or two LIST calls).
  2. **Read only files not yet in the cache.** That's a few per 5 minutes, and only the cost columns via range GETs.
  3. Evict keys that are no longer listed.
- **Then** read the `_control` markers for the window. A day with `_SUCCESS` uses `billing/daily`, and its cached batch keys are ignored. Listing before checking markers means a compaction finishing mid-request can't make a day disappear: it's either still listed or already marked.
- After a restart the cache is rebuilt by reading the uncompacted window once (about one day).

### Retention

`llogr drop-month YYYY-MM` deletes `logs/YYYY-MM/`, `billing/daily/YYYY-MM/` and `_control/YYYY-MM/`. After compaction that's a few hundred objects, a handful of `DeleteObjects` calls. It keeps `billing/monthly/YYYY-MM.parquet` and also deletes that month's media from `media/`. **It refuses to run unless `billing/monthly/YYYY-MM.parquet` exists**, so dropping logs never deletes billing history.

**Media lives and dies with its month (decided 2026-12-01), but has no month folder.** Media is looked up directly by `{store_prefix}/media/{pk}/{media_id}.meta.json` / `.bin` (`routes/media.py`). The media id is a content hash with no date in it, so putting media into month folders would break that direct lookup. Instead:
- Media lives flat under `media/{pk}/`, and compaction never touches it.
- `drop-month M` lists `media/` and deletes each `.meta.json` + `.bin` pair whose `.meta.json` `LastModified` falls in month M. That uses LIST data only.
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
| 1 | Crash after deleting, before the compacted file is durable | Strict order: write `part-N` → **verify** (footer row counts = rows read) → daily billing → `_manifest-N.json` → `_SUCCESS` → move originals to trash. |
| 2 | A re-run after a partial move rebuilds `part-0` from what's left and overwrites good data | **Never rewrite an existing `part-N`.** Re-runs only add new parts from keys not in any manifest. The move works from manifests, not from what's currently listed. |
| 3 | Removing objects compaction never read (a late write, clock skew between replicas) | Move to trash **only the keys in a manifest**. Never remove anything from `logs/` or `{key_prefix}/` by prefix, by day or by re-listing. (Purging `trash/dt=D/` by prefix is fine: it only ever holds moved manifest keys.) |
| 4 | Late batches for a compacted day become invisible (readers take only `part-*` once `_SUCCESS` exists) | The next run picks them up as leftovers, writes `part-N+1` plus `_manifest-N+1.json`, and rebuilds D's daily billing file. |
| 5 | Unreadable data is silently dropped | No `ignore_errors`. A file that fails to read stays in place, is left out of the manifest (so it's never moved), and is reported in a metric and a log line. Keys that don't match a known layout are never touched. |
| 6 | Type guessing loses fields or precision (UUID typing, floats, new body fields) | One fixed schema with `VARCHAR` ids. Every row keeps the original event in **`raw`**, so it can always be reproduced. |
| 7 | Two compaction runs at once | k8s CronJob with `concurrencyPolicy: Forbid` (one runner). As a backup, a `_control/_LOCK` object with run id and start time; a stale lock older than the job timeout may be taken over. |
| 8 | A bug in compaction itself | **Trash with retention:** originals stay in `trash/dt=D/` for `trash_retention_days` (e.g. 7). That's a window to fix the bug, delete the bad `part-*` files, move the originals back and re-compact. |

## Migration

Migration is the compaction job reading the legacy backlog (see Write path), with this rollout:

1. **Deploy the new ingest.** New data goes to `{store_prefix}/logs/`. Point databridge's S3 datasource there.
2. **Backlog run with `compaction.delete: false`:** legacy JSONL → `part-*` files, daily billing, manifests, `_SUCCESS`. The `ts` in legacy keys is already ingest time, so historical days are partitioned the same way as new ones. On the cutover day, the source set has both legacy keys and `b-*` files.
3. **Check the result:**
   - **Row counts** per day and owner, legacy against compacted. They come for free from the manifests.
   - **Billing totals** per month: `billing/daily` against ClickHouse for the months ClickHouse still holds (a one-off check, not a second source).
   - **Billing totals before and after compaction** for the same day must be equal. yallmp only ever raises its counters.
   - **Spot checks:** about 20 random sessions and traces, comparing `raw` byte for byte with the legacy JSONL lines.
4. **Turn moving on** (`compaction.delete: true`). The trash still keeps originals for `trash_retention_days`.
5. **Copy legacy media** (about 13k pairs / 1.9 GB on `lt-tagme`):
   - For each `{key_prefix}/{pk}/media/{media_id}.meta.json` + `.bin`: server-side `CopyObject` to `{store_prefix}/media/{pk}/…`. Copying the `.bin` first keeps a pair from ever existing without its blob.
   - Verify size and ETag, then move the originals to `trash/media/` (same retention as other originals).
   - `CopyObject` sets a new `LastModified`, which would make every copied file look current to `drop-month`. So the copy keeps the original `LastModified` in the `.meta.json` body (`createdAt` / `lastUsedAt` already hold it). `drop-month` uses `max(LastModified, lastUsedAt)` for copied pairs, which needs one GET per `.meta.json` only for those pairs, or a one-time rewrite of their `.meta.json` with the original time.
   - Until the copy finishes, media lookups and the dedup check try `{store_prefix}/media/` first, then the legacy path. This fallback is removed with the legacy read path.
   - About 26k copy requests plus the same number of deletes: cheap at this scale.
6. **Close historical months** (`billing/monthly`). When `{key_prefix}/` is empty, remove the legacy read path and the media fallback. From then on llogr only uses `store_prefix`.

Watch the OBS request rate during the backlog run. The job should be throttled (a limited number of days per run) and resumable (`_SUCCESS` per day).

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

## Open questions / to verify

- ~~databridge duplicate window~~ — decided: accept brief duplicates over a gap; dedupe by `id` downstream if needed.
- ~~`/logs/urls` consumers~~ — none found in production; replaced by JSONL streaming from `/export` (see Log download API).
- Values for the compaction grace period (proposed 2 h), `trash_retention_days` (proposed 7) and the month-close delay (proposed: once every day of the month is compacted, plus 1 day).
- Ingest write latency with Parquet (DuckDB temp file vs `pyarrow` buffer): measure p95 added per request.
- Whether ingest-time `ts` in legacy keys is reliable for the whole history (clock skew between replicas).
- Billing moves from ClickHouse event time to S3 ingest time. Check how much they differ near month boundaries before switching.
