# TODO — S3 storage rework

Design: `docs/storage-design.md` (Huawei OBS, one Parquet store under `{store_prefix}/logs/` with dated folders,
ingest writes per-request Parquet, daily compaction, month prefixes in the shared bucket, billing from S3 only,
no lifecycle rules). The earlier hourly-layout attempt is on branch `wip/hourly-layout` (reference only).

## Done

- [x] DuckDB `httpfs` against OBS works (DuckDB 1.5.3, path style, ssl).
- [x] Census of lt-tagme: 70k objects, 108 days, 11 owners → ~380 log objects after compaction.
- [x] CreateBucket/ListBuckets denied on OBS → month prefixes, not buckets.
- [x] Parquet range reads on OBS: session filter fetched 204 KB of 4.1 MB (2 ranged GETs).
- [x] `duckdb --sessions 200`: no fb-* batches; sessionless traffic is OTEL → billing grain includes `trace_id`.
- [x] `sanitize_trace_type` replaces `/` (`6b89fbd`).
- [x] Decisions: media in `{store_prefix}/media/{pk}/`, dropped with its month (by LastModified / lastUsedAt); daily compaction; S3 single source of truth for billing;
      one store prefix + Parquet at ingest (option B).

## Next steps

- [ ] Shared Parquet schema in code (JSONL-compatible top-level columns, fixed types, VARCHAR ids, `body` JSON, `raw`).
- [ ] Config: `store_prefix` (default `{key_prefix}-store`, must not be under `{key_prefix}/`), grace period,
      `trash_retention_days`, `compaction.delete`.
- [ ] Ingest: write `b-….parquet` to `{store_prefix}/logs/YYYY-MM/dt=D/{pk}/`, no `.sessions` pointers;
      measure added p95 latency (DuckDB temp file vs pyarrow buffer).
- [ ] Read path: day router (`_SUCCESS` → `part-*`, else `b-*` + legacy keys until migrated) for list/search/session lookup;
      search over `raw`/`body`.
- [ ] Compaction job (`llogr compact`), per design "Write path" + "Safety": source set (`b-*` + legacy JSONL) → `part-N`
      → verify counts → `billing/daily` → `_manifest-N.json` → `_SUCCESS` → move manifest keys to `trash/dt=D/`;
      purge trash; leftovers → next `part-N`; daily CronJob, concurrencyPolicy: Forbid.
- [ ] Billing endpoints from S3 only: `billing/monthly` for closed months, `billing/daily` + incremental per-file totals
      (list day folders, then check markers) for the current period; contract unchanged for yallmp `billing_sync`.
- [ ] Test: billing totals for a day are identical before and after compaction (yallmp sync is raise-only).
- [ ] Month close: `billing/monthly/YYYY-MM.parquet` once all days of the month have `_SUCCESS`.
- [ ] `/api/public/export` reads the S3 store (not ClickHouse) and streams `raw` as JSONL (`format=csv` per generation);
      filters: session_id, trace_id, trace_type, input_hash, type. Used for session/trace drill-down.
- [ ] `/logs/list` → metadata only (file-name fields / billing rows); `/logs` and `/logs/urls` → 410 Gone for one release, then remove.
- [ ] Move `browser.html` to `/export` + `/logs/list`; update `load-tests/test_llogr.py`.
- [ ] `llogr drop-month YYYY-MM` (refuses without `billing/monthly`; also drops media by `.meta.json` LastModified).
- [ ] Media: `_media_key` → `{store_prefix}/media/{pk}/…`; lookup + dedup fall back to the legacy path until the copy is done.
- [ ] Media dedup: on a dedup hit in `POST /api/public/media`, rewrite `.meta.json` with `lastUsedAt` (before the first drop-month).
- [ ] Migration: copy legacy media pairs (`.bin` first) to `{store_prefix}/media/`, keep original time for drop-month,
      verify, move originals to trash; then remove the fallback and the legacy read path.
- [ ] Legacy listing with `Delimiter='/'` (skip `media/` and `.sessions/`) — useful now, until the migration is done.
- [ ] Metric: p95 latency of queries touching today's data (decides whether hourly compaction is ever needed).
- [ ] Migration rollout: deploy new ingest + point databridge S3 datasource at `{store_prefix}/logs/` → backlog run with
      `compaction.delete: false` → check counts / billing vs ClickHouse / raw spot checks → enable move → close months
      → remove legacy read path.
- [ ] (Client side) OTEL agents should set `session.id`.

## Open questions

- ~~databridge duplicate window~~ — accepted (duplicates over gaps; dedupe by `id` later).
- ~~`/logs/urls` consumers~~ — none in production; replaced by `/export` JSONL streaming.

## Deferred review findings (current code, until the read path is replaced)

- `/api/public/sessions/none`-style lookups and full-prefix LIST scans are expensive.
- `body.sessionId` is ignored when building the key if `X-Session-Id` is missing (`routes/ingestion.py:23`);
  the new schema stores `session_id` from the event body, so new data is not affected.
