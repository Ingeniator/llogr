# TODO — S3 storage rework

Design: `docs/storage-design.md` (Huawei OBS, compacted daily Parquet under month prefixes in the shared bucket, billing from S3,
no lifecycle rules, ingest unchanged). The earlier hourly-layout attempt is on branch `wip/hourly-layout` (reference only).

## Next steps

- [x] Verify DuckDB `httpfs` against OBS — confirmed working (2026-12-01).
- [x] Count current ingest bucket (lt-tagme): 70k objects, 108 days, 11 owners → ~380 after compaction. See design doc "Measured".
- [x] `buckets --try-create` on OBS: CreateBucket/ListBuckets denied → month prefixes under `{archive_prefix}`, not buckets.
- [x] Parquet range reads on OBS: session filter fetched 204 KB of 4.1 MB (2 ranged GETs).
- [ ] Run `storage_probe.py duckdb --sessions 200` on OBS (needs the updated script) — do fb-* batches carry body.sessionId?
- [ ] Compaction: pin id columns to VARCHAR (DuckDB infers session_id as UUID).
- [ ] Fix ingest: `sanitize_trace_type` must also replace `/` (8,683 batches / 2.2 GB currently invisible to list/search).
- [ ] Decide: media retention; drill-down by session vs trace.
- [ ] Config: `archive_prefix` (default `{key_prefix}-archive`, must not be under `{key_prefix}/`), compaction grace period.
- [ ] Compaction job (`llogr compact`): find finished days under ingest prefix (by key `ts`), write
      `logs/dt=D/{pk}/part-0.parquet` + `_billing.parquet` + `_SUCCESS`, then delete originals and `.sessions` pointers.
      Idempotent, resumable, throttled.
- [ ] Run compaction over the existing backlog (= migration).
- [ ] Month close: `{archive_prefix}/billing/YYYY-MM.parquet` once all days of the month have `_SUCCESS`.
- [ ] Read path: day router (`_SUCCESS` → compacted Parquet, else ingest prefix) for list/search/session lookup.
- [ ] Billing endpoints from S3 (closed months → `{archive_prefix}/billing/`, current month → daily `_billing` + ingest prefix);
      compare totals with ClickHouse around month boundaries before switching.
- [ ] Session export endpoint (`/api/public/sessions/{id}/export?period=`), JSONL/CSV.
- [ ] `llogr drop-month YYYY-MM` (refuses without the month's billing file).
- [ ] Decide fate of presigned per-batch URLs (`/logs/urls`) — check external consumers.
- [ ] Later: buffered ingest (new ingest key format; compaction parses both).

## Deferred review findings (still apply to current code until the read path is replaced)

- `/api/public/sessions/none`-style lookups and full-prefix LIST scans are expensive until the backlog is compacted.
- `body.sessionId` is ignored when building the key if `X-Session-Id` is missing (`routes/ingestion.py:23`) —
  compaction reads `session_id` from the event body, so compacted data is not affected.
