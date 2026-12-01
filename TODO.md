# TODO — S3 storage rework

Design: `docs/storage-design.md` (Huawei OBS, compacted daily Parquet in monthly buckets, billing from S3,
no lifecycle rules, ingest unchanged). The earlier hourly-layout attempt is on branch `wip/hourly-layout` (reference only).

## Next steps

- [x] Verify DuckDB `httpfs` against OBS — confirmed working (2026-12-01).
- [ ] Count current ingest bucket: objects/day, owners, sessions/day, total backlog — refine sizing in the design doc.
- [ ] Config: `bucket_prefix` for monthly buckets, billing bucket name, compaction grace period.
- [ ] Compaction job (`llogr compact`): find finished days in ingest bucket (by key `ts`), write
      `logs/dt=D/{pk}/part-0.parquet` + `_billing.parquet` + `_SUCCESS`, then delete originals and `.sessions` pointers.
      Idempotent, resumable, throttled; also creates next month's bucket (+ CORS).
- [ ] Run compaction over the existing backlog (= migration).
- [ ] Month close: `{bucket_prefix}-billing/YYYY-MM.parquet` once all days of the month have `_SUCCESS`.
- [ ] Read path: day router (`_SUCCESS` → compacted Parquet, else ingest bucket) for list/search/session lookup.
- [ ] Billing endpoints from S3 (closed months → billing bucket, current month → daily `_billing` + ingest bucket);
      compare totals with ClickHouse around month boundaries before switching.
- [ ] Session export endpoint (`/api/public/sessions/{id}/export?period=`), JSONL/CSV.
- [ ] `llogr drop-month YYYY-MM` (refuses without the month's billing file).
- [ ] Decide fate of presigned per-batch URLs (`/logs/urls`) — check external consumers.
- [ ] Later: buffered ingest (new ingest key format; compaction parses both).

## Deferred review findings (still apply to current code until the read path is replaced)

- `/api/public/sessions/none`-style lookups and full-prefix LIST scans are expensive until the backlog is compacted.
- `body.sessionId` is ignored when building the key if `X-Session-Id` is missing (`routes/ingestion.py:23`) —
  compaction reads `session_id` from the event body, so compacted data is not affected.
