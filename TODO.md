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

- [ ] Shared Parquet schema in code (JSONL-compatible top-level columns, fixed types, VARCHAR ids, `body` JSON, `raw`,
      `ingested_at`; `llogr.schema_version` in file metadata).
- [ ] Config: `store_prefix` (default `{key_prefix}-store`, must not be under `{key_prefix}/`), grace period,
      `trash_retention_days`, `compaction.delete`.
- [ ] Ingest: `ingest.target: store | legacy` switch (rollback); write `b-….parquet` to `{store_prefix}/logs/YYYY-MM/dt=D/{pk}/`, no `.sessions` pointers;
      measure added p95 latency (DuckDB temp file vs pyarrow buffer).
- [ ] Read path: day router (`_SUCCESS` → `part-*`, else `b-*` + legacy keys until migrated) for list/search/session lookup;
      search over `raw`/`body`.
- [ ] Compaction job (`llogr compact`), per design "Write path" + "Safety": source set (`b-*` + legacy JSONL) → `part-N`
      → remove exact duplicates (same id + raw; conflicts counted) → verify counts → `billing/daily` → `_manifest-N.json`
      → `_SUCCESS` → move manifest keys to `trash/dt=D/`; legacy trash purge gated by env `LLOGR_MIGRATION_PURGE_LEGACY`;
      purge trash; leftovers → next `part-N`; daily CronJob, concurrencyPolicy: Forbid.
- [ ] Billing endpoints from S3 only: `billing/monthly` (latest version) for closed months, `billing/daily` + incremental totals
      with the same duplicate rule; partial days by `ingested_at`;
      (list day folders, then check markers) for the current period; contract unchanged for yallmp `billing_sync`.
- [ ] Test: billing totals for a day are identical before and after compaction (yallmp sync is raise-only).
- [ ] Month close: all days `_SUCCESS` + no `b-*` left + delay; late leftover → alert + `YYYY-MM.vN.parquet`.
- [ ] `/api/public/export` reads the S3 store (not ClickHouse) and streams `raw` as JSONL (`format=csv` per generation),
      ranges on `ingested_at`, `max_range_days` / `max_rows`, refuses `session_id=none`, removes exact duplicates;
      filters: session_id, trace_id, trace_type, input_hash, type. Used for session/trace drill-down.
- [ ] `/logs/list` → metadata only (file-name fields / billing rows); `/logs` and `/logs/urls` → 410 Gone for one release, then remove.
- [ ] Move `browser.html` to `/export` + `/logs/list`; update `load-tests/test_llogr.py`.
- [ ] `llogr drop-month YYYY-MM` (manual only): dry-run by default, `--execute`, audit to `_control/drops/`; refuses
      without latest `billing/monthly` and for current/previous month; drops media by `.meta.json` LastModified.
- [ ] Media: `_media_key` → `{store_prefix}/media/{pk}/…`; lookup + dedup fall back to the legacy path until the copy is done.
- [ ] Media dedup: on a dedup hit in `POST /api/public/media`, rewrite `.meta.json` with `lastUsedAt` (before the first drop-month).
- [ ] Migration: copy legacy media pairs (`.bin` first) to `{store_prefix}/media/` (dropped by copy month), verify,
      move originals to `trash/dt=<copy day>/`; then remove the fallback and the legacy read path.
- [ ] Legacy listing with `Delimiter='/'` (skip `media/` and `.sessions/`) — useful now, until the migration is done.
- [ ] Metric: p95 latency of queries touching today's data (decides whether hourly compaction is ever needed).
- [ ] Migration rollout: deploy new ingest + point databridge S3 datasource at `{store_prefix}/logs/` → backlog run with
      `compaction.delete: false` → check counts / billing vs ClickHouse / raw spot checks → enable move → close months
      → remove legacy read path.
- [ ] (Client side) OTEL agents should set `session.id`.

- [x] `scripts/obs_ops_probe.py` on OBS: all OK except `If-None-Match` (ignored) → best-effort `_LOCK` + HEAD before `part-N`.
- [x] `scripts/parquet_write_bench.py` on OBS: DuckDB adds p50 91 ms / p95 194 ms per batch → accepted; write in
      `asyncio.to_thread`, fixed schema instead of `read_json_auto`.
- [x] `scripts/legacy_ts_check.py` on OBS: key ts reliable (delta 0.2–7.9 s, no day/month changes).
- [x] `obs_ops_probe.py --timing` on lt-tagme: ~42 obj/s cap for GET and Copy (2× over 1 thread) → migration ~1 h.
- [ ] Production bucket is out of quota (per bucket): new bucket (name, creation, CORS); service gets the new credentials.
- [ ] `s3.legacy` connection (bucket/prefix/credentials via vault) in the CronJob config only; old bucket is read + delete
      only: no trash, delete manifest keys after sign-off; media copy GET (legacy creds) + PUT (new creds), copied early;
      backlog newest day first; service has no legacy read path.
- [ ] Chart: CronJob config map with `s3.legacy` vault refs (`S3_LEGACY_ACCESS_KEY_ID`, `S3_LEGACY_SECRET_ACCESS_KEY`).
- [x] Production count: 9.98M objects / ~703 GB, 163 days to 2026-09-30, 68 % slash keys, 61k batches/day lately.
- [ ] URGENT: production S3 has no logs after 2026-09-30; ClickHouse October data expires ~2026-12-29 → decide on recovery.
- [ ] Production timing on the new bucket (`--parallel 4/8/32`, watch pod CPU).
- [ ] Migration as Indexed Job: `llogr migrate index` (one LIST pass → per-day key index + shard plan by batch count +
      cutover day) → `llogr migrate run` (Indexed Job, shard per day range / media owners, per-shard lock, skip `_SUCCESS`)
      → `llogr migrate finish` (verify, close months, `_DONE`) → purge shards after sign-off. Size-capped parts,
      DuckDB memory limit + spill volume per pod.
- [ ] Check whether parallel pods scale: `obs_ops_probe.py --timing` in two pods at once on the new bucket.
- [ ] Ingest buffering per replica (N s / M MB) in v1: required at 61k–160k requests/day.
- [ ] Chart: compaction CronJob (02:30 UTC, Forbid, deadline, DuckDB memory + emptyDir temp), config `compaction:` section.
- [ ] Metrics + alerts (last success day, days pending, unreadable files, duplicates/conflicts, trash bytes, month reopened).
- [ ] Integration tests (moto): crash injection per step, leftovers, month reopen, duplicates, billing equality,
      lock, legacy reader, mid-compaction read, drop-month.
- [ ] Billing switch to S3 only after current + previous period are compacted and checked vs ClickHouse
      (S3 slightly lower is accepted).

## Open questions

See the numbered list at the end of `docs/storage-design.md`.

## Deferred review findings (current code, until the read path is replaced)

- `/api/public/sessions/none`-style lookups and full-prefix LIST scans are expensive.
- `body.sessionId` is ignored when building the key if `X-Session-Id` is missing (`routes/ingestion.py:23`);
  the new schema stores `session_id` from the event body, so new data is not affected.
