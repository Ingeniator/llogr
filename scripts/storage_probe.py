"""Storage probe for the compaction design (docs/storage-design.md).

Uses the same config loader as the service, so vault refs and env vars resolve the same way.

    uv run python scripts/storage_probe.py --config config.yaml count [--csv days.csv] [--max-objects N]
    uv run python scripts/storage_probe.py --config config.yaml duckdb [--sessions N] [--write] [--keep]
    uv run python scripts/storage_probe.py --config config.yaml buckets [--try-create NAME]

count    READ-ONLY. Lists the ingest bucket (LIST only, no GETs) and reports objects per day, owners,
         sessions, pointer/media counts and the projected compacted object count.
duckdb   Without --write: READ-ONLY, reads one existing JSONL batch through DuckDB httpfs.
         --sessions N: READ-ONLY, reads N batches stored with an fb-* session and reports how many
         carry body.sessionId (decides whether billing drill-down by session will work).
         With --write: also uploads a ~13 MB test Parquet file under {key_prefix}/_probe/, checks
         that a session_id filter reads only a few row groups (HTTP range requests), then deletes it
         (unless --keep).
buckets  READ-ONLY list of buckets the credentials can see (OBS default limit: 100 per account).
         --try-create NAME creates an empty bucket NAME and deletes it again, to check that the
         credentials may create buckets at all (needed for bucket-per-month).
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from llogr.config import S3Config, Settings, load_config  # noqa: E402
from llogr.s3 import S3_KEY_TS_FORMAT, _s3_client_config  # noqa: E402

EMPTY_SESSIONS = {"", "none", "unknown"}


@dataclass
class BatchKey:
    owner: str
    session_id: str
    trace_type: str
    ts: datetime


def parse_batch_key(rel: str) -> BatchKey | None:
    """Parse '{owner}/{session}_{trace}_{trace_type}_{hash}_{ts}_{uuid}.jsonl' from the right.

    Unlike llogr.s3.parse_key_meta this also handles trace types containing '/'
    (e.g. 'openai/gpt-4o'), which the service writes as extra path segments.
    """
    if not rel.endswith((".jsonl", ".json")):
        return None
    name = rel.removesuffix(".jsonl").removesuffix(".json")
    try:
        rest, _hash, ts_str, _uuid = name.rsplit("_", 3)
        owner_sess_trace, trace_type = rest.rsplit("_", 1)   # trace_type has no '_' (sanitized)
        # owner ends at the last '/' before the session; trace_type '/' parts are already split off
        owner, sess_trace = owner_sess_trace.rsplit("/", 1)
        ts = datetime.strptime(ts_str, S3_KEY_TS_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return BatchKey(owner=owner, session_id=sess_trace.split("_", 1)[0], trace_type=trace_type, ts=ts)


# ── helpers ──────────────────────────────────────────────────────────────────

def s3_client(s3_cfg: S3Config):
    return boto3.client(
        "s3",
        endpoint_url=s3_cfg.endpoint,
        aws_access_key_id=s3_cfg.access_key_id,
        aws_secret_access_key=s3_cfg.secret_access_key,
        region_name=s3_cfg.region,
        config=_s3_client_config(s3_cfg),
    )


def root_prefix(s3_cfg: S3Config) -> str:
    return f"{s3_cfg.key_prefix.strip('/')}/" if s3_cfg.key_prefix else ""


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024:
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} PB"


# ── count ────────────────────────────────────────────────────────────────────

@dataclass
class DayStats:
    batches: int = 0
    bytes: int = 0
    owners: set[str] = field(default_factory=set)
    sessions: set[tuple[str, str]] = field(default_factory=set)  # (owner, session)
    fallback_session_batches: int = 0   # fb-* : no X-Session-Id header (body sessionId may still exist)
    none_session_batches: int = 0
    slash_type_batches: int = 0


def cmd_count(settings: Settings, args) -> None:
    s3_cfg = settings.s3
    client = s3_client(s3_cfg)
    root = root_prefix(s3_cfg)

    days: dict[str, DayStats] = defaultdict(DayStats)
    totals = defaultdict(int)  # kind -> count
    total_bytes = defaultdict(int)
    owners_all: set[str] = set()
    unparsed_samples: list[str] = []

    started = time.monotonic()
    seen = 0
    next_report = 100_000
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=s3_cfg.bucket, Prefix=root):
        for obj in page.get("Contents", []):
            seen += 1
            key: str = obj["Key"]
            size: int = obj.get("Size", 0)
            rel = key[len(root):]

            if "/.sessions/" in rel:
                kind = "pointer"
            elif "/media/" in rel:
                kind = "media"
            else:
                bk = parse_batch_key(rel)
                if bk is None:
                    kind = "other"
                    if len(unparsed_samples) < 5:
                        unparsed_samples.append(key)
                else:
                    kind = "batch"
                    d = days[bk.ts.strftime("%Y-%m-%d")]
                    d.batches += 1
                    d.bytes += size
                    d.owners.add(bk.owner)
                    owners_all.add(bk.owner)
                    if "/" in bk.trace_type or rel.count("/") > bk.owner.count("/") + 1:
                        d.slash_type_batches += 1
                        totals["batch: trace_type with '/'"] += 1
                    if bk.session_id.startswith("fb-"):
                        d.fallback_session_batches += 1
                    elif bk.session_id in EMPTY_SESSIONS:
                        d.none_session_batches += 1
                    else:
                        d.sessions.add((bk.owner, bk.session_id))
            totals[kind] += 1
            total_bytes[kind] += size

        if seen >= next_report:
            next_report += 100_000
            rate = seen / max(time.monotonic() - started, 1e-6)
            print(f"  … {seen:,} objects listed ({rate:,.0f}/s)", file=sys.stderr)
        if args.max_objects and seen >= args.max_objects:
            print(f"  stopped at --max-objects {args.max_objects:,} (partial result)", file=sys.stderr)
            break

    elapsed = time.monotonic() - started
    ordered = sorted(days.items())

    print(f"\nBucket: {s3_cfg.bucket}   prefix: '{root}'   listed {seen:,} objects in {elapsed:,.0f}s")
    print("\nObjects by kind")
    for kind in ("batch", "batch: trace_type with '/'", "pointer", "media", "other"):
        if kind.startswith("batch:"):
            print(f"    of which trace_type contains '/'  {totals[kind]:>8,}   (invisible to the service's list/search)")
            continue
        print(f"  {kind:<8} {totals[kind]:>12,}   {human(total_bytes[kind]):>12}")
    if unparsed_samples:
        print("  sample 'other' keys:")
        for k in unparsed_samples:
            print(f"    {k}")

    if not ordered:
        print("\nNo batch objects found.")
        return

    print("\nPer day (by ingest ts in key)")
    print(f"  {'day':<10} {'batches':>8} {'size':>11} {'owners':>6} {'sessions':>8} {'fb-*':>7} {'none':>6} {'slash':>6}")
    for day, d in ordered:
        print(f"  {day:<10} {d.batches:>8,} {human(d.bytes):>11} {len(d.owners):>6,} {len(d.sessions):>8,} "
              f"{d.fallback_session_batches:>7,} {d.none_session_batches:>6,} {d.slash_type_batches:>6,}")

    n_days = len(ordered)
    batches = sum(d.batches for _, d in ordered)
    compacted = sum(len(d.owners) for _, d in ordered)  # one Parquet per owner per day
    billing_rows = sum(len(d.sessions) for _, d in ordered)
    months = sorted({day[:7] for day, _ in ordered})
    last7 = ordered[-7:]

    print("\nSummary")
    print(f"  days with data           {n_days:,}  ({ordered[0][0]} … {ordered[-1][0]}), months: {len(months)}")
    print(f"  owners (all time)        {len(owners_all):,}")
    print(f"  batches                  {batches:,}  (avg {batches / n_days:,.0f}/day, "
          f"last 7 days avg {sum(d.batches for _, d in last7) / len(last7):,.0f}/day)")
    print(f"  avg batch size           {human(sum(d.bytes for _, d in ordered) / batches)}")
    print(f"  objects now (all kinds)  {seen:,}")
    print(f"  after compaction         ~{compacted + 2 * n_days:,} objects "
          f"({compacted:,} Parquet + {n_days:,} _billing + {n_days:,} _SUCCESS) in {len(months)} month prefixes")
    print(f"  billing rows (≥)         ~{billing_rows:,} (owner×session×day, before model/provider split)")
    fb = sum(d.fallback_session_batches for _, d in ordered)
    print(f"  batches w/o header session {fb:,} fb-* + {sum(d.none_session_batches for _, d in ordered):,} none "
          f"(fb-* may still carry body.sessionId — see `duckdb --sessions`)")
    print(f"  compaction work          {batches + totals['pointer']:,} GET/DELETE-ish requests for the backlog")

    if args.csv:
        with open(args.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["day", "batches", "bytes", "owners", "sessions",
                        "fallback_session_batches", "none_session_batches", "slash_type_batches"])
            for day, d in ordered:
                w.writerow([day, d.batches, d.bytes, len(d.owners), len(d.sessions),
                            d.fallback_session_batches, d.none_session_batches, d.slash_type_batches])
        print(f"\nPer-day CSV written to {args.csv}")


# ── duckdb ───────────────────────────────────────────────────────────────────

def duckdb_connect(settings: Settings):
    """Same httpfs settings as llogr.search.search_logs."""
    import duckdb
    import duckdb_extension_httpfs
    import glob

    s3_cfg = settings.s3
    ext = glob.glob(str(duckdb_extension_httpfs.__path__[0]) + "/**/httpfs.duckdb_extension", recursive=True)[0]
    tmp = settings.features.duckdb_temp_dir
    os.makedirs(tmp, exist_ok=True)
    os.environ.setdefault("HOME", tmp)
    conn = duckdb.connect(":memory:", config={"temp_directory": tmp, "home_directory": tmp})
    conn.install_extension(ext, force_install=True)
    conn.load_extension("httpfs")

    endpoint = s3_cfg.endpoint or ""
    use_ssl = endpoint.startswith("https://")
    host = endpoint.replace("https://", "").replace("http://", "")
    url_style = "vhost" if s3_cfg.addressing_style == "virtual" else "path"
    conn.execute(f"SET s3_endpoint = '{host}';")
    conn.execute(f"SET s3_access_key_id = '{s3_cfg.access_key_id}';")
    conn.execute(f"SET s3_secret_access_key = '{s3_cfg.secret_access_key}';")
    conn.execute(f"SET s3_region = '{s3_cfg.region}';")
    conn.execute(f"SET s3_use_ssl = {'true' if use_ssl else 'false'};")
    conn.execute(f"SET s3_url_style = '{url_style}';")
    print(f"DuckDB {duckdb.__version__}: endpoint={host} ssl={use_ssl} url_style={url_style} region={s3_cfg.region}")
    return conn


def http_log(conn) -> list[tuple] | None:
    """Return [(method, range_header)] for HTTP requests DuckDB made, if this DuckDB version logs them."""
    try:
        rows = conn.execute(
            "SELECT request.type, request.headers['Range'] FROM duckdb_logs_parsed('HTTP')"
        ).fetchall()
        return rows
    except Exception:
        return None


def check_body_sessions(conn, client, s3_cfg: S3Config, root: str, n: int) -> None:
    """Do batches stored with an fb-* (header fallback) session carry body.sessionId?"""
    print(f"\n[1b] body.sessionId in up to {n} fb-* batches (read-only)")
    keys: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=s3_cfg.bucket, Prefix=root):
        for obj in page.get("Contents", []):
            bk = parse_batch_key(obj["Key"][len(root):])
            if bk and bk.session_id.startswith("fb-"):
                keys.append(obj["Key"])
        if len(keys) >= n * 20:
            break
    if not keys:
        print("    no fb-* batches found")
        return
    step = max(len(keys) // n, 1)
    sample = keys[::step][:n]
    urls = ", ".join(f"'s3://{s3_cfg.bucket}/{k}'" for k in sample)
    rows = conn.execute(f"""
        SELECT count(*) AS events,
               count(DISTINCT filename) FILTER (WHERE coalesce(session_id, '') <> '') AS files_with_session,
               count(DISTINCT session_id) FILTER (WHERE coalesce(session_id, '') <> '') AS distinct_sessions
        FROM read_json_auto([{urls}], union_by_name = true, filename = true)
    """).fetchone()
    print(f"    files sampled={len(sample)} events={rows[0]} files_with_body_session={rows[1]} "
          f"distinct_sessions={rows[2]}")


def cmd_duckdb(settings: Settings, args) -> None:
    s3_cfg = settings.s3
    client = s3_client(s3_cfg)
    root = root_prefix(s3_cfg)
    conn = duckdb_connect(settings)

    # 1. read one existing JSONL batch (read-only)
    print("\n[1] read existing JSONL batch")
    sample = None
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=s3_cfg.bucket, Prefix=root):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            if k.endswith(".jsonl") and "/.sessions/" not in k and "/media/" not in k:
                sample = k
                break
        if sample:
            break
    if not sample:
        print("    no JSONL batch found — skipped")
    else:
        t = time.monotonic()
        n, sess = conn.execute(
            f"SELECT count(*), any_value(session_id) FROM read_json_auto('s3://{s3_cfg.bucket}/{sample}')"
        ).fetchone()
        print(f"    OK  {sample}\n        rows={n} session_id={sess!r} in {time.monotonic() - t:.2f}s")

    if args.sessions:
        check_body_sessions(conn, client, s3_cfg, root, args.sessions)

    if not args.write:
        print("\n[2] Parquet write/range-read test skipped (pass --write to run it)")
        return

    # 2. write a test Parquet file: 200 sessions, 20 row groups, sorted by session_id
    key = f"{root}_probe/llogr-probe-{uuid.uuid4().hex[:8]}.parquet"
    url = f"s3://{s3_cfg.bucket}/{key}"
    print(f"\n[2] write test Parquet → {url}")
    t = time.monotonic()
    conn.execute(f"""
        COPY (
            SELECT 's-' || lpad((i // 1000)::VARCHAR, 4, '0') AS session_id,
                   i AS n,
                   md5(i::VARCHAR) || md5((i + 7)::VARCHAR) AS payload
            FROM range(200000) t(i)
            ORDER BY session_id, n
        ) TO '{url}' (FORMAT parquet, ROW_GROUP_SIZE 10000, COMPRESSION zstd)
    """)
    size = client.head_object(Bucket=s3_cfg.bucket, Key=key)["ContentLength"]
    print(f"    OK  {human(size)} in {time.monotonic() - t:.2f}s")

    try:
        # 3. row-group stats exist and are usable
        rg = conn.execute(
            f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{url}')"
        ).fetchone()[0]
        print(f"\n[3] footer read: {rg} row groups")

        # 4. filtered read: should touch ~1 row group, via ranged GETs
        logging_ok = True
        try:
            conn.execute("CALL enable_logging('HTTP');")
            conn.execute("CALL truncate_duckdb_logs();")
        except Exception:
            logging_ok = False
        t = time.monotonic()
        n = conn.execute(
            f"SELECT count(*), sum(length(payload)) FROM read_parquet('{url}') WHERE session_id = 's-0042'"
        ).fetchone()[0]
        dt = time.monotonic() - t
        print(f"\n[4] filtered read session_id='s-0042': rows={n} (expected 1000) in {dt:.2f}s")
        log = http_log(conn) if logging_ok else None
        if log is None:
            print("    (this DuckDB version doesn't expose HTTP logs; compare timing with a full scan below)")
        else:
            ranged = [r for r in log if r[1]]
            fetched = 0
            for _, rng in ranged:
                try:
                    a, b = rng.removeprefix("bytes=").split("-")
                    fetched += int(b) - int(a) + 1
                except ValueError:
                    pass
            print(f"    HTTP requests: {len(log)}, with Range header: {len(ranged)}, "
                  f"bytes fetched {human(fetched)} of {human(size)} file")
            for method, rng in log[:10]:
                print(f"      {method} {rng or '(no range)'}")
            if log and not ranged:
                print("    WARNING: no ranged GETs — OBS/DuckDB may be downloading whole files")

        t = time.monotonic()
        conn.execute(f"SELECT count(*), sum(length(payload)) FROM read_parquet('{url}')").fetchone()
        print(f"    full scan for comparison: {time.monotonic() - t:.2f}s")
    finally:
        if args.keep:
            print(f"\n    kept {key}")
        else:
            client.delete_object(Bucket=s3_cfg.bucket, Key=key)
            print(f"\n    deleted {key}")


# ── buckets ──────────────────────────────────────────────────────────────────

def cmd_buckets(settings: Settings, args) -> None:
    s3_cfg = settings.s3
    client = s3_client(s3_cfg)
    print(f"Configured bucket: {s3_cfg.bucket}  (addressing_style={s3_cfg.addressing_style}, "
          f"endpoint={s3_cfg.endpoint})")
    try:
        names = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
        print(f"Visible buckets: {len(names)} (OBS default limit 100 per account)")
        for n in names:
            print(f"  {n}")
    except Exception as e:  # noqa: BLE001
        print(f"list_buckets not permitted / failed: {e}")

    if args.try_create:
        name = args.try_create
        print(f"\nCreate/delete test bucket {name!r}")
        try:
            kwargs = {"Bucket": name}
            if s3_cfg.region and s3_cfg.region != "us-east-1":
                kwargs["CreateBucketConfiguration"] = {"LocationConstraint": s3_cfg.region}
            client.create_bucket(**kwargs)
            print("  create: OK")
        except Exception as e:  # noqa: BLE001
            print(f"  create: FAILED — {e}")
            return
        try:
            client.delete_bucket(Bucket=name)
            print("  delete: OK")
        except Exception as e:  # noqa: BLE001
            print(f"  delete: FAILED — {e}  (remove {name!r} manually)")


# ── main ─────────────────────────────────────────────────────────────────────

def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", default=os.getenv("LLOGR_CONFIG", "config.yaml"))
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("count", help="read-only object census of the ingest bucket")
    c.add_argument("--csv", help="write per-day stats to this CSV file")
    c.add_argument("--max-objects", type=int, default=0, help="stop after listing N objects (sampling)")

    d = sub.add_parser("duckdb", help="DuckDB/httpfs read check; --write adds a Parquet range-read test")
    d.add_argument("--write", action="store_true", help="upload, query and delete a test Parquet file")
    d.add_argument("--keep", action="store_true", help="don't delete the test Parquet file")
    d.add_argument("--sessions", type=int, default=0, metavar="N",
                   help="read N fb-* batches and check whether events carry body.sessionId")

    b = sub.add_parser("buckets", help="list buckets; optionally test create/delete")
    b.add_argument("--try-create", metavar="NAME", help="create and immediately delete an empty bucket NAME")

    args = p.parse_args()
    settings = load_config(args.config)
    {"count": cmd_count, "duckdb": cmd_duckdb, "buckets": cmd_buckets}[args.cmd](settings, args)


if __name__ == "__main__":
    main()
