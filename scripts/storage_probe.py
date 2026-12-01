"""Storage probe for the compaction design (docs/storage-design.md).

Uses the same config loader as the service, so vault refs and env vars resolve the same way.

    uv run python scripts/storage_probe.py --config config.yaml count [--csv days.csv] [--max-objects N]
    uv run python scripts/storage_probe.py --config config.yaml duckdb [--write] [--keep]
    uv run python scripts/storage_probe.py --config config.yaml buckets [--try-create NAME]

count    READ-ONLY. Lists the ingest bucket (LIST only, no GETs) and reports objects per day, owners,
         sessions, pointer/media counts and the projected compacted object count.
duckdb   Without --write: READ-ONLY, reads one existing JSONL batch through DuckDB httpfs.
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
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from llogr.config import S3Config, Settings, load_config  # noqa: E402
from llogr.s3 import _s3_client_config, parse_key_meta  # noqa: E402

EMPTY_SESSIONS = {"", "none", "unknown"}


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
    no_session_batches: int = 0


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
                meta = parse_key_meta(rel) if rel.endswith((".jsonl", ".json")) else None
                if meta is None:
                    kind = "other"
                    if len(unparsed_samples) < 5:
                        unparsed_samples.append(key)
                else:
                    kind = "batch"
                    owner = rel.rsplit("/", 1)[0]
                    day = meta.timestamp.strftime("%Y-%m-%d")
                    d = days[day]
                    d.batches += 1
                    d.bytes += size
                    d.owners.add(owner)
                    owners_all.add(owner)
                    if meta.session_id in EMPTY_SESSIONS or meta.session_id.startswith("fb-"):
                        d.no_session_batches += 1
                    else:
                        d.sessions.add((owner, meta.session_id))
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
    for kind in ("batch", "pointer", "media", "other"):
        print(f"  {kind:<8} {totals[kind]:>12,}   {human(total_bytes[kind]):>12}")
    if unparsed_samples:
        print("  sample 'other' keys:")
        for k in unparsed_samples:
            print(f"    {k}")

    if not ordered:
        print("\nNo batch objects found.")
        return

    print("\nPer day (by ingest ts in key)")
    print(f"  {'day':<10} {'batches':>10} {'size':>11} {'owners':>7} {'sessions':>9} {'no-sess':>8}")
    for day, d in ordered:
        print(f"  {day:<10} {d.batches:>10,} {human(d.bytes):>11} {len(d.owners):>7,} "
              f"{len(d.sessions):>9,} {d.no_session_batches:>8,}")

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
          f"({compacted:,} Parquet + {n_days:,} _billing + {n_days:,} _SUCCESS) in {len(months)} monthly buckets")
    print(f"  billing rows (≥)         ~{billing_rows:,} (owner×session×day, before model/provider split)")
    print(f"  compaction work          {batches + totals['pointer']:,} GET/DELETE-ish requests for the backlog")

    if args.csv:
        with open(args.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["day", "batches", "bytes", "owners", "sessions", "no_session_batches"])
            for day, d in ordered:
                w.writerow([day, d.batches, d.bytes, len(d.owners), len(d.sessions), d.no_session_batches])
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

    b = sub.add_parser("buckets", help="list buckets; optionally test create/delete")
    b.add_argument("--try-create", metavar="NAME", help="create and immediately delete an empty bucket NAME")

    args = p.parse_args()
    settings = load_config(args.config)
    {"count": cmd_count, "duckdb": cmd_duckdb, "buckets": cmd_buckets}[args.cmd](settings, args)


if __name__ == "__main__":
    main()
