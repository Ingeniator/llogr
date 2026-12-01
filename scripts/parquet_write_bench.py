"""Measure the added ingest latency of writing each batch as Parquet (docs/storage-design.md, open question 7).

Uses real batches from the legacy prefix (read-only GETs) so row counts and sizes match production.
Falls back to synthetic batches with --synthetic. For each batch it times:

  jsonl          today: json.dumps lines → bytes (baseline)
  duckdb         rows (+ raw) → temp JSONL → DuckDB COPY … TO temp .parquet (zstd) → bytes
  pyarrow        rows (+ raw) → pa.Table → pq.write_table(BytesIO)   (only if pyarrow is installed)
  put_jsonl/put_parquet   with --upload: PUT to {key_prefix}/_probe/bench-<rand>/ and DELETE afterwards

    python3 parquet_write_bench.py --config /etc/tagme/configMap/config.yaml --batches 200
    python3 parquet_write_bench.py --config ... --batches 200 --upload
"""
from __future__ import annotations

import argparse
import io
import json
import os
import random
import statistics
import sys
import tempfile
import time
import uuid
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from llogr.config import load_config  # noqa: E402
from llogr.s3 import _s3_client_config  # noqa: E402


def pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round(p / 100 * (len(values) - 1)))))
    return values[k]


def fetch_real_batches(client, bucket: str, root: str, n: int) -> list[list[dict]]:
    keys: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=root):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            if k.endswith(".jsonl") and "/.sessions/" not in k and "/media/" not in k and "/_probe/" not in k:
                keys.append(k)
        if len(keys) >= n * 20:
            break
    random.seed(42)
    sample = random.sample(keys, min(n, len(keys)))
    batches = []
    for k in sample:
        body = client.get_object(Bucket=bucket, Key=k)["Body"].read().decode()
        rows = [json.loads(line) for line in body.splitlines() if line.strip()]
        if rows:
            batches.append(rows)
    return batches


def synthetic_batches(n: int) -> list[list[dict]]:
    out = []
    for i in range(n):
        rows = []
        for j in range(random.choice([1, 2, 4, 8])):
            rows.append({
                "id": str(uuid.uuid4()), "timestamp": "2026-12-01T10:00:00.000Z", "type": "generation-create",
                "body": {"id": str(uuid.uuid4()), "input": "x" * random.randint(200, 20000),
                         "output": "y" * random.randint(200, 8000), "model": "gpt-4o"},
                "project_id": "org/user", "session_id": str(uuid.uuid4()), "trace_id": str(uuid.uuid4()),
                "model": "gpt-4o", "cost": 0.01, "input_cost": 0.004, "output_cost": 0.006,
                "input_tokens": 1000, "output_tokens": 500, "total_tokens": 1500,
            })
        out.append(rows)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.getenv("LLOGR_CONFIG", "config.yaml"))
    ap.add_argument("--batches", type=int, default=200)
    ap.add_argument("--synthetic", action="store_true", help="don't read real batches")
    ap.add_argument("--upload", action="store_true", help="also time PUT of both formats (writes + deletes under _probe/)")
    args = ap.parse_args()

    settings = load_config(args.config)
    s3_cfg = settings.s3
    client = boto3.client("s3", endpoint_url=s3_cfg.endpoint, aws_access_key_id=s3_cfg.access_key_id,
                          aws_secret_access_key=s3_cfg.secret_access_key, region_name=s3_cfg.region,
                          config=_s3_client_config(s3_cfg))
    root = f"{s3_cfg.key_prefix.strip('/')}/" if s3_cfg.key_prefix else ""

    if args.synthetic:
        batches = synthetic_batches(args.batches)
        print(f"{len(batches)} synthetic batches")
    else:
        t = time.monotonic()
        batches = fetch_real_batches(client, s3_cfg.bucket, root, args.batches)
        print(f"{len(batches)} real batches sampled in {time.monotonic() - t:.1f}s")
    if not batches:
        print("no batches")
        return

    import duckdb
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pa = pq = None
        print("pyarrow not installed → pyarrow timing skipped")

    tmp = settings.features.duckdb_temp_dir or tempfile.gettempdir()
    os.makedirs(tmp, exist_ok=True)
    con = duckdb.connect(":memory:")

    times: dict[str, list[float]] = {"jsonl": [], "duckdb": []}
    if pa:
        times["pyarrow"] = []
    if args.upload:
        times["put_jsonl"] = []
        times["put_parquet"] = []
    sizes = {"jsonl": [], "parquet": []}
    rows_per_batch = [len(b) for b in batches]
    probe = f"{root}_probe/bench-{uuid.uuid4().hex[:8]}/"
    uploaded: list[str] = []

    try:
        for i, rows in enumerate(batches):
            # baseline: what ingest does today
            t = time.perf_counter()
            jsonl = "\n".join(json.dumps(r, default=str) for r in rows).encode()
            times["jsonl"].append(time.perf_counter() - t)
            sizes["jsonl"].append(len(jsonl))

            # duckdb: temp JSONL with raw → COPY to parquet → read bytes
            t = time.perf_counter()
            with_raw = "\n".join(json.dumps({**r, "raw": json.dumps(r, default=str)}, default=str) for r in rows)
            src = os.path.join(tmp, f"bench-{i}.jsonl")
            dst = os.path.join(tmp, f"bench-{i}.parquet")
            with open(src, "w") as f:
                f.write(with_raw)
            con.execute(f"COPY (SELECT * FROM read_json_auto('{src}', format='newline_delimited')) "
                        f"TO '{dst}' (FORMAT parquet, COMPRESSION zstd)")
            with open(dst, "rb") as f:
                parquet_bytes = f.read()
            os.remove(src)
            os.remove(dst)
            times["duckdb"].append(time.perf_counter() - t)
            sizes["parquet"].append(len(parquet_bytes))

            if pa:
                t = time.perf_counter()
                table = pa.Table.from_pylist([{**r, "body": json.dumps(r.get("body"), default=str),
                                               "raw": json.dumps(r, default=str)} for r in rows])
                buf = io.BytesIO()
                pq.write_table(table, buf, compression="zstd")
                times["pyarrow"].append(time.perf_counter() - t)

            if args.upload:
                for fmt, data in (("jsonl", jsonl), ("parquet", parquet_bytes)):
                    key = f"{probe}{i}.{fmt}"
                    t = time.perf_counter()
                    client.put_object(Bucket=s3_cfg.bucket, Key=key, Body=data)
                    times[f"put_{fmt}"].append(time.perf_counter() - t)
                    uploaded.append(key)
    finally:
        for k in uploaded:
            try:
                client.delete_object(Bucket=s3_cfg.bucket, Key=k)
            except Exception as e:  # noqa: BLE001
                print(f"cleanup failed {k}: {e}")

    print(f"\nrows/batch: median {statistics.median(rows_per_batch)}, max {max(rows_per_batch)}")
    print(f"size: jsonl median {statistics.median(sizes['jsonl']) / 1024:.1f} KB, "
          f"parquet median {statistics.median(sizes['parquet']) / 1024:.1f} KB")
    print(f"\n{'method':<12} {'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8} {'max ms':>8}")
    for name, vals in times.items():
        ms = [v * 1000 for v in vals]
        print(f"{name:<12} {pct(ms, 50):>8.1f} {pct(ms, 95):>8.1f} {pct(ms, 99):>8.1f} {max(ms):>8.1f}")
    base = [v * 1000 for v in times["jsonl"]]
    for name in ("duckdb", "pyarrow"):
        if name in times:
            added = [a * 1000 - b for a, b in zip(times[name], base)]
            print(f"\nadded by {name} vs today: p50 {pct(added, 50):.1f} ms, p95 {pct(added, 95):.1f} ms")
    if args.upload:
        print("(PUT times are network + OBS; compare put_parquet with put_jsonl)")


if __name__ == "__main__":
    main()
