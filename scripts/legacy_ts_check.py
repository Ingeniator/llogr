"""Check whether the ingest ts in legacy keys is reliable (docs/storage-design.md, open question 8).

READ-ONLY: LIST only, no GETs. For each legacy batch key it compares the ts in the key
(set by the llogr replica's clock just before upload) with OBS LastModified (set by OBS when
the upload completed):

    delta = LastModified − key ts

Expected: small and positive (upload time). Negative values mean a replica clock ran ahead
of OBS; large positive values mean a slow upload or a replica clock running behind.
What matters for the design is whether a batch would land on a different DAY.

    python3 legacy_ts_check.py --config /etc/tagme/configMap/config.yaml [--csv deltas.csv]
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from llogr.config import load_config  # noqa: E402
from llogr.s3 import S3_KEY_TS_FORMAT, _s3_client_config  # noqa: E402


def key_ts(rel: str) -> datetime | None:
    """ts field of '{owner}/{session}_{trace}_{type}_{hash}_{ts}_{uuid}.jsonl', parsed from the right."""
    if not rel.endswith((".jsonl", ".json")) or "/.sessions/" in rel or "/media/" in rel:
        return None
    name = rel.removesuffix(".jsonl").removesuffix(".json")
    try:
        _rest, _hash, ts_str, _uuid = name.rsplit("_", 3)
        return datetime.strptime(ts_str, S3_KEY_TS_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def pct(values: list[float], p: float) -> float:
    values = sorted(values)
    return values[max(0, min(len(values) - 1, int(round(p / 100 * (len(values) - 1)))))]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.getenv("LLOGR_CONFIG", "config.yaml"))
    ap.add_argument("--csv", help="write key, key_ts, last_modified, delta_s for |delta| > --threshold")
    ap.add_argument("--threshold", type=float, default=60.0, help="seconds; deltas beyond this are listed")
    args = ap.parse_args()

    s3_cfg = load_config(args.config).s3
    client = boto3.client("s3", endpoint_url=s3_cfg.endpoint, aws_access_key_id=s3_cfg.access_key_id,
                          aws_secret_access_key=s3_cfg.secret_access_key, region_name=s3_cfg.region,
                          config=_s3_client_config(s3_cfg))
    root = f"{s3_cfg.key_prefix.strip('/')}/" if s3_cfg.key_prefix else ""

    deltas: list[float] = []
    outliers: list[tuple[str, datetime, datetime, float]] = []
    day_mismatch = 0
    month_mismatch = 0
    by_hour_negative = Counter()
    listed = 0

    for page in client.get_paginator("list_objects_v2").paginate(Bucket=s3_cfg.bucket, Prefix=root):
        for obj in page.get("Contents", []):
            listed += 1
            ts = key_ts(obj["Key"][len(root):])
            if ts is None:
                continue
            lm = obj["LastModified"].astimezone(timezone.utc)
            d = (lm - ts).total_seconds()
            deltas.append(d)
            if ts.date() != lm.date():
                day_mismatch += 1
                if (ts.year, ts.month) != (lm.year, lm.month):
                    month_mismatch += 1
            if d < -1:
                by_hour_negative[ts.strftime("%Y-%m-%d")] += 1
            if abs(d) > args.threshold:
                outliers.append((obj["Key"], ts, lm, d))

    if not deltas:
        print(f"listed {listed} objects, no legacy batch keys found")
        return

    neg = [d for d in deltas if d < -1]
    print(f"listed {listed:,} objects, {len(deltas):,} legacy batch keys\n")
    print("delta = OBS LastModified − key ts (seconds)")
    print(f"  min {min(deltas):.1f}  p1 {pct(deltas, 1):.1f}  p50 {pct(deltas, 50):.1f}  "
          f"p99 {pct(deltas, 99):.1f}  max {max(deltas):.1f}")
    print(f"  negative (< −1 s, replica clock ahead): {len(neg):,}"
          + (f", worst {min(neg):.1f} s" if neg else ""))
    print(f"  |delta| > {args.threshold:.0f} s: {len(outliers):,}")
    print(f"\nday assignment would differ (key day ≠ LastModified day): {day_mismatch:,}")
    print(f"month assignment would differ: {month_mismatch:,}")
    if by_hour_negative:
        print("\ndays with negative deltas (top 10):")
        for day, n in by_hour_negative.most_common(10):
            print(f"  {day}  {n}")

    print("\nVerdict:")
    if day_mismatch == 0 and not neg:
        print("  key ts is reliable: no clock-ahead cases and no batch changes day.")
    elif day_mismatch == 0:
        print("  clocks drift slightly but no batch changes day: key ts is safe to partition by.")
    else:
        print("  some batches would change day — check the listed outliers; they are near midnight or")
        print("  written by a replica with a skewed clock. The design still uses key ts (it's what ingest")
        print("  recorded); the mismatch only matters for comparing against ClickHouse/OBS times.")

    if args.csv and outliers:
        with open(args.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["key", "key_ts", "last_modified", "delta_s"])
            for k, ts, lm, d in outliers:
                w.writerow([k, ts.isoformat(), lm.isoformat(), f"{d:.1f}"])
        print(f"\noutliers written to {args.csv}")


if __name__ == "__main__":
    main()
