"""OBS operations probe for compaction (docs/storage-design.md, Operations).

Checks that the configured credentials can do what compaction and drop-month need:
CopyObject, multi-object DeleteObjects (CRC32 vs Content-MD5), single DeleteObject,
LIST with Delimiter, and conditional PUT (If-None-Match, for the compaction lock).

Writes only under {key_prefix}/_probe/obs-ops-<random>/ and deletes everything it wrote.

    python3 obs_ops_probe.py --config /etc/tagme/configMap/config.yaml
    python3 obs_ops_probe.py --config ... --timing [--timing-objects 64] [--parallel 16] [--object-kb 170]

--timing also measures per-request latency and throughput of GET, CopyObject and DeleteObjects,
one at a time and with --parallel threads, to replace the guesses in the compaction time estimate.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import os
import statistics
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from llogr.config import load_config  # noqa: E402
from llogr.s3 import _s3_client_config  # noqa: E402

RESULTS: list[tuple[str, bool, str]] = []


def record(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    print(f"  {'OK  ' if ok else 'FAIL'} {name}{(' — ' + detail) if detail else ''}")


def err(e: Exception) -> str:
    if isinstance(e, ClientError):
        r = e.response.get("Error", {})
        return f"{r.get('Code')}: {r.get('Message')} (HTTP {e.response.get('ResponseMetadata', {}).get('HTTPStatusCode')})"
    return f"{type(e).__name__}: {e}"


def make_client(s3_cfg, config: BotoConfig):
    return boto3.client(
        "s3",
        endpoint_url=s3_cfg.endpoint,
        aws_access_key_id=s3_cfg.access_key_id,
        aws_secret_access_key=s3_cfg.secret_access_key,
        region_name=s3_cfg.region,
        config=config,
    )


def add_content_md5(params, **_):
    """botocore hook: set Content-MD5 on DeleteObjects (what older S3 APIs / OBS expect)."""
    body = params.get("body") or b""
    if isinstance(body, str):
        body = body.encode()
    params["headers"]["Content-MD5"] = base64.b64encode(hashlib.md5(body).digest()).decode()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.getenv("LLOGR_CONFIG", "config.yaml"))
    ap.add_argument("--keep", action="store_true", help="don't clean up (debugging)")
    ap.add_argument("--timing", action="store_true", help="also time GET / CopyObject / DeleteObjects")
    ap.add_argument("--timing-objects", type=int, default=64, help="objects per timing test (default 64)")
    ap.add_argument("--parallel", type=int, default=16, help="threads for the parallel timing (default 16)")
    ap.add_argument("--object-kb", type=int, default=170, help="object size for timing (default 170 KB, avg legacy batch)")
    ap.add_argument("--est-batches", type=int, default=32341,
                    help="legacy batch count for the estimate (from storage_probe.py count; default lt-tagme)")
    ap.add_argument("--est-pointers", type=int, default=11686, help="legacy .sessions pointer count (default lt-tagme)")
    ap.add_argument("--est-media", type=int, default=26039, help="legacy media object count (default lt-tagme)")
    args = ap.parse_args()

    s3_cfg = load_config(args.config).s3
    client = make_client(s3_cfg, _s3_client_config(s3_cfg))
    bucket = s3_cfg.bucket
    root = f"{s3_cfg.key_prefix.strip('/')}/" if s3_cfg.key_prefix else ""
    base = f"{root}_probe/obs-ops-{uuid.uuid4().hex[:8]}/"
    import botocore
    print(f"bucket={bucket} endpoint={s3_cfg.endpoint} style={s3_cfg.addressing_style} botocore={botocore.__version__}")
    print(f"probe prefix: {base}\n")

    written: set[str] = set()

    def put(key: str, body: bytes, **kw):
        client.put_object(Bucket=bucket, Key=key, Body=body, **kw)
        written.add(key)

    try:
        # 1. setup
        print("[1] PUT test objects")
        small = b'{"probe": true}\n'
        big = os.urandom(6 * 1024 * 1024)  # 6 MB, incompressible
        try:
            for i in range(4):
                put(f"{base}src/obj-{i}.jsonl", small)
            put(f"{base}src/big.bin", big)
            put(f"{base}src/media/m1.meta.json", b'{"mediaId":"m1"}', ContentType="application/json")
            record("PutObject", True, "6 objects (one 6 MB)")
        except Exception as e:  # noqa: BLE001
            record("PutObject", False, err(e))
            return

        # 2. CopyObject (server-side), small and large, verify size/etag
        print("\n[2] CopyObject (server-side, like move-to-trash and media copy)")
        for name in ("obj-0.jsonl", "big.bin", "media/m1.meta.json"):
            src, dst = f"{base}src/{name}", f"{base}trash/dt=2026-12-01/{name}"
            try:
                client.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": src})
                written.add(dst)
                hs, hd = client.head_object(Bucket=bucket, Key=src), client.head_object(Bucket=bucket, Key=dst)
                same = hs["ContentLength"] == hd["ContentLength"] and hs["ETag"] == hd["ETag"]
                record(f"CopyObject {name}", same,
                       f"size {hd['ContentLength']}, etag {'matches' if same else 'DIFFERS'}; "
                       f"LastModified src={hs['LastModified']:%H:%M:%S} dst={hd['LastModified']:%H:%M:%S}")
            except Exception as e:  # noqa: BLE001
                record(f"CopyObject {name}", False, err(e))

        # 2b. CopyObject with metadata replace (media .meta.json rewrite during copy)
        try:
            dst = f"{base}trash/dt=2026-12-01/media/m1-replaced.meta.json"
            client.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": f"{base}src/media/m1.meta.json"},
                               MetadataDirective="REPLACE", ContentType="application/json",
                               Metadata={"original-ts": "2026-09-01T00:00:00Z"})
            written.add(dst)
            md = client.head_object(Bucket=bucket, Key=dst).get("Metadata", {})
            record("CopyObject MetadataDirective=REPLACE", md.get("original-ts") == "2026-09-01T00:00:00Z", f"metadata={md}")
        except Exception as e:  # noqa: BLE001
            record("CopyObject MetadataDirective=REPLACE", False, err(e))

        # 3. LIST with Delimiter
        print("\n[3] ListObjectsV2 with Delimiter='/'")
        try:
            resp = client.list_objects_v2(Bucket=bucket, Prefix=f"{base}src/", Delimiter="/")
            files = [o["Key"].rsplit("/", 1)[-1] for o in resp.get("Contents", [])]
            dirs = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
            ok = "big.bin" in files and any(d.endswith("media/") for d in dirs)
            record("List with Delimiter", ok, f"files={files} prefixes={dirs}")
        except Exception as e:  # noqa: BLE001
            record("List with Delimiter", False, err(e))

        # 4. DeleteObjects (multi) — default client config (as llogr uses it)
        print("\n[4] DeleteObjects (multi-object delete)")
        batch1 = [f"{base}src/obj-1.jsonl", f"{base}src/obj-2.jsonl"]
        try:
            r = client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in batch1], "Quiet": False})
            deleted = {d["Key"] for d in r.get("Deleted", [])}
            errors = r.get("Errors", [])
            record("DeleteObjects (llogr client config)", deleted == set(batch1) and not errors,
                   f"deleted={len(deleted)} errors={errors}")
            written -= deleted
        except Exception as e:  # noqa: BLE001
            record("DeleteObjects (llogr client config)", False, err(e))

            # 4b. retry with explicit Content-MD5 header
            md5_client = make_client(s3_cfg, _s3_client_config(s3_cfg))
            md5_client.meta.events.register("before-sign.s3.DeleteObjects", add_content_md5)
            try:
                r = md5_client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in batch1]})
                deleted = {d["Key"] for d in r.get("Deleted", [])}
                record("DeleteObjects with Content-MD5 hook", deleted == set(batch1), f"deleted={len(deleted)}")
                written -= deleted
            except Exception as e2:  # noqa: BLE001
                record("DeleteObjects with Content-MD5 hook", False, err(e2) + " → use single DeleteObject")

        # 5. single DeleteObject
        print("\n[5] DeleteObject (single)")
        try:
            k = f"{base}src/obj-3.jsonl"
            client.delete_object(Bucket=bucket, Key=k)
            written.discard(k)
            try:
                client.head_object(Bucket=bucket, Key=k)
                record("DeleteObject", False, "object still exists after delete")
            except ClientError:
                record("DeleteObject", True)
        except Exception as e:  # noqa: BLE001
            record("DeleteObject", False, err(e))

        # 6. Conditional PUT (If-None-Match: *) for the compaction lock
        print("\n[6] Conditional PUT If-None-Match='*' (compaction _LOCK)")
        lock = f"{base}_control/_LOCK"
        try:
            put(lock, b'{"run":"a"}', IfNoneMatch="*")
            try:
                client.put_object(Bucket=bucket, Key=lock, Body=b'{"run":"b"}', IfNoneMatch="*")
                body = client.get_object(Bucket=bucket, Key=lock)["Body"].read()
                record("If-None-Match honoured", False,
                       f"second PUT succeeded (content now {body!r}) → OBS ignores it; rely on CronJob concurrencyPolicy only")
            except ClientError as e:
                code = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                record("If-None-Match honoured", code in (409, 412), f"second PUT rejected: {err(e)}")
        except TypeError:
            record("If-None-Match honoured", False, "this botocore has no IfNoneMatch parameter")
        except Exception as e:  # noqa: BLE001
            record("If-None-Match honoured", False, f"first PUT failed: {err(e)}")

        # 7. Timing (optional)
        if args.timing:
            print(f"\n[7] Timing: {args.timing_objects} objects of {args.object_kb} KB, 1 thread vs {args.parallel} threads")
            n, body = args.timing_objects, os.urandom(args.object_kb * 1024)
            tdir = f"{base}timing/"
            src_keys = [f"{tdir}src/{i:05d}.bin" for i in range(n)]

            def timed(fn, key):
                t0 = time.perf_counter()
                fn(key)
                return time.perf_counter() - t0

            def run(label, fn, keys, threads):
                t0 = time.perf_counter()
                if threads == 1:
                    lat = [timed(fn, k) for k in keys]
                else:
                    with ThreadPoolExecutor(threads) as ex:
                        lat = list(ex.map(lambda k: timed(fn, k), keys))
                wall = time.perf_counter() - t0
                lat_ms = sorted(x * 1000 for x in lat)
                p95 = lat_ms[min(len(lat_ms) - 1, int(0.95 * (len(lat_ms) - 1) + 0.5))]
                rate = len(keys) / wall
                print(f"  {label:<26} p50 {statistics.median(lat_ms):7.1f} ms  p95 {p95:7.1f} ms  "
                      f"{rate:7.1f} obj/s  wall {wall:6.2f} s")
                return rate

            try:
                def do_put(k):
                    client.put_object(Bucket=bucket, Key=k, Body=body)
                    written.add(k)
                with ThreadPoolExecutor(args.parallel) as ex:
                    list(ex.map(do_put, src_keys))

                rates = {}
                for threads in (1, args.parallel):
                    tag = f"x{threads}"
                    rates[f"get {tag}"] = run(f"GET {tag}", lambda k: client.get_object(Bucket=bucket, Key=k)["Body"].read(),
                                              src_keys, threads)

                    def do_copy(k, tag=tag):
                        dst = k.replace("/src/", f"/copy-{tag}/")
                        client.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": k})
                        written.add(dst)
                    rates[f"copy {tag}"] = run(f"CopyObject {tag}", do_copy, src_keys, threads)

                # batch delete of the copies (one call per --parallel copy set)
                copies = sorted(k for k in written if "/copy-" in k)
                t0 = time.perf_counter()
                for i in range(0, len(copies), 1000):
                    chunk = copies[i:i + 1000]
                    client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True})
                    written.difference_update(chunk)
                dt = time.perf_counter() - t0
                print(f"  {'DeleteObjects':<26} {len(copies)} keys in {dt:.2f} s ({len(copies) / dt:.0f} obj/s)")

                g1, gp = rates["get x1"], rates[f"get x{args.parallel}"]
                c1, cp = rates["copy x1"], rates[f"copy x{args.parallel}"]
                print(f"\n  speed-up with {args.parallel} threads: GET {gp / g1:.1f}x, CopyObject {cp / c1:.1f}x")
                b, m = args.est_batches, args.est_media
                print(f"  migration estimate ({b:,} batches read + moved; {m:,} media objects × ~3 ops;"
                      f" {args.est_pointers:,} pointers deleted in batches):")
                for label, g, c in (("1 thread", g1, c1), (f"{args.parallel} threads", gp, cp)):
                    secs = b / g + b / c + m * 3 / c
                    print(f"    {label:<11} ~{secs / 60:.0f} min of S3 time (+ DuckDB processing)")
                record("Timing", True, f"GET {gp:.0f} obj/s, Copy {cp:.0f} obj/s with {args.parallel} threads")
            except Exception as e:  # noqa: BLE001
                record("Timing", False, err(e))

    finally:
        if args.keep:
            print(f"\nkept {len(written)} objects under {base}")
        else:
            for k in sorted(written):
                try:
                    client.delete_object(Bucket=bucket, Key=k)
                except Exception as e:  # noqa: BLE001
                    print(f"  cleanup failed for {k}: {err(e)}")
            print(f"\ncleaned up {len(written)} objects under {base}")

    print("\nSummary")
    for name, ok, _ in RESULTS:
        print(f"  {'OK  ' if ok else 'FAIL'} {name}")


if __name__ == "__main__":
    main()
