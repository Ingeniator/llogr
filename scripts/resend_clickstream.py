"""Resend batches stored in S3 to clickstream, for batches ingested in a time range.

Use it after clickstream rejected batches (e.g. the 422s on session_id): S3 keeps every
batch as ingest stored it, so each file is sent again the way ingest sends it: same
events, same project, same input_hash, same per-endpoint `agents` filter.

Run it in an llogr pod, which has the config, the secrets and the llogr package:

    kubectl cp scripts/resend_clickstream.py <pod>:/tmp/resend_clickstream.py
    kubectl exec -it <pod> -- python3 /tmp/resend_clickstream.py \\
        --from 2026-12-01T10:00 --to 2026-12-03T18:00             # dry run: what would be sent
    kubectl exec -it <pod> -- python3 /tmp/resend_clickstream.py \\
        --from 2026-12-01T10:00 --to 2026-12-03T18:00 --send

Times are UTC (an explicit offset such as +03:00 is honoured) and select batches by the
ingest time in the S3 key, not by event time. Without --send nothing is sent.

--send records every (key, endpoint) it delivered in --state, so a rerun after an
interruption or a failure resumes and sends only what is left. Events keep their id as
insert_id, so Amplitude itself drops duplicates within 7 days; an endpoint without that
dedup gets a second copy of batches that did arrive the first time.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

# In the pod llogr is installed in /app/.venv; from a checkout use ../src.
_SRC = Path(__file__).resolve().parent.parent / "src"
if (_SRC / "llogr").is_dir():
    sys.path.insert(0, str(_SRC))

import aioboto3  # noqa: E402

from llogr.auth import AuthContext  # noqa: E402
from llogr.clickstream import send_to_clickstream  # noqa: E402
from llogr.config import ClickstreamConfig, Settings, get_settings, load_config  # noqa: E402
from llogr.models import IngestionEvent  # noqa: E402
from llogr.s3 import _s3_client_config, parse_key_meta  # noqa: E402


def _utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _target_name(cfg: ClickstreamConfig) -> str:
    return cfg.name or cfg.api_url


@dataclass
class Batch:
    key: str
    owner: str  # public key the batch was stored under
    ingested_at: datetime


@dataclass
class Stats:
    files: int = 0
    events: int = 0
    sent: Counter = field(default_factory=Counter)        # target -> files
    sent_events: Counter = field(default_factory=Counter)  # target -> events
    skipped_done: Counter = field(default_factory=Counter)
    skipped_agent: Counter = field(default_factory=Counter)
    failed: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)       # "target: reason" -> count
    unreadable: int = 0


async def list_batches(client, bucket: str, root: str, owner: str, start: datetime, end: datetime) -> list[Batch]:
    prefix = root + (owner.strip("/") + "/" if owner else "")
    batches: list[Batch] = []
    listed = 0
    paginator = client.get_paginator("list_objects_v2")
    async for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            listed += 1
            key = obj["Key"]
            rel = key[len(root):]
            if "/" not in rel or "/.sessions/" in rel or "/media/" in rel or not rel.endswith((".jsonl", ".json")):
                continue
            meta = parse_key_meta(rel)
            if meta is None or not (start <= meta.timestamp <= end):
                continue
            batches.append(Batch(key=key, owner=rel.rsplit("/", 1)[0], ingested_at=meta.timestamp))
        print(f"\r  listed {listed:,} objects, {len(batches):,} batches in range", end="", file=sys.stderr, flush=True)
    print(file=sys.stderr)
    batches.sort(key=lambda b: b.ingested_at)
    return batches


def parse_batch(raw: bytes, owner: str) -> tuple[list[IngestionEvent], str, str]:
    """Events, project id and input_hash of one stored batch file."""
    events: list[IngestionEvent] = []
    project_id, input_hash = owner, ""
    for line in raw.decode("utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        # Stored rows are event.model_dump() plus promoted columns; only these four are the event.
        events.append(IngestionEvent(id=row["id"], timestamp=row["timestamp"], type=row["type"], body=row["body"]))
        project_id = row.get("project_id") or project_id
        input_hash = input_hash or row.get("input_hash", "")
    return events, project_id, input_hash


def load_state(path: Path) -> set[tuple[str, str]]:
    done: set[tuple[str, str]] = set()
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip():
                row = json.loads(line)
                done.add((row["key"], row["target"]))
    return done


async def run(args: argparse.Namespace, settings: Settings) -> int:
    s3_cfg = settings.s3
    targets = list(settings.clickstream)
    if args.target:
        unknown = set(args.target) - {_target_name(c) for c in targets}
        if unknown:
            print(f"unknown --target {sorted(unknown)}; configured: {[_target_name(c) for c in targets]}", file=sys.stderr)
            return 2
        targets = [c for c in targets if _target_name(c) in args.target]
    if not targets:
        print("no clickstream endpoint in the config", file=sys.stderr)
        return 2

    start, end = _utc(args.start), _utc(args.end)
    root = f"{s3_cfg.key_prefix.strip('/')}/" if s3_cfg.key_prefix else ""
    state_path = Path(args.state)
    done = load_state(state_path) if args.send else set()

    print(f"bucket {s3_cfg.bucket}, prefix '{root}{args.owner or ''}'", file=sys.stderr)
    print(f"ingested {start.isoformat()} .. {end.isoformat()}", file=sys.stderr)
    print(f"endpoints: {', '.join(_target_name(c) + (f' (agents {list(c.agents)})' if c.agents else '') for c in targets)}", file=sys.stderr)
    if args.send:
        print(f"state: {state_path} ({len(done):,} deliveries already recorded)", file=sys.stderr)
    else:
        print("DRY RUN: add --send to deliver", file=sys.stderr)

    session = aioboto3.Session(
        aws_access_key_id=s3_cfg.access_key_id,
        aws_secret_access_key=s3_cfg.secret_access_key,
        region_name=s3_cfg.region,
    )
    stats = Stats()
    sem = asyncio.Semaphore(args.concurrency)
    state_lock = asyncio.Lock()
    began = time.monotonic()

    async with session.client("s3", endpoint_url=s3_cfg.endpoint, config=_s3_client_config(s3_cfg)) as client:
        batches = await list_batches(client, s3_cfg.bucket, root, args.owner, start, end)
        if not batches:
            print("nothing to resend", file=sys.stderr)
            return 0

        state_file = state_path.open("a") if args.send else None

        async def handle(batch: Batch) -> None:
            async with sem:
                pending = [c for c in targets if (batch.key, _target_name(c)) not in done]
                for c in targets:
                    if c not in pending:
                        stats.skipped_done[_target_name(c)] += 1
                if not pending:
                    return
                try:
                    resp = await client.get_object(Bucket=s3_cfg.bucket, Key=batch.key)
                    raw = await resp["Body"].read()
                    events, project_id, input_hash = parse_batch(raw, batch.owner)
                except Exception as exc:  # noqa: BLE001 - report and go on with the other files
                    stats.unreadable += 1
                    stats.errors[f"read: {type(exc).__name__}: {exc}"[:300]] += 1
                    return
                if not events:
                    return
                stats.files += 1
                stats.events += len(events)
                # Same endpoint selection as processing.ingest.
                agent = next((e.body.get("name", "") for e in events if e.body.get("name")), "")
                auth = AuthContext(public_key=project_id, secret_key="")
                for cfg in pending:
                    name = _target_name(cfg)
                    if cfg.agents and agent not in cfg.agents:
                        stats.skipped_agent[name] += 1
                        continue
                    if not args.send:
                        stats.sent[name] += 1
                        stats.sent_events[name] += len(events)
                        continue
                    try:
                        await send_to_clickstream(events, auth, cfg, input_hash=input_hash)
                    except Exception as exc:  # noqa: BLE001
                        stats.failed[name] += 1
                        stats.errors[f"{name}: {type(exc).__name__}: {exc}"[:300]] += 1
                        continue
                    stats.sent[name] += 1
                    stats.sent_events[name] += len(events)
                    async with state_lock:
                        state_file.write(json.dumps({"key": batch.key, "target": name}) + "\n")
                        state_file.flush()

        tasks = [asyncio.create_task(handle(b)) for b in batches]
        total = len(tasks)
        for i, task in enumerate(asyncio.as_completed(tasks), 1):
            await task
            if i % 100 == 0 or i == total:
                rate = i / max(time.monotonic() - began, 1e-6)
                print(f"\r  {i:,}/{total:,} files, {sum(stats.failed.values()):,} failed, {rate:.1f} files/s",
                      end="", file=sys.stderr, flush=True)
        print(file=sys.stderr)
        if state_file:
            state_file.close()

    verb = "sent" if args.send else "would send"
    print(f"\n{stats.files:,} batch files, {stats.events:,} events read")
    for cfg in targets:
        name = _target_name(cfg)
        line = f"  {name}: {verb} {stats.sent[name]:,} files / {stats.sent_events[name]:,} events"
        if stats.failed[name]:
            line += f", FAILED {stats.failed[name]:,}"
        if stats.skipped_agent[name]:
            line += f", {stats.skipped_agent[name]:,} skipped (agent filter)"
        if stats.skipped_done[name]:
            line += f", {stats.skipped_done[name]:,} already delivered"
        print(line)
    if stats.unreadable:
        print(f"  unreadable files: {stats.unreadable:,}")
    if stats.errors:
        print("errors (top 10):")
        for reason, n in stats.errors.most_common(10):
            print(f"  {n:>6}  {reason}")
        if args.send:
            print("rerun the same command to retry only the failed ones")
    return 1 if stats.errors else 0


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from", dest="start", required=True, help="ingest time from, ISO-8601 (UTC unless an offset is given)")
    ap.add_argument("--to", dest="end", required=True, help="ingest time to, inclusive")
    ap.add_argument("--send", action="store_true", help="deliver; without it only report what would be sent")
    ap.add_argument("--target", action="append", help="clickstream endpoint name (repeatable); default: all configured")
    ap.add_argument("--owner", default="", help="only batches stored under this public key or group prefix, e.g. 'myorg' or 'myorg/alice'")
    ap.add_argument("--concurrency", type=int, default=4, help="files processed at once (default 4)")
    ap.add_argument("--state", default="/tmp/resend_clickstream.state.jsonl", help="file recording delivered (key, endpoint) pairs")
    ap.add_argument("--config", help="config.yaml path; default: what llogr itself uses (LLOGR_CONFIG)")
    ap.add_argument("--verbose", action="store_true", help="show llogr's own per-request log lines")
    args = ap.parse_args()

    if _utc(args.start) >= _utc(args.end):
        ap.error("--from must be before --to")
    # llogr's clickstream client logs a line per request and per retry; keep the output readable.
    logging.basicConfig(level=logging.INFO if args.verbose else logging.ERROR, stream=sys.stderr)
    if not args.verbose:
        import structlog
        structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.ERROR))

    settings = load_config(args.config) if args.config else get_settings()
    sys.exit(asyncio.run(run(args, settings)))


if __name__ == "__main__":
    main()
