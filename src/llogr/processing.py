from __future__ import annotations

import asyncio
import structlog

from llogr.auth import AuthContext
from llogr.config import get_settings
from llogr.metrics import EVENTS_INGESTED, S3_QUOTA_EXCEEDED
from llogr.models import IngestionEvent
from llogr.s3_errors import S3_QUOTA_FAILURE, is_quota_exceeded, s3_error_code

logger = structlog.get_logger(__name__)

# event types where updates should be merged back into the corresponding create
_MERGE_PAIRS: dict[str, str] = {
    "generation-update": "generation-create",
    "span-update": "span-create",
}


def _merge_update_events(batch: list[IngestionEvent]) -> list[IngestionEvent]:
    """Merge *-update events into corresponding *-create events in the same batch.

    Langfuse SDK streaming pattern sends a generation-create (input only, no
    output) followed by a generation-update (full output + usage) in the same
    flush batch.  Without merging, the create row stored in ClickHouse has no
    output, and queries that filter on event_type='generation-create' miss the
    actual LLM response.

    Merging is keyed on body["id"] (the Langfuse observation/span ID, which is
    the same in both the create and the update event).  Fields from the update
    overwrite those in the create; the "id" key itself is never overwritten.
    Update events that have no matching create in this batch are kept as-is.
    """
    creates: dict[str, IngestionEvent] = {}  # body.id → create event
    update_groups: dict[str, list[IngestionEvent]] = {}  # body.id → [updates]
    other: list[IngestionEvent] = []

    for event in batch:
        body_id: str = event.body.get("id", "")
        target_type = _MERGE_PAIRS.get(event.type)
        if target_type is not None:
            # This is an *-update event
            if body_id:
                update_groups.setdefault(body_id, []).append(event)
            else:
                other.append(event)
        elif event.type in _MERGE_PAIRS.values():
            # This is a *-create event
            if body_id:
                creates[body_id] = event
            else:
                other.append(event)
        else:
            other.append(event)

    standalone_updates: list[IngestionEvent] = []
    for body_id, updates in update_groups.items():
        if body_id in creates:
            create_ev = creates[body_id]
            for update_ev in updates:
                for key, value in update_ev.body.items():
                    if key != "id" and value is not None:
                        create_ev.body[key] = value
            logger.debug(
                "merged_generation_update",
                body_id=body_id,
                update_count=len(updates),
            )
        else:
            standalone_updates.extend(updates)

    return list(creates.values()) + standalone_updates + other


async def ingest(
    batch: list[IngestionEvent],
    auth: AuthContext,
    session_id: str = "",
    request_id: str = "",
    agent_name: str = "",
) -> list[str]:
    """Store events to all configured backends. Returns list of failed backend names."""
    settings = get_settings()
    backends = settings.features.store_backends
    stored_to = []
    failed = []

    # Merge generation-update / span-update into their create counterparts so
    # that streaming traces (which arrive as separate create + update events)
    # are stored as a single complete row in every backend.
    batch = _merge_update_events(batch)

    # Stamp fallback session_id onto events that don't carry one
    if session_id:
        for event in batch:
            if not event.body.get("sessionId"):
                event.body["sessionId"] = session_id

    # Stamp agent_name onto all events, overriding model name or OTEL fallbacks
    if agent_name:
        for event in batch:
            event.body["name"] = agent_name

    # Pre-compute shared metadata once
    from llogr.s3 import extract_input_hash
    input_hash = extract_input_hash(batch)

    if "s3" in backends:
        try:
            from llogr.s3 import save_batch_to_s3
            key = await save_batch_to_s3(batch, auth, settings, session_id=session_id, request_id=request_id, input_hash=input_hash)
            stored_to.append("s3")
            logger.info("stored_to_s3", **{"aws.s3.key": key})
        except Exception as exc:
            if is_quota_exceeded(exc):
                S3_QUOTA_EXCEEDED.labels(operation="ingest").inc()
                logger.warning("store_s3_quota_exceeded", error_code=s3_error_code(exc), event_count=len(batch))
                failed.append(S3_QUOTA_FAILURE)
            else:
                logger.exception("store_s3_failed")
                failed.append("s3")

    if "clickhouse" in backends and settings.clickhouse.url:
        try:
            from llogr.clickhouse import insert_events
            await insert_events(batch, auth, settings, input_hash=input_hash)
            stored_to.append("clickhouse")
        except Exception:
            logger.exception("store_clickhouse_failed")
            failed.append("clickhouse")

    if "clickstream" in backends and settings.clickstream:
        from llogr.clickstream import send_to_clickstream
        batch_agent_name = next((e.body.get("name", "") for e in batch if e.body.get("name")), "")
        targets = [cfg for cfg in settings.clickstream if not cfg.agents or batch_agent_name in cfg.agents]
        if targets:
            results = await asyncio.gather(
                *(send_to_clickstream(batch, auth, cfg, input_hash=input_hash) for cfg in targets),
                return_exceptions=True,
            )
            for cfg, result in zip(targets, results):
                if isinstance(result, Exception):
                    status = getattr(result, "status_code", None)
                    logger.error(
                        "store_clickstream_failed",
                        exc_info=result,
                        clickstream_target=cfg.name or cfg.api_url,
                        event_count=len(batch),
                        **({"http.response.status_code": status} if status else {}),
                    )
            if any(isinstance(r, Exception) for r in results):
                failed.append("clickstream")
            if any(not isinstance(r, Exception) for r in results):
                stored_to.append("clickstream")

    if "tempo" in backends and settings.tempo.endpoint:
        try:
            from llogr.tempo import send_to_tempo
            await send_to_tempo(batch, settings.tempo)
            stored_to.append("tempo")
        except Exception:
            logger.exception("store_tempo_failed")
            failed.append("tempo")

    for target in settings.features.forward:
        from llogr.forward import forward_batch
        asyncio.create_task(forward_batch(batch, auth, target))

    EVENTS_INGESTED.labels(project_id=auth.public_key).inc(len(batch))
    logger.info("ingest_complete", event_count=len(batch), stored_to=stored_to, failed_targets=failed)
    return failed
