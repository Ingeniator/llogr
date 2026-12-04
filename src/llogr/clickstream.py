"""Clickstream client — sends events in Amplitude HTTP V2 API format (ingest only)."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime

import httpx
import structlog

from llogr.auth import AuthContext
from llogr.clickhouse import _extract_prompt_hash, _extract_provider
from llogr.config import ClickstreamConfig
from llogr.metrics import CLICKSTREAM_FORWARD_ERRORS, CLICKSTREAM_FORWARD_SECONDS
from llogr.models import IngestionEvent

logger = structlog.get_logger(__name__)


def _iso_to_epoch_ms(ts: str) -> int:
    """Convert ISO timestamp to epoch milliseconds."""
    try:
        return int(datetime.fromisoformat(ts).timestamp() * 1000)
    except (ValueError, TypeError):
        return int(datetime.now().timestamp() * 1000)


class ClickstreamRejected(Exception):
    """The clickstream endpoint answered with a non-2xx status."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}" if detail else f"HTTP {status_code}")
        self.status_code = status_code
        self.detail = detail


def _is_retryable(exc: Exception) -> bool:
    """Network errors, 5xx and 429 may pass on a retry; other 4xx won't."""
    if isinstance(exc, ClickstreamRejected):
        return exc.status_code >= 500 or exc.status_code == 429
    return True


_ERROR_BODY_LIMIT = 500
# Keys a validation error uses to echo the rejected value back: it may hold prompt text.
_ECHOED_VALUE_KEYS = {"input", "ctx", "value"}


def _strip_echoed_values(data):
    if isinstance(data, dict):
        return {k: _strip_echoed_values(v) for k, v in data.items() if k not in _ECHOED_VALUE_KEYS}
    if isinstance(data, list):
        return [_strip_echoed_values(v) for v in data]
    return data


def _error_detail(resp: httpx.Response) -> str:
    """Why the endpoint rejected the batch, without the rejected values themselves."""
    try:
        text = json.dumps(_strip_echoed_values(resp.json()), ensure_ascii=False)
    except ValueError:
        text = resp.text
    text = " ".join(text.split())
    return text[:_ERROR_BODY_LIMIT] + ("..." if len(text) > _ERROR_BODY_LIMIT else "")


def _amplitude_session_id(value) -> int | None:
    """Amplitude's session_id is a long (session start, epoch ms). Langfuse session ids are
    usually strings; those stay in event_properties.sessionId only."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def transform_to_amplitude(events: list[IngestionEvent], auth: AuthContext, input_hash: str = "") -> list[dict]:
    """Transform llogr events into Amplitude event format."""
    amplitude_events = []
    for event in events:
        amplitude_event = {
            "user_id": auth.public_key,
            "device_id": f"llogr-{auth.public_key}",
            "event_type": event.type,
            "time": _iso_to_epoch_ms(event.timestamp),
            "insert_id": event.id or str(uuid.uuid4()),
            "event_properties": {
                **event.body,
                # computed values not present anywhere in body
                "input_hash":  input_hash,
                "prompt_hash": _extract_prompt_hash(event.body),
            },
            "user_properties": {
                "project_id": auth.public_key,
            },
            "platform": "llogr",
            "app_version": "0.1.0",
            "app_name": event.body.get("name") or "llogr",
            "language": event.body.get("model") or _extract_provider(event.body) or "",
        }
        session_id = _amplitude_session_id(event.body.get("sessionId"))
        if session_id is not None:
            amplitude_event["session_id"] = session_id
        amplitude_events.append(amplitude_event)
    return amplitude_events


async def send_to_clickstream(
    events: list[IngestionEvent],
    auth: AuthContext,
    cfg: ClickstreamConfig,
    input_hash: str = "",
) -> None:
    """Send events to a single Clickstream/Amplitude-compatible endpoint using POST /2/httpapi."""
    amplitude_events = transform_to_amplitude(events, auth, input_hash=input_hash)

    payload = {
        "api_key": cfg.api_key,
        "events": amplitude_events,
        "options": {"min_id_length": 1},
    }

    max_retries = 3
    with CLICKSTREAM_FORWARD_SECONDS.time():
        for attempt in range(max_retries):
            try:
                verify = cfg.ca_bundle if cfg.ca_bundle else cfg.verify_ssl
                async with httpx.AsyncClient(verify=verify) as client:
                    resp = await client.post(
                        cfg.api_url,
                        json=payload,
                        headers={"Content-Type": "application/json"},
                        timeout=10,
                    )
                if resp.is_error:
                    raise ClickstreamRejected(resp.status_code, _error_detail(resp))
                break
            except Exception as exc:
                if attempt < max_retries - 1 and _is_retryable(exc):
                    delay = 0.5 * (2 ** attempt)
                    logger.warning(
                        "clickstream_forward_retry",
                        exc_info=True,
                        clickstream_target=cfg.name or cfg.api_url,
                        retry_attempt=attempt + 1,
                        retry_delay_s=delay,
                    )
                    await asyncio.sleep(delay)
                else:
                    CLICKSTREAM_FORWARD_ERRORS.inc()
                    raise

    logger.info("forwarded_to_clickstream", clickstream_target=cfg.name or cfg.api_url, event_count=len(amplitude_events))
