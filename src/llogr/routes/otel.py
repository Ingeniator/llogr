"""OTLP/HTTP traces endpoint — accepts Langfuse v3 SDK spans and OTel
GenAI-semantic-convention spans (e.g. Google ADK)."""

from __future__ import annotations

import gzip
import json
import uuid
import zlib
from datetime import datetime, timezone

import structlog
from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import Response

from google.protobuf import json_format
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)

from llogr.auth import AuthContext, _sanitize_key, get_auth
from llogr.config import get_settings
from llogr.models import IngestionEvent
from llogr.processing import ingest

logger = structlog.get_logger(__name__)

router = APIRouter()

# Langfuse OTEL attribute keys
_LF = "langfuse.observation."
_LF_TRACE = "langfuse.trace."
# Set by the Langfuse SDK on root-level spans that were stitched onto a
# NonRecordingSpan to pin a specific trace_id — that placeholder parent is
# never itself exported, so its span_id must not be used as parentObservationId.
_LF_AS_ROOT = "langfuse.internal.as_root"

# OTel GenAI semantic-convention attribute keys (Google ADK and other
# GenAI-instrumented SDKs) — see https://opentelemetry.io/docs/specs/semconv/gen-ai/
_GENAI = "gen_ai."
_ADK = "gcp.vertex.agent."

# gen_ai.* / gcp.vertex.agent.* keys already promoted to a dedicated body
# field — excluded from body["metadata"] so they aren't duplicated.
#
# Keys are dotted (`gen_ai.operation.name`, `gen_ai.agent.name`,
# `gen_ai.tool.name`), matching the literal values of the GEN_AI_* constants
# in opentelemetry.semconv._incubating.attributes.gen_ai_attributes — which is
# what Google ADK's tracing.py actually imports and sets. An earlier version
# of this module used underscored keys (`gen_ai.operation_name` etc.), which
# never matched real ADK spans.
_GENAI_PROMOTED_KEYS = {
    _GENAI + "operation.name",
    _GENAI + "system",
    _GENAI + "request.model",
    _GENAI + "request.top_p",
    _GENAI + "request.max_tokens",
    _GENAI + "response.finish_reasons",
    _GENAI + "usage.input_tokens",
    _GENAI + "usage.output_tokens",
    _GENAI + "tool.name",
    _GENAI + "agent.name",
    _GENAI + "conversation.id",
    _ADK + "llm_request",
    _ADK + "llm_response",
    _ADK + "tool_call_args",
    _ADK + "tool_response",
    _ADK + "data",
    _ADK + "session_id",
    "user_id",
}


def _ts_ns_to_iso(ns: int) -> str:
    """Convert nanosecond timestamp to ISO-8601 string."""
    return datetime.fromtimestamp(ns / 1e9, tz=timezone.utc).isoformat()


def _flatten_scalar(v) -> str | None:
    if v.HasField("string_value"):
        return v.string_value
    if v.HasField("int_value"):
        return str(v.int_value)
    if v.HasField("double_value"):
        return str(v.double_value)
    if v.HasField("bool_value"):
        return str(v.bool_value)
    return None


def _flatten_attrs(attrs) -> dict[str, str]:
    """Flatten a protobuf KeyValue list into a plain dict. Array values (e.g.
    ADK's gen_ai.response.finish_reasons) are JSON-encoded."""
    out: dict[str, str] = {}
    for kv in attrs:
        key = kv.key
        v = kv.value
        if v.HasField("array_value"):
            items = [_flatten_scalar(item) for item in v.array_value.values]
            out[key] = json.dumps([i for i in items if i is not None])
            continue
        scalar = _flatten_scalar(v)
        if scalar is not None:
            out[key] = scalar
    return out


def _span_attrs(span) -> dict[str, str]:
    """Flatten a span's own attributes (not the resource's) into a plain dict."""
    return _flatten_attrs(span.attributes)


def _try_json(val: str | None):
    """Try to parse a JSON string, return as-is if not JSON."""
    if val is None:
        return None
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return val


def _collect_metadata(attrs: dict[str, str], prefix: str) -> dict | None:
    """Collect dotted metadata keys into a dict."""
    meta = {}
    full = prefix + "metadata"
    for k, v in attrs.items():
        if k == full:
            return _try_json(v)
        if k.startswith(full + "."):
            meta[k[len(full) + 1:]] = _try_json(v)
    return meta or None


def _is_genai_dialect(attrs: dict[str, str]) -> bool:
    """True if a span carries OTel GenAI semantic-convention attributes (e.g. Google ADK).

    `gen_ai.system` is the more reliable of the two signals: ADK's own
    `call_llm` span never sets `gen_ai.operation.name` at all (only its
    `invoke_agent` / `execute_tool` spans do), but every ADK-instrumented span
    sets `gen_ai.system`.
    """
    return (_GENAI + "operation.name") in attrs or (_GENAI + "system") in attrs


def _span_to_event(span, attrs: dict[str, str], service_name: str | None = None) -> IngestionEvent:
    """Convert a single OTLP span to an IngestionEvent, dispatching on attribute dialect.

    `service_name` is the resource-level `service.name` attribute (set once per
    exporter, e.g. via `OTEL_SERVICE_NAME`) — it's a process-wide identity (e.g.
    the proxy service itself), not a per-request one. When a per-span
    `agent_name` was already resolved into `metadata.agent_name` (the Langfuse
    dialect path — see langfuse_tracing.py's `metadata["agent_name"]`), that
    more specific signal wins; `service_name` only fills in as a fallback when
    no agent_name is known.
    """
    if _is_genai_dialect(attrs):
        event = _span_to_event_genai(span, attrs)
    else:
        event = _span_to_event_langfuse(span, attrs)
    has_agent_name = bool((event.body.get("metadata") or {}).get("agent_name"))
    if service_name and not has_agent_name:
        event.body["name"] = service_name
    return event


def _span_to_event_langfuse(span, attrs: dict[str, str]) -> IngestionEvent:
    """Convert a single OTLP span with Langfuse attributes to an IngestionEvent."""
    obs_type = attrs.get(_LF + "type", "span")
    span_id = span.span_id.hex() if span.span_id else uuid.uuid4().hex
    trace_id = span.trace_id.hex() if span.trace_id else uuid.uuid4().hex
    timestamp = _ts_ns_to_iso(span.start_time_unix_nano) if span.start_time_unix_nano else datetime.now(timezone.utc).isoformat()

    body: dict = {
        "id": span_id,
        "traceId": trace_id,
        "name": span.name or "unknown",
        "startTime": timestamp,
    }

    if span.end_time_unix_nano:
        body["endTime"] = _ts_ns_to_iso(span.end_time_unix_nano)

    # Map Langfuse-specific attributes
    body["input"] = _try_json(attrs.get(_LF + "input"))
    body["output"] = _try_json(attrs.get(_LF + "output"))
    body["metadata"] = _collect_metadata(attrs, _LF)

    # Agent name travels as span metadata (not a per-request ingestion header,
    # since the OTLP exporter batches spans from many requests through one
    # shared, cached client — a header couldn't be attributed to the right
    # span). Mirrors the GenAI dialect's tool_name/agent_name → name mapping.
    agent_name = (body["metadata"] or {}).get("agent_name") if body["metadata"] else None
    if agent_name:
        body["name"] = agent_name

    if obs_type in ("generation", "generation-create"):
        body["model"] = attrs.get(_LF + "model.name")
        body["usage"] = _try_json(attrs.get(_LF + "usage_details"))
        body["costDetails"] = _try_json(attrs.get(_LF + "cost_details"))
        body["modelParameters"] = _try_json(attrs.get(_LF + "model.parameters"))
        body["promptName"] = attrs.get(_LF + "prompt.name")
        body["promptVersion"] = attrs.get(_LF + "prompt.version")
        event_type = "generation-create"
    else:
        event_type = "span-create"

    # Trace-level attributes (if present)
    trace_input = _try_json(attrs.get(_LF_TRACE + "input"))
    trace_output = _try_json(attrs.get(_LF_TRACE + "output"))
    if trace_input is not None:
        body.setdefault("input", trace_input)
    if trace_output is not None:
        body.setdefault("output", trace_output)
    body["tags"] = _try_json(attrs.get(_LF_TRACE + "tags"))

    body["userId"] = attrs.get("user.id")
    body["sessionId"] = attrs.get("session.id")
    body["level"] = attrs.get(_LF + "level")
    body["statusMessage"] = attrs.get(_LF + "status_message")
    body["version"] = attrs.get("langfuse.version")

    # parent span — skip it for spans explicitly marked as trace roots, whose
    # parent_span_id points at a NonRecordingSpan placeholder that never arrives.
    is_root = attrs.get(_LF_AS_ROOT) == "True"
    if not is_root and span.parent_span_id and span.parent_span_id != b"":
        body["parentObservationId"] = span.parent_span_id.hex()

    # Strip None values
    body = {k: v for k, v in body.items() if v is not None}

    return IngestionEvent(
        id=span_id,
        type=event_type,
        timestamp=timestamp,
        body=body,
    )


def _collect_genai_metadata(attrs: dict[str, str]) -> dict | None:
    """Collect gen_ai.*/gcp.vertex.agent.* attributes not already promoted to a body field."""
    meta = {}
    for k, v in attrs.items():
        if k in _GENAI_PROMOTED_KEYS:
            continue
        if k.startswith(_GENAI) or k.startswith(_ADK):
            meta[k] = _try_json(v)
    system = attrs.get(_GENAI + "system")
    if system:
        meta["provider"] = system
    return meta or None


def _span_to_event_genai(span, attrs: dict[str, str]) -> IngestionEvent:
    """Convert a single OTLP span with OTel GenAI attributes (e.g. Google ADK) to an IngestionEvent."""
    operation = attrs.get(_GENAI + "operation.name", "")
    span_id = span.span_id.hex() if span.span_id else uuid.uuid4().hex
    trace_id = span.trace_id.hex() if span.trace_id else uuid.uuid4().hex
    timestamp = _ts_ns_to_iso(span.start_time_unix_nano) if span.start_time_unix_nano else datetime.now(timezone.utc).isoformat()

    name = (
        attrs.get(_GENAI + "tool.name")
        or attrs.get(_GENAI + "agent.name")
        or span.name
        or "unknown"
    )

    body: dict = {
        "id": span_id,
        "traceId": trace_id,
        "name": name,
        "startTime": timestamp,
    }

    if span.end_time_unix_nano:
        body["endTime"] = _ts_ns_to_iso(span.end_time_unix_nano)

    # ADK carries the actual LLM/tool payloads under gcp.vertex.agent.*
    body["input"] = _try_json(
        attrs.get(_ADK + "llm_request")
        or attrs.get(_ADK + "tool_call_args")
        or attrs.get(_ADK + "data")
    )
    body["output"] = _try_json(
        attrs.get(_ADK + "llm_response")
        or attrs.get(_ADK + "tool_response")
    )
    body["metadata"] = _collect_genai_metadata(attrs)

    # ADK's own `call_llm` span never sets `gen_ai.operation.name` at all —
    # `gen_ai.request.model` is the reliable signal that this is a generation
    # span there. Other GenAI-instrumented SDKs (e.g. direct Gemini API
    # clients) do set `operation.name == "generate_content"`, so both are
    # checked.
    is_generation = operation == "generate_content" or (_GENAI + "request.model") in attrs
    if is_generation:
        event_type = "generation-create"
        body["model"] = attrs.get(_GENAI + "request.model")

        input_tokens = attrs.get(_GENAI + "usage.input_tokens")
        output_tokens = attrs.get(_GENAI + "usage.output_tokens")
        if input_tokens is not None or output_tokens is not None:
            inp = int(float(input_tokens)) if input_tokens is not None else 0
            out = int(float(output_tokens)) if output_tokens is not None else 0
            body["usage"] = {"input": inp, "output": out, "total": inp + out}

        params: dict = {}
        top_p = attrs.get(_GENAI + "request.top_p")
        max_tokens = attrs.get(_GENAI + "request.max_tokens")
        if top_p is not None:
            params["top_p"] = float(top_p)
        if max_tokens is not None:
            params["max_tokens"] = int(float(max_tokens))
        if params:
            body["modelParameters"] = params

        finish_reasons = _try_json(attrs.get(_GENAI + "response.finish_reasons"))
        if isinstance(finish_reasons, list) and finish_reasons:
            body["finishReason"] = str(finish_reasons[0])
    else:
        event_type = "span-create"

    # `gcp.vertex.agent.session_id` is set on ADK's call_llm/tool spans;
    # `gen_ai.conversation.id` is set on its invoke_agent span, which carries
    # no gcp.vertex.agent.* attributes at all.
    body["sessionId"] = attrs.get(_ADK + "session_id") or attrs.get(_GENAI + "conversation.id")
    body["userId"] = attrs.get("user_id")

    # parent span
    if span.parent_span_id and span.parent_span_id != b"":
        body["parentObservationId"] = span.parent_span_id.hex()

    # Strip None values
    body = {k: v for k, v in body.items() if v is not None}

    return IngestionEvent(
        id=span_id,
        type=event_type,
        timestamp=timestamp,
        body=body,
    )


# Span attributes naming the group a span belongs to, as set by a trusted
# ingester (yallmp records group_id in observation metadata).
_GROUP_ID_ATTRS = (
    _LF + "metadata.group_id",
    _LF_TRACE + "metadata.group_id",
)


def _span_group_id(attrs: dict[str, str]) -> str:
    for key in _GROUP_ID_ATTRS:
        value = _try_json(attrs.get(key))
        if isinstance(value, str) and (clean := _sanitize_key(value)):
            return clean
    return ""


def _is_trusted_ingester(request: Request, auth: AuthContext) -> bool:
    """Basic-auth callers whose key is listed in features.trusted_ingesters.

    Requests carrying X-Group-ID come through the gateway on behalf of one
    user and are never treated as multi-group.
    """
    if request.headers.get("x-group-id"):
        return False
    return auth.public_key in get_settings().features.trusted_ingesters


_GZIP_MAGIC = b"\x1f\x8b"


class _BadOtlpRequest(Exception):
    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = status
        self.reason = reason


def _decode_otlp_request(raw: bytes, content_type: str, content_encoding: str) -> tuple[ExportTraceServiceRequest, bool]:
    """Parse an OTLP/HTTP trace export body. Returns (request, is_json).

    OTLP/HTTP allows protobuf or JSON bodies, optionally gzip-compressed
    (the OTel Collector's otlphttp exporter compresses by default).
    """
    encoding = content_encoding.strip().lower()
    try:
        if encoding == "gzip":
            raw = gzip.decompress(raw)
        elif encoding == "deflate":
            raw = zlib.decompress(raw)
        elif encoding not in ("", "identity"):
            raise _BadOtlpRequest(415, f"unsupported content-encoding: {encoding}")
        elif raw[:2] == _GZIP_MAGIC:
            # gzip body sent without a Content-Encoding header
            raw = gzip.decompress(raw)
    except (OSError, EOFError, zlib.error) as exc:
        raise _BadOtlpRequest(400, f"cannot decompress body ({encoding or 'gzip magic'}): {exc}") from exc

    req = ExportTraceServiceRequest()
    is_json = content_type.split(";", 1)[0].strip().lower() == "application/json"
    try:
        if is_json:
            json_format.Parse(raw, req, ignore_unknown_fields=True)
        else:
            req.ParseFromString(raw)
    except (DecodeError, json_format.ParseError, UnicodeDecodeError) as exc:
        raise _BadOtlpRequest(400, f"cannot parse OTLP {'json' if is_json else 'protobuf'} body: {exc}") from exc
    return req, is_json


@router.post("/api/public/otel/v1/traces")
async def otel_ingest(
    request: Request,
    auth: AuthContext = Depends(get_auth),
    x_session_id: str = Header(default="none"),
    x_agent_name: str = Header(default=""),
) -> Response:
    raw = await request.body()
    content_type = request.headers.get("content-type", "")
    content_encoding = request.headers.get("content-encoding", "")
    try:
        req, is_json = _decode_otlp_request(raw, content_type, content_encoding)
    except _BadOtlpRequest as exc:
        # 400/415 are non-retryable in OTLP/HTTP, so a bad payload isn't resent forever.
        logger.warning(
            "otel_ingest_bad_request",
            reason=exc.reason,
            content_type=content_type,
            content_encoding=content_encoding,
            body_bytes=len(raw),
            body_head=raw[:4].hex(),
            user_agent=request.headers.get("user-agent", ""),
        )
        return Response(content=exc.reason, status_code=exc.status, media_type="text/plain")

    route_by_group = _is_trusted_ingester(request, auth)
    # Store key -> events. A trusted ingester sends one batch for many groups,
    # so each span goes under its own group_id (or the caller's key if absent).
    batches: dict[str, list[IngestionEvent]] = {}
    for resource_spans in req.resource_spans:
        resource_attrs = _flatten_attrs(resource_spans.resource.attributes)
        service_name = resource_attrs.get("service.name")
        for scope_spans in resource_spans.scope_spans:
            for span in scope_spans.spans:
                attrs = _span_attrs(span)
                key = (route_by_group and _span_group_id(attrs)) or auth.public_key
                batches.setdefault(key, []).append(_span_to_event(span, attrs, service_name))

    for key, events in batches.items():
        group_auth = auth if key == auth.public_key else AuthContext(public_key=key, secret_key=key)
        await ingest(events, group_auth, session_id=x_session_id, agent_name=x_agent_name)

    logger.info("otel_ingest", span_count=sum(map(len, batches.values())), group_count=len(batches))

    resp = ExportTraceServiceResponse()
    if is_json:
        return Response(content=json_format.MessageToJson(resp), media_type="application/json")
    return Response(
        content=resp.SerializeToString(),
        media_type="application/x-protobuf",
    )
