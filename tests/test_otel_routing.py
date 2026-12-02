"""A trusted ingester (e.g. yallmp) sends one OTEL batch for many groups;
llogr stores each span under its metadata.group_id."""

import base64
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans

from llogr.config import get_settings
from llogr.main import app
from tests.test_otel import _make_span

_TRUSTED = "lf-pk-service"


def _basic(pk: str) -> dict[str, str]:
    return {"Authorization": "Basic " + base64.b64encode(f"{pk}:sk".encode()).decode()}


def _export(*group_ids: str | None) -> bytes:
    spans = [
        _make_span(
            f"s{i}",
            {
                "langfuse.observation.type": "generation",
                **({"langfuse.observation.metadata.group_id": g} if g else {}),
            },
            span_id=bytes([i + 1]) * 8,
        )
        for i, g in enumerate(group_ids)
    ]
    req = ExportTraceServiceRequest(
        resource_spans=[ResourceSpans(scope_spans=[ScopeSpans(spans=spans)])]
    )
    return req.SerializeToString()


@pytest.fixture
def ingest_mock():
    settings = get_settings()
    trusted = replace(settings, features=replace(settings.features, trusted_ingesters=(_TRUSTED,)))
    with patch("llogr.routes.otel.ingest", new_callable=AsyncMock, return_value=[]) as ingest, \
         patch("llogr.routes.otel.get_settings", return_value=trusted):
        yield ingest


def _stored(ingest) -> dict[str, int]:
    """Store key -> number of events ingested under it."""
    return {call.args[1].public_key: len(call.args[0]) for call in ingest.call_args_list}


def _post(body: bytes, headers: dict[str, str]):
    return TestClient(app).post(
        "/api/public/otel/v1/traces",
        content=body,
        headers={**headers, "Content-Type": "application/x-protobuf"},
    )


def test_trusted_ingester_batch_is_split_by_span_group(ingest_mock) -> None:
    resp = _post(_export("acme/alice", "acme/bob", "acme/alice", None), _basic(_TRUSTED))

    assert resp.status_code == 200
    # a span without group_id stays under the caller's key
    assert _stored(ingest_mock) == {"acme/alice": 2, "acme/bob": 1, _TRUSTED: 1}


def test_group_id_from_span_is_sanitized(ingest_mock) -> None:
    _post(_export("../acme//alice"), _basic(_TRUSTED))
    assert _stored(ingest_mock) == {"acme/alice": 1}


def test_untrusted_caller_cannot_route_by_span_group(ingest_mock) -> None:
    _post(_export("acme/alice", "acme/bob"), _basic("pk-other"))
    assert _stored(ingest_mock) == {"pk-other": 2}


def test_gateway_request_with_group_header_is_not_routed(ingest_mock) -> None:
    _post(_export("acme/bob"), {**_basic(_TRUSTED), "X-Group-ID": "acme/alice"})
    assert _stored(ingest_mock) == {"acme/alice": 1}


def test_trusted_ingesters_from_env(monkeypatch, tmp_path) -> None:
    from llogr.config import load_config

    cfg = tmp_path / "config.yaml"
    cfg.write_text("s3:\n  bucket: b\n  region: r\n  endpoint: null\n  access_key_id: a\n  secret_access_key: s\n")
    monkeypatch.setenv("LLOGR_TRUSTED_INGESTERS", " pk-a , pk-b ,")
    assert load_config(cfg).features.trusted_ingesters == ("pk-a", "pk-b")
