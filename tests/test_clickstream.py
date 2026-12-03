"""Tests for llogr clickstream fan-out (send_to_clickstream)."""
from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from llogr.auth import AuthContext
from llogr.clickstream import ClickstreamRejected, send_to_clickstream
from llogr.config import ClickstreamConfig, FeaturesConfig, S3Config, Settings
from llogr.models import IngestionEvent

_EVENT = IngestionEvent(
    id="evt-1",
    timestamp="2026-05-19T10:00:00.000",
    type="generation-create",
    body={"model": "gpt-4o", "input": "hello"},
)

_AUTH = AuthContext(public_key="myorg/alice", secret_key="sk-secret")


@pytest.mark.asyncio
async def test_send_to_clickstream_posts_to_configured_endpoint(respx_mock):
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(
        return_value=httpx.Response(200)
    )
    await send_to_clickstream([_EVENT], _AUTH, cfg)
    assert route.called
    body = json.loads(route.calls[0].request.content)
    assert body["api_key"] == "key-1"
    assert body["events"][0]["event_type"] == "generation-create"


@pytest.mark.asyncio
async def test_fanout_sends_to_every_endpoint_independently(respx_mock):
    """Given multiple clickstream endpoints, each receives its own copy of the batch."""
    cfg_a = ClickstreamConfig(name="a", api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    cfg_b = ClickstreamConfig(name="b", api_url="https://cb2.example.com/2/httpapi", api_key="key-2")
    route_a = respx_mock.post("https://cb1.example.com/2/httpapi").mock(return_value=httpx.Response(200))
    route_b = respx_mock.post("https://cb2.example.com/2/httpapi").mock(return_value=httpx.Response(200))

    await asyncio.gather(
        send_to_clickstream([_EVENT], _AUTH, cfg_a),
        send_to_clickstream([_EVENT], _AUTH, cfg_b),
    )

    assert route_a.called
    assert route_b.called
    assert json.loads(route_a.calls[0].request.content)["api_key"] == "key-1"
    assert json.loads(route_b.calls[0].request.content)["api_key"] == "key-2"


@pytest.mark.asyncio
async def test_fanout_one_endpoint_failing_does_not_block_the_other(respx_mock):
    """asyncio.gather(..., return_exceptions=True) semantics used by processing.ingest."""
    cfg_ok = ClickstreamConfig(name="ok", api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    cfg_down = ClickstreamConfig(name="down", api_url="https://cb2.example.com/2/httpapi", api_key="key-2")
    respx_mock.post("https://cb1.example.com/2/httpapi").mock(return_value=httpx.Response(200))
    respx_mock.post("https://cb2.example.com/2/httpapi").mock(
        side_effect=[httpx.Response(500)] * 3  # exhausts all retries
    )

    results = await asyncio.gather(
        send_to_clickstream([_EVENT], _AUTH, cfg_ok),
        send_to_clickstream([_EVENT], _AUTH, cfg_down),
        return_exceptions=True,
    )

    assert results[0] is None
    assert isinstance(results[1], Exception)


@pytest.mark.asyncio
async def test_promotes_agent_name_model_and_session_id_to_top_level_fields(respx_mock):
    """app_name/language/session_id should be promoted to top-level Amplitude fields for filtering."""
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(return_value=httpx.Response(200))

    event = IngestionEvent(
        id="evt-2",
        timestamp="2026-05-19T10:00:00.000",
        type="generation-create",
        body={"model": "gpt-4o", "name": "research-assistant", "sessionId": "sess-123"},
    )
    await send_to_clickstream([event], _AUTH, cfg)

    sent = json.loads(route.calls[0].request.content)["events"][0]
    assert sent["app_name"] == "research-assistant"
    assert sent["language"] == "gpt-4o"
    # Amplitude's session_id is a long: a string id stays in event_properties only
    assert "session_id" not in sent
    assert sent["event_properties"]["sessionId"] == "sess-123"


@pytest.mark.asyncio
@pytest.mark.parametrize("session_id, expected", [(1764590400000, 1764590400000), ("1764590400000", 1764590400000)])
async def test_numeric_session_id_is_sent_as_integer(respx_mock, session_id, expected):
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(return_value=httpx.Response(200))

    event = IngestionEvent(id="evt-4", timestamp="2026-05-19T10:00:00.000", type="trace-create", body={"sessionId": session_id})
    await send_to_clickstream([event], _AUTH, cfg)

    assert json.loads(route.calls[0].request.content)["events"][0]["session_id"] == expected


@pytest.mark.asyncio
async def test_rejected_batch_is_not_retried_and_reason_is_kept(respx_mock):
    """A 4xx won't pass on a retry; the exception carries the reason without echoed values."""
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(
        return_value=httpx.Response(
            422,
            json={"detail": [{"loc": ["body", "events", 0, "session_id"], "msg": "Input should be a valid integer", "input": "secret prompt"}]},
        )
    )

    with pytest.raises(ClickstreamRejected) as exc_info:
        await send_to_clickstream([_EVENT], _AUTH, cfg)

    assert route.call_count == 1
    assert exc_info.value.status_code == 422
    assert "session_id" in str(exc_info.value)
    assert "Input should be a valid integer" in str(exc_info.value)
    assert "secret prompt" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_server_errors_are_retried(respx_mock, monkeypatch):
    async def no_sleep(_delay):
        return None

    monkeypatch.setattr("llogr.clickstream.asyncio.sleep", no_sleep)
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(
        side_effect=[httpx.Response(503), httpx.Response(200)]
    )

    await send_to_clickstream([_EVENT], _AUTH, cfg)

    assert route.call_count == 2


@pytest.mark.asyncio
async def test_top_level_fields_fall_back_when_body_lacks_them(respx_mock):
    """No agent name / model / session id in body -> app_name falls back to 'llogr', others fall back to empty."""
    cfg = ClickstreamConfig(api_url="https://cb1.example.com/2/httpapi", api_key="key-1")
    route = respx_mock.post("https://cb1.example.com/2/httpapi").mock(return_value=httpx.Response(200))

    event = IngestionEvent(id="evt-3", timestamp="2026-05-19T10:00:00.000", type="trace-create", body={})
    await send_to_clickstream([event], _AUTH, cfg)

    sent = json.loads(route.calls[0].request.content)["events"][0]
    assert sent["app_name"] == "llogr"
    assert sent["language"] == ""
    assert "session_id" not in sent


def _fake_settings(*clickstream_cfgs: ClickstreamConfig) -> Settings:
    return Settings(
        s3=S3Config(bucket="b", region="r", endpoint=None, access_key_id="a", secret_access_key="s"),
        clickstream=clickstream_cfgs,
        features=FeaturesConfig(store_backends=("clickstream",)),
    )


@pytest.mark.asyncio
async def test_ingest_only_forwards_to_endpoints_matching_agent_filter(monkeypatch):
    """Endpoints with `agents` set only receive batches from those agents; endpoints without a filter get everything."""
    from llogr import processing

    cfg_matching = ClickstreamConfig(name="matching", api_url="https://cb1.example.com/2/httpapi", agents=("research-assistant",))
    cfg_other = ClickstreamConfig(name="other", api_url="https://cb2.example.com/2/httpapi", agents=("support-bot",))
    cfg_unfiltered = ClickstreamConfig(name="unfiltered", api_url="https://cb3.example.com/2/httpapi")

    monkeypatch.setattr(processing, "get_settings", lambda: _fake_settings(cfg_matching, cfg_other, cfg_unfiltered))

    sent_to: list[str] = []

    async def fake_send(batch, auth, cfg, input_hash=""):
        sent_to.append(cfg.name)

    monkeypatch.setattr("llogr.clickstream.send_to_clickstream", fake_send)

    event = IngestionEvent(id="evt-1", timestamp="2026-05-19T10:00:00.000", type="trace-create", body={})
    failed = await processing.ingest([event], _AUTH, agent_name="research-assistant")

    assert failed == []
    assert set(sent_to) == {"matching", "unfiltered"}


@pytest.mark.asyncio
async def test_ingest_without_agent_name_only_reaches_unfiltered_endpoints(monkeypatch):
    from llogr import processing

    cfg_filtered = ClickstreamConfig(name="filtered", api_url="https://cb1.example.com/2/httpapi", agents=("research-assistant",))
    cfg_unfiltered = ClickstreamConfig(name="unfiltered", api_url="https://cb2.example.com/2/httpapi")

    monkeypatch.setattr(processing, "get_settings", lambda: _fake_settings(cfg_filtered, cfg_unfiltered))

    sent_to: list[str] = []

    async def fake_send(batch, auth, cfg, input_hash=""):
        sent_to.append(cfg.name)

    monkeypatch.setattr("llogr.clickstream.send_to_clickstream", fake_send)

    event = IngestionEvent(id="evt-1", timestamp="2026-05-19T10:00:00.000", type="trace-create", body={})
    failed = await processing.ingest([event], _AUTH)

    assert failed == []
    assert sent_to == ["unfiltered"]
