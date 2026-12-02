"""ClickHouse insert: credentials stay out of the URL, and errors log ClickHouse's reason."""

from types import SimpleNamespace

import httpx
import pytest
from structlog.testing import capture_logs

import llogr.clickhouse as ch
from llogr.auth import AuthContext
from llogr.config import ClickHouseConfig
from llogr.models import IngestionEvent

_CFG = ClickHouseConfig(url="http://ch:8123", database="db", table="t", user="u", password="s3cret")


def _settings():
    return SimpleNamespace(clickhouse=_CFG)


def _event() -> IngestionEvent:
    return IngestionEvent(id="e1", timestamp="2026-12-02T10:00:00Z", type="trace-create", body={"name": "x"})


@pytest.fixture
def requests(monkeypatch):
    seen: list[httpx.Request] = []
    state = {"status": 200, "body": ""}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(state["status"], text=state["body"])

    real = ch._ch_client
    monkeypatch.setattr(
        ch, "_ch_client",
        lambda cfg, **kw: httpx.AsyncClient(headers=real(cfg).headers, transport=httpx.MockTransport(handler), **kw),
    )
    monkeypatch.setattr(ch.asyncio, "sleep", _no_sleep)
    return seen, state


async def _no_sleep(_):
    return None


async def test_credentials_in_headers_not_url(requests):
    seen, _ = requests
    await ch.insert_events([_event()], AuthContext("pk", "sk"), _settings())
    assert len(seen) == 1
    req = seen[0]
    assert "s3cret" not in str(req.url)
    assert "password" not in req.url.params
    assert req.headers["X-ClickHouse-User"] == "u"
    assert req.headers["X-ClickHouse-Key"] == "s3cret"


async def test_error_logs_clickhouse_body_without_password(requests):
    seen, state = requests
    state["status"] = 500
    state["body"] = "Code: 27. DB::Exception: Cannot parse input"
    with capture_logs() as logs:
        await ch.insert_events([_event()], AuthContext("pk", "sk"), _settings())
    assert len(seen) == 3
    failed = [l for l in logs if l["event"] == "clickhouse_insert_failed"]
    assert failed and failed[0]["clickhouse.error"].startswith("Code: 27.")
    assert failed[0]["http.response.status_code"] == 500
    assert "s3cret" not in repr(logs)


def test_every_inserted_column_has_a_migration():
    """A column only in CREATE TABLE never reaches tables created before it was added."""
    import re

    inserted = set(re.findall(r'^\s+"(\w+)":', _insert_source(), re.M))
    base = {"event_id", "event_type", "timestamp", "project_id", "model", "name", "trace_id", "session_id", "body"}
    migrated = {name for name, _ in ch._COLUMN_MIGRATIONS}
    assert inserted - base - migrated == set()


def _insert_source() -> str:
    import inspect

    return inspect.getsource(ch.insert_events)
