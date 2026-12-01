import base64

from fastapi.testclient import TestClient


def _make_event(id: str = "evt-1", type: str = "trace-create", body: dict | None = None) -> dict:
    return {
        "id": id,
        "timestamp": "2026-01-01T00:00:00Z",
        "type": type,
        "body": body or {"name": "test"},
    }


def test_ingest_single_event(client: TestClient, auth_headers: dict[str, str]) -> None:
    resp = client.post(
        "/api/public/ingestion",
        json={"batch": [_make_event()]},
        headers=auth_headers,
    )
    assert resp.status_code == 207
    data = resp.json()
    assert len(data["successes"]) == 1
    assert data["successes"][0]["id"] == "evt-1"
    assert data["successes"][0]["status"] == 201
    assert data["errors"] == []


def test_ingest_multiple_events(client: TestClient, auth_headers: dict[str, str]) -> None:
    events = [_make_event(id=f"evt-{i}", type=t) for i, t in enumerate([
        "trace-create", "span-create", "generation-create", "score-create",
    ])]
    resp = client.post(
        "/api/public/ingestion",
        json={"batch": events},
        headers=auth_headers,
    )
    assert resp.status_code == 207
    data = resp.json()
    assert len(data["successes"]) == 4
    assert {s["id"] for s in data["successes"]} == {"evt-0", "evt-1", "evt-2", "evt-3"}


def test_ingest_with_metadata(client: TestClient, auth_headers: dict[str, str]) -> None:
    resp = client.post(
        "/api/public/ingestion",
        json={"batch": [_make_event()], "metadata": {"sdk_version": "1.0"}},
        headers=auth_headers,
    )
    assert resp.status_code == 207


def test_ingest_empty_batch(client: TestClient, auth_headers: dict[str, str]) -> None:
    resp = client.post(
        "/api/public/ingestion",
        json={"batch": []},
        headers=auth_headers,
    )
    assert resp.status_code == 207
    assert resp.json()["successes"] == []


def test_ingest_invalid_event_type(client: TestClient, auth_headers: dict[str, str]) -> None:
    resp = client.post(
        "/api/public/ingestion",
        json={"batch": [_make_event(type="invalid-type")]},
        headers=auth_headers,
    )
    assert resp.status_code == 422


def test_ingest_s3_quota_exceeded_returns_507(auth_headers: dict[str, str]) -> None:
    from unittest.mock import AsyncMock, patch

    from fastapi.testclient import TestClient

    from llogr.main import app
    from llogr.s3_errors import S3_QUOTA_FAILURE

    with patch("llogr.routes.ingestion.ingest", new_callable=AsyncMock, return_value=[S3_QUOTA_FAILURE]):
        resp = TestClient(app).post(
            "/api/public/ingestion", json={"batch": [_make_event()]}, headers=auth_headers
        )
    assert resp.status_code == 507
    err = resp.json()["errors"][0]
    assert err["status"] == 507
    assert "quota" in err["message"]


def test_ingest_other_failure_still_500(auth_headers: dict[str, str]) -> None:
    from unittest.mock import AsyncMock, patch

    from fastapi.testclient import TestClient

    from llogr.main import app

    with patch("llogr.routes.ingestion.ingest", new_callable=AsyncMock, return_value=["clickhouse"]):
        resp = TestClient(app).post(
            "/api/public/ingestion", json={"batch": [_make_event()]}, headers=auth_headers
        )
    assert resp.status_code == 500


async def test_ingest_classifies_quota_error_without_traceback() -> None:
    from unittest.mock import AsyncMock, patch

    from botocore.exceptions import ClientError

    from llogr.auth import AuthContext
    from llogr.config import S3Config, Settings
    from llogr.models import IngestionEvent
    from llogr.processing import ingest
    from llogr.s3_errors import S3_QUOTA_FAILURE

    quota = ClientError({"Error": {"Code": "QuotaExceeded", "Message": "Unknown"}}, "PutObject")
    import dataclasses

    base = Settings(s3=S3Config(bucket="b", region="r", endpoint="", access_key_id="", secret_access_key=""))
    settings = dataclasses.replace(base, features=dataclasses.replace(base.features, store_backends=["s3"]))
    with patch("llogr.processing.get_settings", return_value=settings), \
         patch("llogr.s3.save_batch_to_s3", new_callable=AsyncMock, side_effect=quota), \
         patch("llogr.processing.logger") as log:
        failed = await ingest([IngestionEvent(**_make_event())], AuthContext(public_key="pk", secret_key="sk"))
    assert failed == [S3_QUOTA_FAILURE]
    log.warning.assert_called_once()
    log.exception.assert_not_called()
