import base64
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from llogr.logging_config import setup_logging
from llogr.main import app

# Same logging setup as entrypoint.py, so test logs match production (and logwarden can capture them).
setup_logging()


@pytest.fixture
def client() -> TestClient:
    with patch("llogr.routes.ingestion.ingest", new_callable=AsyncMock, return_value=[]):
        yield TestClient(app)


@pytest.fixture
def auth_headers() -> dict[str, str]:
    creds = base64.b64encode(b"pk-test:sk-test").decode()
    return {"Authorization": f"Basic {creds}"}
