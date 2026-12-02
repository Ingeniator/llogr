from __future__ import annotations

import logging
import os
from importlib.metadata import PackageNotFoundError, version

import structlog
from logwarden.logging import DEFAULT_SILENCE_PATHS, ENVIRONMENTS, configure

SERVICE_NAME = "llogr"
SILENCED_PATHS = frozenset(DEFAULT_SILENCE_PATHS)


def _service_version() -> str:
    try:
        return version("llogr")
    except PackageNotFoundError:
        return "0.0.0"


def _environment() -> str:
    """DEPLOYMENT_ENVIRONMENT if it is a logwarden environment name, else "development"."""
    env = os.environ.get("DEPLOYMENT_ENVIRONMENT", "").strip().lower()
    return env if env in ENVIRONMENTS else "development"


def setup_logging(debug: bool = False, silence_probes: bool = True) -> structlog.stdlib.BoundLogger:
    """Configure structlog + stdlib logging via logwarden (standard-compliant JSON lines).

    Service name/version/environment come from OTEL_SERVICE_NAME, SERVICE_VERSION and
    DEPLOYMENT_ENVIRONMENT when set; otherwise "llogr", the installed package version and
    "development". debug=True switches to console output.
    """
    return configure(
        service_name=os.environ.get("OTEL_SERVICE_NAME") or SERVICE_NAME,
        service_version=os.environ.get("SERVICE_VERSION") or _service_version(),
        environment=_environment(),
        level=logging.DEBUG if debug else logging.INFO,
        json=not debug,
        silence_paths=SILENCED_PATHS if silence_probes else (),
    )
