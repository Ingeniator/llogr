"""Main application entrypoint.

Configures logging, creates FastAPI app, and starts the server.
"""

import os
import resource
import signal
import sys

from llogr.config import get_settings
from llogr.logging_config import setup_logging

settings = get_settings()
logger = setup_logging(debug=settings.server.debug, silence_probes=settings.server.silence_probes)

from llogr.main import app  # noqa: E402, F401


def _log_worker_info():
    """Log resource usage for the current worker process."""
    pid = os.getpid()
    ppid = os.getppid()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    rss_mb = usage.ru_maxrss / 1024  # macOS returns bytes, Linux returns KB
    if sys.platform == "linux":
        rss_mb = usage.ru_maxrss / 1024
    else:
        rss_mb = usage.ru_maxrss / (1024 * 1024)
    logger.info(
        "worker_started",
        rss_mb=round(rss_mb, 1),
        **{"process.pid": pid, "process.parent_pid": ppid},
    )


def _on_signal(sig, frame):
    """Log when a worker receives a termination signal."""
    sig_name = signal.Signals(sig).name
    logger.warning(
        "worker_signal_received",
        signal_name=sig_name,
        **{"process.pid": os.getpid(), "error.type": sig_name},
    )
    sys.exit(128 + sig)


# Register signal handlers so we see *why* a worker was killed
for _sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(_sig, _on_signal)

_log_worker_info()


if __name__ == "__main__":
    import uvicorn

    logger.info(
        "server_starting",
        worker_count=settings.server.workers,
        **{"server.address": settings.server.host, "server.port": settings.server.port, "process.pid": os.getpid()},
    )
    uvicorn.run(
        "entrypoint:app",
        workers=settings.server.workers,
        host=settings.server.host,
        port=settings.server.port,
        timeout_keep_alive=settings.server.timeout_keep_alive,
        timeout_worker_healthcheck=settings.server.timeout_worker_healthcheck,
        reload=settings.server.debug,
        log_level="debug" if settings.server.debug else "info",
        log_config=None,
    )
