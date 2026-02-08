"""
Simple cron-like scheduler for periodic GC runs.

For production use, consider Apache Airflow, AWS Step Functions,
or a Kubernetes CronJob instead.
"""

import logging
import signal
import time
from datetime import datetime
from typing import Callable

logger = logging.getLogger(__name__)


def _matches_field(value: int, field: str) -> bool:
    """Check if a cron field matches a given value.

    Supports ``*`` (any), exact integers, and comma-separated lists.
    """
    if field == "*":
        return True
    for part in field.split(","):
        if part.strip().isdigit() and int(part.strip()) == value:
            return True
    return False


def cron_matches(cron_expr: str, dt: datetime) -> bool:
    """Check whether a datetime matches a cron expression.

    Args:
        cron_expr: Standard 5-field cron (minute hour day month weekday).
        dt: Datetime to test.

    Returns:
        True if the expression matches.
    """
    fields = cron_expr.strip().split()
    if len(fields) != 5:
        raise ValueError(f"Expected 5 cron fields, got {len(fields)}: {cron_expr!r}")

    minute, hour, day, month, weekday = fields
    return (
        _matches_field(dt.minute, minute)
        and _matches_field(dt.hour, hour)
        and _matches_field(dt.day, day)
        and _matches_field(dt.month, month)
        and _matches_field(dt.isoweekday() % 7, weekday)  # 0=Sun
    )


class CronScheduler:
    """Runs a callback on a cron schedule.

    This is intentionally minimal. For anything more than a simple
    single-repo setup, use a proper workflow orchestrator.
    """

    def __init__(self, cron_expr: str, callback: Callable[[], None]) -> None:
        self.cron_expr = cron_expr
        self.callback = callback
        self._running = False

    def start(self) -> None:
        """Start the scheduler loop (blocks until interrupted)."""
        self._running = True

        def _stop(signum: int, frame: object) -> None:
            logger.info("Received signal %d, stopping scheduler", signum)
            self._running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        logger.info("Scheduler started with cron: %s", self.cron_expr)
        last_run_minute: int | None = None

        while self._running:
            now = datetime.utcnow()
            current_minute = now.hour * 60 + now.minute

            if cron_matches(self.cron_expr, now) and current_minute != last_run_minute:
                logger.info("Cron matched at %s — triggering GC run", now.isoformat())
                try:
                    self.callback()
                except Exception:
                    logger.exception("GC run failed")
                last_run_minute = current_minute

            time.sleep(30)  # check every 30 seconds
