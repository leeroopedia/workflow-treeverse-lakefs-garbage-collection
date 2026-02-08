"""Tests for cron expression matching."""

from datetime import datetime

from src.scheduler.cron_scheduler import cron_matches


def test_wildcard_matches_any():
    dt = datetime(2025, 3, 15, 10, 30)  # Saturday
    assert cron_matches("* * * * *", dt) is True


def test_exact_match():
    dt = datetime(2025, 3, 15, 2, 0)  # Saturday at 02:00
    assert cron_matches("0 2 * * *", dt) is True


def test_exact_no_match():
    dt = datetime(2025, 3, 15, 3, 0)
    assert cron_matches("0 2 * * *", dt) is False


def test_sunday_cron():
    dt = datetime(2025, 3, 16, 2, 0)  # Sunday
    assert cron_matches("0 2 * * 0", dt) is True


def test_non_sunday():
    dt = datetime(2025, 3, 15, 2, 0)  # Saturday
    assert cron_matches("0 2 * * 0", dt) is False
