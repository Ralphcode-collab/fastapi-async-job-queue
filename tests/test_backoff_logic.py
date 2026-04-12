"""Backoff schedule tests — pure logic, no DB."""

from __future__ import annotations

import os
from datetime import datetime, timezone

os.environ.setdefault("DATABASE_URL", "postgresql://t:t@localhost/t")

from jobs.queue import calculate_next_retry_at


def _approx_seconds_from_now(dt) -> float:
    return (dt - datetime.now(timezone.utc)).total_seconds()


def test_first_attempt_uses_first_delay():
    schedule = [30, 300, 1800, 7200]
    next_at = calculate_next_retry_at(0, schedule=schedule)
    assert 28 < _approx_seconds_from_now(next_at) < 32


def test_third_attempt_uses_third_delay():
    schedule = [30, 300, 1800, 7200]
    next_at = calculate_next_retry_at(2, schedule=schedule)
    assert 1798 < _approx_seconds_from_now(next_at) < 1802


def test_attempt_beyond_schedule_uses_last_delay():
    schedule = [30, 300, 1800, 7200]
    next_at = calculate_next_retry_at(99, schedule=schedule)
    assert 7198 < _approx_seconds_from_now(next_at) < 7202


def test_empty_schedule_falls_back_to_60s():
    next_at = calculate_next_retry_at(0, schedule=[])
    assert 58 < _approx_seconds_from_now(next_at) < 62
