"""DeliveryLog: idempotent record + filter_pending + stats."""

from __future__ import annotations

import os
import tempfile

import pytest

from broadcast.delivery_log import DeliveryLog


@pytest.fixture
def log(tmp_path):
    return DeliveryLog(tmp_path / "test.sqlite")


def test_record_then_already_attempted(log):
    assert log.already_attempted("b1", 100) is False
    log.record("b1", 100, "sent")
    assert log.already_attempted("b1", 100) is True


def test_record_is_idempotent(log):
    log.record("b1", 100, "sent")
    log.record("b1", 100, "failed")  # should be ignored
    stats = log.stats("b1")
    assert stats == {"sent": 1}


def test_different_broadcasts_are_independent(log):
    log.record("b1", 100, "sent")
    assert log.already_attempted("b2", 100) is False


def test_filter_pending_excludes_already_done(log):
    log.record("b1", 100, "sent")
    log.record("b1", 200, "forbidden")
    pending = log.filter_pending("b1", [100, 200, 300, 400])
    assert sorted(pending) == [300, 400]


def test_filter_pending_empty_input(log):
    assert log.filter_pending("b1", []) == []


def test_stats_groups_by_status(log):
    log.record("b1", 1, "sent")
    log.record("b1", 2, "sent")
    log.record("b1", 3, "forbidden")
    log.record("b1", 4, "failed")
    log.record("b1", 5, "failed")
    log.record("b1", 6, "failed")
    assert log.stats("b1") == {"sent": 2, "forbidden": 1, "failed": 3}
