"""The migrate-native planner: mapping, refusals and idempotency (no Hermes needed)."""
from __future__ import annotations

import importlib
import sys
from datetime import datetime, timedelta, timezone

import pytest


@pytest.fixture
def native_migrate(temp_hermes_home):
    sys.modules.pop("native_migrate", None)
    return importlib.import_module("native_migrate")


# ── migration planner ─────────────────────────────────────────────────────────


def _src(**kw):
    base = {"id": "s1", "name": "job", "prompt": "p", "enabled": True,
            "schedule": {"kind": "interval", "interval_s": 600}}
    base.update(kw)
    return base


@pytest.mark.parametrize("schedule, reason", [
    ({"kind": "interval", "interval_s": 90}, "whole number of minutes"),
    ({"kind": "interval"}, "no interval_s"),
    ({"kind": "cron"}, "no expr"),
    ({"kind": "once", "run_at": "2020-01-01T00:00:00+00:00"}, "has passed"),
    ({"kind": "once", "run_at": "soon"}, "no valid run_at"),
    ({"kind": "weekly"}, "unknown schedule kind"),
    ("0 1 * * *", "not a mapping"),
])
def test_plan_refuses_schedules_the_native_store_cannot_hold(native_migrate, schedule, reason):
    (item,) = native_migrate.plan([_src(schedule=schedule)], [], tz_name="UTC")
    assert item.action == "refuse" and reason in item.reason


def test_plan_maps_fields_and_lists_what_it_drops(native_migrate):
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    items = native_migrate.plan([
        _src(id="a", name="cron", schedule={"kind": "cron", "expr": "0 2 * * *"}, env={"A": "1"},
             timeout=60, skills=["s"], last_run_at="x", after=["once"]),
        _src(id="b", name="once", schedule={"kind": "once", "run_at": future}, no_agent=True,
             script="x.sh", model_concurrency=3),
    ], [], tz_name="America/New_York")
    cron_item, once_item = items
    assert cron_item.action == "create"
    assert cron_item.create_kwargs["timezone"] == "America/New_York"
    assert cron_item.create_kwargs["skills"] == ["s"] and cron_item.create_kwargs["paused"] is True
    assert cron_item.namespace == {"source_id": "a", "after": ["once"], "model_concurrency": 1}
    assert cron_item.not_carried == ["env", "timeout"]
    assert "timezone" not in once_item.create_kwargs
    assert once_item.namespace == {"source_id": "b"}  # no_agent: no model slot


def test_plan_refuses_context_from_and_nameless_jobs(native_migrate):
    items = native_migrate.plan([_src(context_from=["x"]), _src(id="n", name="")], [], tz_name="UTC")
    assert [i.action for i in items] == ["refuse", "refuse"]
    assert "context_from" in items[0].reason and "no name" in items[1].reason


def test_plan_recognizes_imported_and_interrupted_jobs(native_migrate):
    done = {"id": "n1", "name": "renamed", "cron_plus": {"source_id": "s1"}}
    half = {"id": "n2", "name": "job2", "paused_reason": native_migrate.IMPORT_PAUSE_REASON}
    half_by_id = {"id": "n3", "name": "job3", "cron_plus": {"source_id": "s3"},
                  "paused_reason": native_migrate.IMPORT_PAUSE_REASON}
    items = native_migrate.plan(
        [_src(), _src(id="s2", name="job2"), _src(id="s3", name="job3")],
        [done, half, half_by_id], tz_name="UTC")
    assert [(i.action, i.native_id) for i in items] == [
        ("exists", "n1"), ("finish", "n2"), ("finish", "n3")]


def test_plan_refuses_names_used_twice_by_native_jobs(native_migrate):
    natives = [{"id": "x", "name": "job"}, {"id": "y", "name": "job"}]
    (item,) = native_migrate.plan([_src()], natives, tz_name="UTC")
    assert item.action == "refuse" and "2 native jobs" in item.reason


def test_scheduling_timezone_name(native_migrate, monkeypatch):
    monkeypatch.delenv("CRON_TZ", raising=False)
    monkeypatch.delenv("TZ", raising=False)
    assert native_migrate.scheduling_timezone_name() == "UTC"
    monkeypatch.setenv("CRON_TZ", "Europe/Berlin")
    assert native_migrate.scheduling_timezone_name() == "Europe/Berlin"
