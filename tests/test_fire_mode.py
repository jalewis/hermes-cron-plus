"""Runner-versus-provider exclusion: the configuration guard and the owner lock."""
from __future__ import annotations

import importlib
import sys

import pytest


@pytest.fixture
def fire_mode(temp_hermes_home):
    sys.modules.pop("fire_mode", None)
    return importlib.import_module("fire_mode")


def _config(home, text):
    (home / "config.yaml").write_text(text)

# ── configuration guard ───────────────────────────────────────────────────────


@pytest.mark.parametrize("text, expected", [
    ("cron:\n  provider: cron-plus\n", "cron-plus"),
    ("cron:\n  provider: ' cron-plus '\n", "cron-plus"),
    ("cron:\n  provider: chronos\n", "chronos"),
    ("cron: {}\n", ""),
    ("cron: [1, 2]\n", ""),
    ("- not a mapping\n", ""),
    (": : broken yaml\n", ""),
])
def test_configured_provider_reads_cron_provider(fire_mode, temp_hermes_home, text, expected):
    _config(temp_hermes_home, text)
    assert fire_mode.configured_provider(temp_hermes_home) == expected


def test_configured_provider_without_config_file(fire_mode, temp_hermes_home):
    assert fire_mode.configured_provider(temp_hermes_home) == ""


def test_legacy_refused_only_when_configured_on_a_runtime_with_the_seam(
        fire_mode, temp_hermes_home, monkeypatch):
    _config(temp_hermes_home, "cron:\n  provider: cron-plus\n")
    monkeypatch.setattr(fire_mode, "provider_seam_available", lambda: True)
    assert "provider mode" in fire_mode.legacy_ticker_refusal(temp_hermes_home)
    assert fire_mode.provider_mode_unavailable_reason(temp_hermes_home) is None


def test_before_1_0_provider_mode_is_unavailable_and_legacy_keeps_firing(
        fire_mode, temp_hermes_home, monkeypatch):
    _config(temp_hermes_home, "cron:\n  provider: cron-plus\n")
    monkeypatch.setattr(fire_mode, "provider_seam_available", lambda: False)
    assert fire_mode.legacy_ticker_refusal(temp_hermes_home) is None
    assert "unavailable" in fire_mode.provider_mode_unavailable_reason(temp_hermes_home)


def test_unconfigured_home_changes_nothing(fire_mode, temp_hermes_home, monkeypatch):
    monkeypatch.setattr(fire_mode, "provider_seam_available", lambda: True)
    _config(temp_hermes_home, "cron:\n  provider: builtin\n")
    assert fire_mode.legacy_ticker_refusal(temp_hermes_home) is None
    assert fire_mode.provider_mode_unavailable_reason(temp_hermes_home) is None

# ── owner lock ────────────────────────────────────────────────────────────────


def test_provider_owner_excludes_legacy_ticks(fire_mode, temp_hermes_home):
    home = temp_hermes_home / "cron-plus"
    owner = fire_mode.acquire_provider_owner(home)
    assert owner is not None
    try:
        with fire_mode.legacy_tick_share(home) as shared:
            assert shared is False
        assert fire_mode.provider_owner_active(home)
        assert fire_mode.acquire_provider_owner(home) is None, "two providers on one home"
    finally:
        fire_mode.release_provider_owner(owner)
    assert not fire_mode.provider_owner_active(home)


def test_legacy_ticks_share_and_block_the_provider(fire_mode, temp_hermes_home):
    home = temp_hermes_home / "cron-plus"
    with fire_mode.legacy_tick_share(home) as first, fire_mode.legacy_tick_share(home) as second:
        assert first and second, "legacy tickers must keep sharing a home"
        assert fire_mode.acquire_provider_owner(home) is None
    owner = fire_mode.acquire_provider_owner(home)
    assert owner is not None
    fire_mode.release_provider_owner(owner)
    fire_mode.release_provider_owner(None)


def test_legacy_scheduler_tick_refuses_under_the_provider_lock(temp_hermes_home, monkeypatch):
    import fire_mode as fm
    import scheduler as sched
    called = []
    monkeypatch.setattr(sched, "_tick_owned", lambda: called.append(1) or {"spawned": 1})
    owner = fm.acquire_provider_owner(sched.CRON_PLUS_HOME)
    try:
        assert "skipped_provider_mode" in sched.tick()
    finally:
        fm.release_provider_owner(owner)
    assert called == []
    assert sched.tick() == {"spawned": 1}
    assert called == [1]
