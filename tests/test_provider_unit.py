"""The provider class on a runtime without Hermes' provider seam."""
from __future__ import annotations

import importlib
import sys


# ── provider without the seam ─────────────────────────────────────────────────


def test_provider_unavailable_without_the_seam(temp_hermes_home, monkeypatch):
    sys.modules.pop("provider", None)
    provider = importlib.import_module("provider")
    monkeypatch.setattr(provider, "PROVIDER_SEAM", False)
    instance = provider.CronPlusScheduler()
    assert instance.name == "cron-plus"
    assert instance.is_available() is False
