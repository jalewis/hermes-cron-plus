"""Non-blocking model slots, shared with the runner's slot files."""
from __future__ import annotations

import importlib
import sys

import pytest


@pytest.fixture
def model_slots(temp_hermes_home):
    sys.modules.pop("model_slots", None)
    return importlib.import_module("model_slots")


# ── model slots ───────────────────────────────────────────────────────────────


def test_try_acquire_slot_shares_the_legacy_slot_files(model_slots, temp_hermes_home):
    job = {"model": "m", "provider": "p", "base_url": "u"}
    root = temp_hermes_home / "cron-plus" / "model-slots"
    with model_slots.model_slot(job):  # a legacy runner holds the only slot
        assert model_slots.try_acquire_slot(job, root=root, config={}, concurrency=1) is None
    handle, slot = model_slots.try_acquire_slot(job, root=root, config={}, concurrency=1)
    assert slot == 1
    assert model_slots.try_acquire_slot(job, root=root, config={}, concurrency=1) is None
    second = model_slots.try_acquire_slot(job, root=root, config={}, concurrency=2)
    assert second is not None and second[1] == 2
    model_slots.release_slot(second[0])
    model_slots.release_slot(handle)
    model_slots.release_slot(None)
    again = model_slots.try_acquire_slot(job, root=root, config={}, concurrency=1)
    assert again is not None
    model_slots.release_slot(again[0])


def test_no_agent_jobs_need_no_slot(model_slots, temp_hermes_home):
    root = temp_hermes_home / "slots"
    assert model_slots.try_acquire_slot({"no_agent": True}, root=root, config={}) == (None, 0)


def test_model_identity_uses_given_config(model_slots):
    config = {"model": {"provider": "cp", "base_url": "cu", "default": "cm"}}
    assert model_slots.model_identity({}, config) == "cp|cu|cm"
    assert model_slots.model_identity({"model": "j"}, config) == "cp|cu|j"
