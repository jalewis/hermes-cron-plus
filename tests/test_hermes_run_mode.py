"""How cron-plus calls Hermes' run_job across Hermes versions (okengine#1164)."""
from __future__ import annotations

import sys
import types

import pytest


@pytest.fixture
def runner_module(temp_hermes_home):
    import runner as runner_mod  # noqa: PLC0415
    return runner_mod


def _install_run_job(monkeypatch, run_job, *, gateway_routing: bool):
    cron = types.ModuleType("cron")
    cron.__path__ = []  # a package, so find_spec can resolve submodules
    scheduler = types.ModuleType("cron.scheduler")
    scheduler.run_job = run_job
    monkeypatch.setitem(sys.modules, "cron", cron)
    monkeypatch.setitem(sys.modules, "cron.scheduler", scheduler)
    if gateway_routing:
        authority = types.ModuleType("cron.scheduler_authority")
        authority.__spec__ = types.SimpleNamespace(name="cron.scheduler_authority")
        monkeypatch.setitem(sys.modules, "cron.scheduler_authority", authority)
    else:
        monkeypatch.setitem(sys.modules, "cron.scheduler_authority", None)


def test_a_runtime_with_the_opt_in_runs_the_job_in_process(monkeypatch, runner_module):
    calls = []

    def run_job(job, *, run_in_process=False):
        calls.append(run_in_process)
        return True, "doc", "ok", None

    _install_run_job(monkeypatch, run_job, gateway_routing=True)
    assert runner_module._run_via_hermes({"id": "a"}) == (True, "doc", "ok", None)
    assert calls == [True]


def test_a_gateway_routing_runtime_without_the_opt_in_fails_agent_jobs_loudly(monkeypatch, runner_module):
    _install_run_job(monkeypatch, lambda job: pytest.fail("must not reach the gateway"), gateway_routing=True)
    with pytest.raises(runner_module.HermesRunModeUnsupported, match="run_in_process"):
        runner_module._run_via_hermes({"id": "a"})


def test_script_only_jobs_still_run_on_a_gateway_routing_runtime(monkeypatch, runner_module):
    _install_run_job(monkeypatch, lambda job: (True, "doc", "", None), gateway_routing=True)
    assert runner_module._run_via_hermes({"id": "s", "no_agent": True}) == (True, "doc", "", None)


def test_a_pre_gateway_runtime_is_called_as_before(monkeypatch, runner_module):
    seen = []
    _install_run_job(monkeypatch, lambda job: seen.append(job["id"]) or (True, "doc", "", None),
                     gateway_routing=False)
    assert runner_module._run_via_hermes({"id": "old"}) == (True, "doc", "", None)
    assert seen == ["old"]
