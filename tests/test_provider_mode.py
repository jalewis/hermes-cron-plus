"""Provider mode against a real Hermes 1.0+ runtime (``cron.provider: cron-plus``).

These tests import Hermes itself: the native store in a temporary ``HERMES_HOME``, the real
provider discovery and the real ``claim_fire`` / ``fire_claimed``. Only the execution boundary,
``cron.scheduler.run_one_job`` (agent turn, gateway and delivery), is replaced, by an autospec of
the real function that records the run in the store the way a finished run does.

Prerequisite: a Hermes 1.0+ source checkout on the import path, e.g.

    CRON_PLUS_HERMES_SRC=/path/to/hermes-agent <hermes venv>/bin/python -m pytest

Without one the module is skipped with that reason; it never passes vacuously.
"""
from __future__ import annotations

import importlib
import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import pytest

_REPO = Path(__file__).resolve().parent.parent
_HERMES_SRC = os.environ.get("CRON_PLUS_HERMES_SRC")  # conftest puts it ahead of site-packages

try:
    import cron.scheduler_provider  # noqa: F401
    import cron.scheduler  # noqa: F401  (imported once, so autospec sees the real run_one_job)
except ImportError as exc:  # pragma: no cover - depends on the environment
    pytest.skip(f"needs a Hermes 1.0+ checkout on the path (set CRON_PLUS_HERMES_SRC): {exc}",
                allow_module_level=True)

HERMES_UNDER_TEST = Path(cron.scheduler_provider.__file__).resolve().parents[1]
if _HERMES_SRC and HERMES_UNDER_TEST != Path(_HERMES_SRC).resolve():
    raise RuntimeError(f"CRON_PLUS_HERMES_SRC={_HERMES_SRC} is shadowed: Hermes was imported from "
                       f"{HERMES_UNDER_TEST}")

from cron import jobs as native  # noqa: E402
from cron.scheduler_provider import CronScheduler, InProcessCronScheduler  # noqa: E402

PAST = "2020-01-01T00:00:00+00:00"  # beyond any grace: Hermes' due scan catches it up


def _recent() -> str:
    """A slot that just passed, inside the catch-up grace, so the due scan leaves it in place."""
    return (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat()
FLAT_MODULES = ("jobs", "scheduler", "fire_mode", "model_slots", "native_migrate", "after_ordering",
                "runner", "cli", "migrate")


# ── fixtures ──────────────────────────────────────────────────────────────────


def _write_config(home: Path, provider: str | None, extra: str = "") -> None:
    text = f"cron:\n  provider: {provider}\n" if provider else ""
    (home / "config.yaml").write_text(text + extra)


@pytest.fixture
def home(tmp_path, monkeypatch):
    """A fresh Hermes home with cron-plus installed as a user plugin directory."""
    hermes_home = tmp_path / "hermes"
    (hermes_home / "plugins").mkdir(parents=True)
    (hermes_home / "plugins" / "cron-plus").symlink_to(_REPO, target_is_directory=True)
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    for name in FLAT_MODULES:  # flat copies read HERMES_HOME at import
        sys.modules.pop(name, None)
    yield hermes_home
    for name in FLAT_MODULES:
        sys.modules.pop(name, None)


@pytest.fixture
def configured(home):
    _write_config(home, "cron-plus")
    return home


@pytest.fixture
def provider(configured):
    from cron.scheduler_provider import resolve_cron_scheduler
    instance = resolve_cron_scheduler()
    assert instance.name == "cron-plus", "cron.provider: cron-plus did not resolve to cron-plus"
    yield instance
    instance.join_fires(10)


class Runs:
    """The autospecced execution boundary: records each fire and its overlap with others."""

    def __init__(self, *, success=True, hold: threading.Event | None = None):
        self.success = success
        self.hold = hold
        self.lock = threading.Lock()
        self.calls: list[dict] = []
        self.active = 0
        self.max_active = 0
        self.entered = threading.Semaphore(0)

    def __call__(self, job, *, adapters=None, loop=None, verbose=False, extra_prompt=None,
                 cancel_event=None):
        with self.lock:
            self.calls.append(job)
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        self.entered.release()
        try:
            if self.hold is not None:
                assert self.hold.wait(10), "test never released the run"
            native.mark_job_run(job["id"], self.success,
                                None if self.success else "boom",
                                expected_fire_owner=job["fire_claim"]["by"])
            return True
        finally:
            with self.lock:
                self.active -= 1


@pytest.fixture
def runs(monkeypatch):
    def install(**kwargs) -> Runs:
        recorder = Runs(**kwargs)
        spec = mock.create_autospec(cron.scheduler.run_one_job, side_effect=recorder)
        monkeypatch.setattr(cron.scheduler, "run_one_job", spec)
        recorder.spec = spec
        return recorder
    return install


def _job(name, *, due=True, meta=None, at=None):
    job = native.create_job(f"prompt for {name}", "every 30m", name=name)
    updates = {}
    if due:
        updates["next_run_at"] = at or _recent()
    if meta is not None:
        updates["cron_plus"] = meta
    if updates:
        native.update_job(job["id"], updates)
    return native.get_job(job["id"])


def _store(job_id):
    return native.get_job(job_id)


# ── discovery and inertness ───────────────────────────────────────────────────


def test_reports_the_hermes_under_test(record_property):
    record_property("hermes_src", str(HERMES_UNDER_TEST))
    print(f"Hermes under test: {HERMES_UNDER_TEST}")


def test_discovered_as_provider_named_cron_plus(configured):
    from cron.scheduler_provider import effective_cron_scheduler, resolve_cron_scheduler
    from plugins.cron_providers import discover_cron_schedulers

    resolved = resolve_cron_scheduler()
    assert isinstance(resolved, CronScheduler)
    assert resolved.name == "cron-plus"
    assert type(resolved).__name__ == "CronPlusScheduler"
    assert effective_cron_scheduler(resolved).name == "cron-plus"
    listed = {name: available for name, _desc, available in discover_cron_schedulers()}
    assert listed.get("cron-plus") is True, f"cron-plus missing from provider listing: {listed}"
    # Discovery collects the provider only; it must not start the legacy ticker as a side effect.
    assert "cron-plus-ticker" not in {t.name for t in threading.enumerate()}


def test_inert_when_cron_provider_is_unset(home):
    from cron.scheduler_provider import resolve_cron_scheduler
    _write_config(home, None, "plugins:\n  enabled:\n    - cron-plus\n")
    assert isinstance(resolve_cron_scheduler(), InProcessCronScheduler)
    fire_mode = importlib.import_module("fire_mode")
    assert fire_mode.legacy_ticker_refusal(home) is None, "the legacy ticker must keep running"


def test_general_loader_loads_it_when_cron_provider_is_unset(home, monkeypatch):
    """The legacy deployment shape: ``plugins.enabled: [cron-plus]`` and no ``cron.provider``.

    Hermes 1.0 guesses a manifest's kind from ``__init__.py`` text when ``plugin.yaml`` names none,
    and this ``__init__`` mentions the cron provider contract, so without an explicit
    ``kind: standalone`` the general loader filed cron-plus as ``exclusive`` and skipped it: the
    ticker never started while ``hermes plugins list`` still said "enabled" (v0.3.0 on Hermes 1.0.7).
    """
    from hermes_cli.plugins import get_plugin_manager

    _write_config(home, None, "plugins:\n  enabled:\n    - cron-plus\n")
    real_start = threading.Thread.start
    tickers = []

    def start(thread):  # the loader's own threads run; only the ticker is recorded, never started
        if thread.name == "cron-plus-ticker":
            tickers.append(thread)
            return None
        return real_start(thread)

    monkeypatch.setattr(threading.Thread, "start", start)
    manager = get_plugin_manager()
    manager.discover_and_load(force=True)
    loaded = manager._plugins.get("cron-plus")
    assert loaded is not None, f"cron-plus not discovered: {sorted(manager._plugins)}"
    assert loaded.error is None, f"general loader skipped cron-plus: {loaded.error}"
    assert loaded.manifest.kind == "standalone"
    assert loaded.module is not None, "cron-plus was discovered but never imported"
    assert len(tickers) == 1, "the legacy ticker did not start under the general loader"


def test_provider_discovery_still_finds_it_with_the_explicit_kind():
    from plugins.cron_providers import _is_cron_provider_dir
    assert _is_cron_provider_dir(_REPO), "an explicit kind must not hide cron-plus from provider mode"


def test_unavailable_inside_the_plugin_host(provider, monkeypatch):
    monkeypatch.setenv("HERMES_PLUGIN_HOST_PROCESS", "1")
    assert provider.is_available() is False


# ── firing ────────────────────────────────────────────────────────────────────


def test_due_job_fires_once_through_the_native_claim(provider, runs):
    recorder = runs()
    job = _job("solo")
    summary = provider.tick()
    provider.join_fires()
    assert summary["fired"] == 1
    assert len(recorder.calls) == 1
    fired = recorder.calls[0]
    assert fired["id"] == job["id"]
    assert fired.get("execution_id"), "fire did not go through claim_fire (no execution row)"
    assert isinstance(fired.get("fire_claim"), dict), "fire did not hold the native fire claim"
    after = _store(job["id"])
    assert after["next_run_at"] != job["next_run_at"] and after["last_status"] == "ok"
    assert provider.tick()["fired"] == 0, "a claimed slot fired a second time"
    provider.join_fires()
    assert len(recorder.calls) == 1


def test_two_due_jobs_fire_concurrently(provider, runs):
    release = threading.Event()
    recorder = runs(hold=release)
    _job("left")
    _job("right")
    started = time.monotonic()
    summary = provider.tick()
    assert summary["fired"] == 2
    assert time.monotonic() - started < 5, "tick waited on the runs"
    for _ in range(2):
        assert recorder.entered.acquire(timeout=10), "a due job never started"
    assert recorder.active == 2, "the two due jobs did not run at the same time"
    release.set()
    provider.join_fires()
    assert recorder.max_active == 2


# ── after: ────────────────────────────────────────────────────────────────────


def test_after_dependency_holds_until_upstream_is_fresh(provider, runs):
    recorder = runs()
    upstream = _job("upstream", due=False)
    downstream = _job("downstream", meta={"after": ["upstream"]})
    slot = downstream["next_run_at"]

    summary = provider.tick()
    assert summary["held_after"] == 1 and summary["fired"] == 0
    held = _store(downstream["id"])
    assert held["next_run_at"] == slot, "a held job must stay due"
    assert held.get("fire_claim") is None, "a held job must not be claimed"
    assert held.get("pending_slot") is None, "the due scan's pending slot outlived the hold"
    assert recorder.calls == []

    assert native.mark_job_run(upstream["id"], True)  # upstream completes successfully
    token = _store(upstream["id"])["last_run_at"]
    assert provider.tick()["fired"] == 1
    provider.join_fires()
    assert [c["id"] for c in recorder.calls] == [downstream["id"]]
    assert _store(downstream["id"])["cron_plus"]["after_consumed"] == {"upstream": token}

    native.update_job(downstream["id"], {"next_run_at": _recent()})
    assert provider.tick()["held_after"] == 1, "a consumed upstream completion was reused"


def test_held_occurrence_survives_hermes_catch_up(provider, runs):
    """Hermes' due scan moves an overdue job's next_run_at forward; the hold must not drop it."""
    recorder = runs()
    upstream = _job("slow-upstream", due=False)
    downstream = _job("late-downstream", meta={"after": ["slow-upstream"]}, at=PAST)
    assert provider.tick()["held_after"] == 1
    moved = _store(downstream["id"])["next_run_at"]
    assert moved != PAST, "precondition: Hermes' due scan fast-forwards the overdue slot"
    assert provider.tick()["held_after"] == 1, "the held occurrence was dropped"
    native.mark_job_run(upstream["id"], True)
    assert provider.tick()["fired"] == 1
    provider.join_fires()
    assert [c["id"] for c in recorder.calls] == [downstream["id"]]


def test_held_one_shot_is_rescanned_on_the_next_tick(provider, runs):
    recorder = runs()
    upstream = _job("one-shot-upstream", due=False)
    run_at = (datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat()
    one_shot = native.create_job("once", run_at, name="one-shot")
    native.update_job(one_shot["id"], {"cron_plus": {"after": ["one-shot-upstream"]}})
    time.sleep(2.5)
    assert provider.tick()["held_after"] == 1
    assert _store(one_shot["id"]).get("run_claim") is None, "the scan's run claim outlived the hold"
    native.mark_job_run(upstream["id"], True)
    assert provider.tick()["fired"] == 1, "the held one-shot was not re-evaluated"
    provider.join_fires()
    assert [c["id"] for c in recorder.calls] == [one_shot["id"]]


def test_failed_downstream_run_leaves_upstream_completion_fresh(provider, runs):
    runs(success=False)
    upstream = _job("up-ok", due=False)
    downstream = _job("down-fails", meta={"after": ["up-ok"]})
    native.mark_job_run(upstream["id"], True)
    assert provider.tick()["fired"] == 1
    provider.join_fires()
    assert "after_consumed" not in _store(downstream["id"])["cron_plus"]


def test_misfire_sweep_honors_the_after_gate(provider, runs):
    from cron.scheduler_provider import fire_overdue_jobs
    recorder = runs()
    _job("never-ran", due=False)
    _job("waits", meta={"after": ["never-ran"]}, at=PAST)
    assert fire_overdue_jobs(provider, now=datetime.now(timezone.utc)) == 0
    assert recorder.calls == []


def test_manual_fire_bypasses_the_after_gate(provider, runs):
    recorder = runs()
    _job("never-ran-2", due=False)
    job = _job("manual", due=False, meta={"after": ["never-ran-2"]})
    assert provider.fire_due(job["id"], manual=True) is True
    assert [c["id"] for c in recorder.calls] == [job["id"]]


# ── model slots ───────────────────────────────────────────────────────────────


def _slot_root(home: Path) -> Path:
    return home / "cron-plus" / "model-slots"


def test_full_model_slot_holds_without_claiming(provider, runs, configured):
    model_slots = importlib.import_module("model_slots")
    recorder = runs()
    job = _job("needs-slot", meta={"model_concurrency": 1})
    # A legacy runner (or another fire) holds the only slot for this model.
    taken = model_slots.try_acquire_slot(native.get_job(job["id"]), root=_slot_root(configured),
                                         config=model_slots.runtime_config(configured), concurrency=1)
    assert taken is not None and taken[0] is not None
    try:
        summary = provider.tick()
        assert summary["held_slot"] == 1 and summary["fired"] == 0
        held = _store(job["id"])
        assert held["next_run_at"] == job["next_run_at"] and held.get("fire_claim") is None
        assert recorder.calls == []
    finally:
        model_slots.release_slot(taken[0])
    assert provider.tick()["fired"] == 1
    provider.join_fires()
    assert [c["id"] for c in recorder.calls] == [job["id"]]


def test_one_slot_serializes_two_jobs_on_one_model(provider, runs):
    release = threading.Event()
    recorder = runs(hold=release)
    first = _job("slot-a", meta={"model_concurrency": 1})
    second = _job("slot-b", meta={"model_concurrency": 1})
    summary = provider.tick()
    assert summary["fired"] == 1 and summary["held_slot"] == 1
    assert recorder.entered.acquire(timeout=10)
    release.set()
    provider.join_fires()
    assert provider.tick()["fired"] == 1, "the slot was not released when the run finished"
    provider.join_fires()
    assert {c["id"] for c in recorder.calls} == {first["id"], second["id"]}
    assert recorder.max_active == 1


# ── ticker lifecycle ──────────────────────────────────────────────────────────


def test_stop_event_ends_the_ticker_and_frees_the_owner_lock(provider, runs, configured):
    runs()
    stop = threading.Event()
    thread = threading.Thread(target=provider.start, args=(stop,), kwargs={"interval": 5},
                              daemon=True)
    thread.start()
    fire_mode = importlib.import_module("fire_mode")
    deadline = time.monotonic() + 10
    while not fire_mode.provider_owner_active(configured / "cron-plus"):
        assert time.monotonic() < deadline, "the provider never took the owner lock"
        time.sleep(0.05)
    stop.set()
    thread.join(10)
    assert not thread.is_alive(), "stop_event did not end the ticker"
    assert not fire_mode.provider_owner_active(configured / "cron-plus")
    assert native.get_ticker_heartbeat_age() is not None, "the ticker wrote no heartbeat"


# ── mutual exclusion with the legacy ticker ───────────────────────────────────


@pytest.fixture
def legacy_scheduler(monkeypatch):
    """The flat legacy scheduler with its subprocess spawn replaced (autospec of the real one)."""
    sched = importlib.import_module("scheduler")
    legacy_jobs = importlib.import_module("jobs")
    legacy_jobs.create_job(name="legacy", schedule={"kind": "interval", "interval_s": 60})
    legacy_jobs.locked_modify(lambda jobs: ([dict(j, next_run_at=PAST) for j in jobs], None))
    spawn = mock.create_autospec(sched._spawn_job_subprocess, return_value=mock.Mock(pid=1))
    monkeypatch.setattr(sched, "_spawn_job_subprocess", spawn)
    sched.spawn_mock = spawn
    return sched


def test_legacy_tick_refuses_while_provider_mode_is_configured(configured, legacy_scheduler):
    summary = legacy_scheduler.tick()
    assert "skipped_provider_mode" in summary
    assert legacy_scheduler.spawn_mock.call_count == 0


def test_legacy_tick_refuses_while_the_provider_holds_the_lock(home, legacy_scheduler):
    """A legacy ticker that read an older config.yaml still cannot fire beside the provider."""
    fire_mode = importlib.import_module("fire_mode")
    owner = fire_mode.acquire_provider_owner(home / "cron-plus")
    assert owner is not None
    try:
        summary = legacy_scheduler.tick()
    finally:
        fire_mode.release_provider_owner(owner)
    assert "skipped_provider_mode" in summary
    assert legacy_scheduler.spawn_mock.call_count == 0
    assert legacy_scheduler.tick()["spawned"] == 1, "unconfigured legacy ticker must still fire"


def test_provider_fires_nothing_while_a_legacy_tick_holds_the_lock(provider, runs, configured):
    recorder = runs()
    _job("blocked")
    fire_mode = importlib.import_module("fire_mode")
    stop = threading.Event()
    with fire_mode.legacy_tick_share(configured / "cron-plus") as shared:
        assert shared
        thread = threading.Thread(target=provider.start, args=(stop,), kwargs={"interval": 5},
                                  daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while native.get_ticker_last_error() is None:
            assert time.monotonic() < deadline, "provider did not report the held lock"
            time.sleep(0.05)
        stop.set()
        thread.join(10)
    assert recorder.calls == []
    assert "fire-owner lock" in (native.get_ticker_last_error() or "")


def test_legacy_ticker_thread_not_started_in_provider_mode(configured, monkeypatch):
    sys.modules.pop("cron_plus_pkg", None)
    spec = importlib.util.spec_from_file_location(
        "cron_plus_pkg", _REPO / "__init__.py", submodule_search_locations=[str(_REPO)])
    pkg = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "cron_plus_pkg", pkg)
    spec.loader.exec_module(pkg)
    started = mock.create_autospec(threading.Thread.start)
    monkeypatch.setattr(threading.Thread, "start", started)
    pkg._start_ticker_thread()
    assert started.call_count == 0, "legacy ticker started although cron.provider is cron-plus"


# ── migration ─────────────────────────────────────────────────────────────────


def _legacy_store(home: Path, jobs: list[dict]) -> Path:
    path = home / "cron-plus" / "jobs.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"jobs": jobs}, indent=2))
    return path


LEGACY_JOBS = [
    {"id": "aaa111", "name": "ingest", "enabled": True, "no_agent": True, "script": "ingest.py",
     "workdir": "/tmp", "schedule": {"kind": "cron", "expr": "30 1 * * *"}, "deliver": "local",
     "env": {"X": "1"}, "next_run_at": PAST},
    {"id": "bbb222", "name": "synthesize", "enabled": True, "prompt": "Write the digest",
     "schedule": {"kind": "interval", "interval_s": 1800}, "after": ["ingest"],
     "model_concurrency": 2},
    {"id": "ccc333", "name": "parked", "enabled": False, "prompt": "Off for now",
     "schedule": {"kind": "cron", "expr": "0 6 * * 1"}},
]


def _migrate(argv: list[str], capsys):
    native_migrate = importlib.import_module("native_migrate")
    parser = __import__("argparse").ArgumentParser()
    native_migrate.add_arguments(parser)
    code = native_migrate.run(parser.parse_args(argv))
    return code, capsys.readouterr().out


def test_migration_dry_run_writes_nothing(configured, capsys, monkeypatch):
    monkeypatch.setenv("CRON_TZ", "America/New_York")
    store = _legacy_store(configured, LEGACY_JOBS)
    before = store.read_bytes()
    code, out = _migrate([], capsys)
    assert code == 0
    assert native.load_jobs() == []
    assert "3 would create" in out and "not carried in provider mode: env" in out
    assert store.read_bytes() == before


def test_migration_apply_then_idempotent_rerun(configured, capsys, monkeypatch):
    monkeypatch.setenv("CRON_TZ", "America/New_York")
    store = _legacy_store(configured, LEGACY_JOBS)
    before = store.read_bytes()
    code, out = _migrate(["--apply"], capsys)
    assert code == 0, out
    by_name = {j["name"]: j for j in native.load_jobs()}
    assert set(by_name) == {"ingest", "synthesize", "parked"}
    ingest, synth, parked = by_name["ingest"], by_name["synthesize"], by_name["parked"]
    assert ingest["timezone"] == "America/New_York" and ingest["no_agent"] is True
    assert ingest["enabled"] is True and ingest["next_run_at"]
    assert ingest["cron_plus"]["source_id"] == "aaa111"
    assert "model_concurrency" not in ingest["cron_plus"]  # no_agent jobs take no model slot
    assert synth["schedule"]["minutes"] == 30
    assert synth["cron_plus"]["after"] == ["ingest"]
    assert synth["cron_plus"]["model_concurrency"] == 2
    assert parked["enabled"] is False
    assert parked["cron_plus"]["model_concurrency"] == 1  # the legacy default, made explicit
    assert store.read_bytes() == before, "the cron-plus store must not change"

    code, out = _migrate(["--apply"], capsys)
    assert code == 0
    assert len(native.load_jobs()) == 3, "a re-run created duplicates"
    assert "0 to create, 0 to finish, 3 already imported, 0 refused" in out


def test_migration_refuses_ambiguous_names(configured, capsys):
    _legacy_store(configured, [
        {"id": "d1", "name": "twin", "prompt": "a", "schedule": {"kind": "interval", "interval_s": 600}},
        {"id": "d2", "name": "twin", "prompt": "b", "schedule": {"kind": "interval", "interval_s": 600}},
        {"id": "d3", "name": "taken", "prompt": "c", "schedule": {"kind": "interval", "interval_s": 600}},
    ])
    native.create_job("someone else's job", "every 10m", name="taken")
    code, out = _migrate(["--apply"], capsys)
    assert code == 1, "a refusal must fail the command"
    assert [j["name"] for j in native.load_jobs()] == ["taken"]
    assert out.count("(ambiguous)") == 2 and "already used by native job" in out


def test_migration_apply_refused_outside_provider_mode(home, capsys):
    _write_config(home, None)
    _legacy_store(home, LEGACY_JOBS[:1])
    code, out = _migrate(["--apply"], capsys)
    assert code == 1 and "Refusing to apply" in out
    assert native.load_jobs() == []


def test_migration_finishes_an_interrupted_import(configured, capsys):
    native_migrate = importlib.import_module("native_migrate")
    _legacy_store(configured, LEGACY_JOBS[1:2])
    # The process died after create_job, before the metadata and the resume.
    native.create_job("Write the digest", "every 30m", name="synthesize", paused=True,
                      paused_reason=native_migrate.IMPORT_PAUSE_REASON)
    code, out = _migrate(["--apply"], capsys)
    assert code == 0 and "import was interrupted" in out
    (job,) = native.load_jobs()
    assert job["enabled"] is True and job["cron_plus"]["source_id"] == "bbb222"
