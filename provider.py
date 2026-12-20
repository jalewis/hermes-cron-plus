"""cron-plus as a Hermes 1.0 cron scheduler provider (``cron.provider: cron-plus``).

Stock Hermes 0.22 and later sends every agent cron job to its gateway by job id, and the gateway
looks the id up in Hermes' own job store. The legacy cron-plus store is not that store, so on such
a runtime the legacy subprocess runner cannot run agent jobs. Provider mode works through the
supported seam (``cron/scheduler_provider.py``: ``CronScheduler``) instead. The jobs live in the
native store, and cron-plus decides only *when* each due job fires. Execution and delivery stay
in Hermes (``claim_fire`` -> ``fire_claimed`` -> ``run_one_job``).

What the provider adds on top of the built-in ticker:

- **``after:`` freshness.** A job whose ``cron_plus.after`` upstreams lack a fresh successful
  completion is not claimed. It stays due, and the provider keeps retrying it on later ticks even
  after Hermes' due scan moves the job's ``next_run_at`` past a missed slot.
- **Per-model slots.** A job with ``cron_plus.model_concurrency`` is claimed only while a slot for
  its model identity is free. It shares the slot files with legacy runner subprocesses. The slot
  is held until ``fire_claimed`` returns. A job that finds every slot taken is not claimed and
  stays due.

Both gates run before the store claim, so a held job creates no execution row and keeps its
occurrence. They also apply to fires that reach the provider from Hermes itself: the gateway's
misfire sweep, the dashboard and the control socket all call ``claim_fire``. A manual or forced
fire bypasses ``after:``, because the operator asked for that run. It still needs a model slot.

The per-job metadata lives in one namespaced key on the native record, ``cron_plus``. Hermes'
``update_job`` merges unknown keys, and its load, claim and run bookkeeping keep them.

Not available in provider mode, because these features wrap the turn inside the legacy runner
subprocess: the subprocess runner itself, run records and receipts, the hard run timeout, the
slug identity guard, per-job ``env`` and the slot wait limit. The DST fall-back fold is Hermes'
own here, because Hermes computes ``next_run_at`` during the claim and after the run.

The interface is EXPERIMENTAL upstream; this module uses only its documented hooks.
"""
from __future__ import annotations

import contextvars
import logging
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

try:
    from cron.scheduler_provider import CronScheduler as _CronScheduler
    PROVIDER_SEAM = True
except ImportError:  # pre-1.0 Hermes: no provider seam, provider mode is unavailable
    _CronScheduler = object  # type: ignore[assignment,misc]
    PROVIDER_SEAM = False

try:
    from . import after_ordering, fire_mode, model_slots  # type: ignore[import]
except ImportError:
    import after_ordering  # type: ignore[import,no-redef]
    import fire_mode  # type: ignore[import,no-redef]
    import model_slots  # type: ignore[import,no-redef]

logger = logging.getLogger("cron-plus.provider")

PROVIDER_NAME = fire_mode.PROVIDER_NAME
#: The key on a native job record that holds cron-plus's per-job metadata.
NAMESPACE = "cron_plus"
#: ``last_status`` values for a run whose agent (or script) succeeded. A delivery failure or a
#: queued delivery is still a successful run, as in the legacy store's ``last_run_success``.
SUCCESS_STATUSES = frozenset({"ok", "delivery_failed", "delivery_queued"})
#: Set inside Hermes' plugin host (``plugins.isolation: host``). A provider loaded there runs in
#: another process without the gateway's adapters and loop, so it refuses to serve.
PLUGIN_HOST_ENV = "HERMES_PLUGIN_HOST_PROCESS"


class FireOwnerUnavailable(RuntimeError):
    """The fire-owner lock is held (a legacy tick or another provider), so this tick fires nothing."""


@dataclass
class Admission:
    """What the gates granted one fire: the upstream tokens it consumes and the slot it holds."""

    after_claim: dict = field(default_factory=dict)
    slot_handle: Any = None

    def release(self) -> None:
        handle, self.slot_handle = self.slot_handle, None
        model_slots.release_slot(handle)


@dataclass
class Hold:
    """Why a due job was not claimed this tick."""

    gate: str  # "after" or "slot"
    reason: str


def _namespace(job: dict) -> dict:
    value = job.get(NAMESPACE)
    return value if isinstance(value, dict) else {}


def _completion_view(job: dict) -> dict:
    """A native record in the shape ``after_ordering`` reads (``last_run_success`` + token)."""
    success = job.get("last_status") in SUCCESS_STATUSES
    return {
        "last_run_success": True if success else None,
        "last_completed_at": job.get("last_run_at") if success else None,
    }


def _hermes_home() -> Path:
    from hermes_constants import get_hermes_home
    return Path(get_hermes_home())


def _helper(name: str, fallback):
    """A shared ticker helper from ``cron.scheduler_provider``, or ``fallback`` if it moved."""
    try:
        import cron.scheduler_provider as sp
        return getattr(sp, name)
    except (ImportError, AttributeError):
        return fallback


def _fallback_guarded_write(action, description, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except BaseException as e:  # a status-marker write must never end the ticker thread
        logger.warning("cron-plus %s write failed: %s", description, e)


class CronPlusScheduler(_CronScheduler):
    """Ticks the native store; fires due jobs concurrently once ``after:`` and slots admit them."""

    def __init__(self) -> None:
        self._adapters: Any = None
        self._loop: Any = None
        self._lock = threading.Lock()
        self._admitted: dict[str, Admission] = {}  # execution_id -> admission
        self._held: dict[str, Hold] = {}            # job_id -> why it is held
        self._threads: list[threading.Thread] = []

    @property
    def name(self) -> str:
        return PROVIDER_NAME

    def is_available(self) -> bool:
        """Needs the provider seam and the gateway's process. No network, as the contract requires."""
        if not PROVIDER_SEAM:
            logger.warning("cron-plus provider mode needs Hermes 1.0+ (cron.scheduler_provider)")
            return False
        if os.environ.get(PLUGIN_HOST_ENV) == "1":
            logger.warning(
                "cron-plus provider mode does not run inside the plugin host (plugins.isolation: "
                "host): fires there would have no gateway adapters or loop. Set plugins.isolation: "
                "in_process to use it; Hermes' built-in ticker fires jobs meanwhile")
            return False
        return True

    # ── ticker ────────────────────────────────────────────────────────────

    def start(self, stop_event, *, adapters=None, loop=None, interval=60, **_unused) -> None:
        """Tick until ``stop_event`` is set, like Hermes' built-in ticker (run it on a thread)."""
        from cron.jobs import clear_ticker_error, record_ticker_error, record_ticker_heartbeat

        guarded = _helper("_guarded_store_write", _fallback_guarded_write)
        backoff = _helper("_backoff_wait_seconds", lambda base, _failures: base)
        note_failure = _helper("_note_tick_failure", lambda _exc, _failures: 0)

        self._adapters, self._loop = adapters, loop
        try:
            interval = max(5, min(int(interval), 3600))
        except (TypeError, ValueError):
            interval = 60
        logger.info("cron-plus provider started (interval=%ds)", interval)
        cron_plus_home = _hermes_home() / "cron-plus"
        owner = None
        try:
            try:
                recovered = self.recover_interrupted()
                if recovered:
                    logger.warning("Marked %d interrupted cron execution(s) unknown after restart",
                                   recovered)
                record_ticker_heartbeat()
            except BaseException as e:
                logger.error("cron-plus provider startup recovery error: %s", e, exc_info=True)
                guarded(record_ticker_error, "startup error", f"{type(e).__name__}: {e}")
            failures = 0
            while not stop_event.is_set():
                ok = False
                try:
                    if owner is None:
                        owner = fire_mode.acquire_provider_owner(cron_plus_home)
                        if owner is None:
                            raise FireOwnerUnavailable(
                                "the cron-plus fire-owner lock is held by a legacy tick or another "
                                "provider on this home; firing nothing until it is released")
                    self.tick()
                    ok = True
                except BaseException as e:
                    if isinstance(e, FireOwnerUnavailable):
                        logger.warning("cron-plus provider: %s", e)
                    else:
                        logger.error("cron-plus provider tick error: %s", e, exc_info=True)
                    guarded(record_ticker_error, "tick error", f"{type(e).__name__}: {e}")
                    failures = note_failure(e, failures)
                guarded(record_ticker_heartbeat, "heartbeat", success=ok)
                if ok:
                    guarded(clear_ticker_error, "error clear")
                    failures = 0
                stop_event.wait(backoff(interval, failures))
        finally:
            fire_mode.release_provider_owner(owner)
            logger.info("cron-plus provider stopped")

    def tick(self) -> dict:
        """One pass: native due scan plus carried holds; admitted jobs fire on their own threads."""
        from cron.jobs import get_due_jobs, get_job, is_job_runnable, is_terminal_job, load_jobs

        summary = {"due": 0, "fired": 0, "held_after": 0, "held_slot": 0, "lost": 0}
        try:
            from agent.estop import check_paused
        except ImportError:
            check_paused = None
        if check_paused is not None and check_paused("cron-plus", logger):
            summary["paused"] = True
            return summary

        # Hermes' own due scan: grace, catch-up, one-shot retirement and store repairs.
        due = {job["id"]: job for job in get_due_jobs()}
        with self._lock:
            carried = [jid for jid in self._held if jid not in due]
        for job_id in carried:
            job = get_job(job_id)
            if job is None or not is_job_runnable(job) or is_terminal_job(job):
                with self._lock:
                    self._held.pop(job_id, None)
                continue
            due[job_id] = job  # a held occurrence stays due until it is admitted
        summary["due"] = len(due)
        if not due:
            return summary

        by_name: Optional[dict] = None
        for job_id, job in due.items():
            if _namespace(job).get("after") and by_name is None:
                by_name = {j.get("name"): j for j in load_jobs() if j.get("name")}
            decision = self._admit(job, bypass_after=False, by_name=by_name)
            if isinstance(decision, Hold):
                summary[f"held_{decision.gate}"] += 1
                with self._lock:
                    self._held[job_id] = decision
                logger.info("cron-plus: job '%s' (id=%s) held by %s gate: %s",
                            job.get("name", job_id), job_id, decision.gate, decision.reason)
                self._release_scan_stamps(job_id)
                continue
            claimed = self._claim_admitted(job_id, decision)
            with self._lock:
                self._held.pop(job_id, None)
            if claimed is None:
                summary["lost"] += 1
                continue
            self._carry_scan_instant(claimed, job)
            if self._spawn_fire(claimed):
                summary["fired"] += 1
        return summary

    @staticmethod
    def _release_scan_stamps(job_id: str) -> None:
        """Undo the due scan's dispatch stamps on a job the gates held.

        The scan stamps a one-shot's ``run_claim`` and a recurring job's ``pending_slot`` because
        it expects a dispatch to follow. Left in place, the run claim blocks the next tick until
        its TTL, and the pending slot makes every later scan log a restored "never claimed"
        occurrence. ``update_job`` with ``next_run_at`` supersedes the pending slot by design; the
        value written is the one already stored.
        """
        from cron.jobs import clear_run_claim, get_job, update_job

        try:
            job = get_job(job_id)
            if job is None:
                return
            if (job.get("schedule") or {}).get("kind") == "once":
                clear_run_claim(job_id)
            elif job.get("pending_slot") is not None and job.get("next_run_at"):
                update_job(job_id, {"next_run_at": job["next_run_at"]})
        except Exception as e:  # the hold itself stands; only the bookkeeping is late
            logger.warning("cron-plus: could not release dispatch stamps of held job %s: %s",
                           job_id, e)

    # ── admission ─────────────────────────────────────────────────────────

    def _admit(self, job: dict, *, bypass_after: bool, by_name: Optional[dict] = None):
        """An :class:`Admission`, or a :class:`Hold` saying which gate refused the fire."""
        meta = _namespace(job)
        after_claim: dict = {}
        if meta.get("after") and not bypass_after:
            if by_name is None:
                from cron.jobs import load_jobs
                by_name = {j.get("name"): j for j in load_jobs() if j.get("name")}
            ready, after_claim, reason = after_ordering.after_ready(
                {"after": meta.get("after"), "after_consumed": meta.get("after_consumed")},
                {name: _completion_view(upstream) for name, upstream in by_name.items()})
            if not ready:
                return Hold("after", reason or "after: dependency not fresh")
        handle = None
        if "model_concurrency" in meta:
            home = _hermes_home()
            config = model_slots.runtime_config(home)
            slot = model_slots.try_acquire_slot(
                job, root=home / "cron-plus" / "model-slots", config=config,
                concurrency=model_slots.model_concurrency(meta))
            if slot is None:
                identity = model_slots.model_identity(job, config)
                return Hold("slot", f"every model slot is taken (identity={identity})")
            handle = slot[0]
        return Admission(after_claim=after_claim, slot_handle=handle)

    def _claim_admitted(self, job_id: str, admission: Admission, **claim_kwargs) -> Optional[dict]:
        """Store claim for an admitted fire; the admission is released when the claim is lost."""
        try:
            claimed = super().claim_fire(job_id, **claim_kwargs)
        except BaseException:
            admission.release()
            raise
        if claimed is None:
            admission.release()
            return None
        with self._lock:
            self._admitted[str(claimed["execution_id"])] = admission
        return claimed

    def claim_fire(self, job_id: str, *, force: bool = False, manual: bool = False,
                   occurrence: Optional[str] = None) -> Optional[dict]:
        """Gate, then claim. Hermes' misfire sweep, dashboard and control socket call this too."""
        from cron.jobs import get_job

        claim_kwargs: dict = {}
        if force:
            claim_kwargs["force"] = True
        if manual:
            claim_kwargs["manual"] = True
        if occurrence:
            claim_kwargs["occurrence"] = occurrence
        job = get_job(job_id)
        if job is None:
            return super().claim_fire(job_id, **claim_kwargs)  # settles its own "not acquired"
        decision = self._admit(job, bypass_after=force or manual)
        if isinstance(decision, Hold):
            logger.info("cron-plus: fire of job '%s' (id=%s) refused by %s gate: %s",
                        job.get("name", job_id), job_id, decision.gate, decision.reason)
            return None
        return self._claim_admitted(job_id, decision, **claim_kwargs)

    @staticmethod
    def _carry_scan_instant(claimed: dict, due_job: dict) -> None:
        """Keep the due scan's occurrence when the claim saw an already-advanced ``next_run_at``.

        The built-in ticker does the same: Hermes' catch-up moves ``next_run_at`` before the claim.
        """
        instant = due_job.get("_scheduled_instant")
        if instant and not claimed.get("_scheduled_instant"):
            claimed["_scheduled_instant"] = instant
            try:
                from cron.executions import set_execution_occurrence
                set_execution_occurrence(claimed["execution_id"], instant)
            except Exception as e:  # ledger bookkeeping only; the fire itself is unaffected
                logger.debug("cron-plus: could not record occurrence %s: %s", instant, e)

    # ── firing ────────────────────────────────────────────────────────────

    def _spawn_fire(self, claimed: dict) -> bool:
        """Run one claimed fire on its own thread, so due jobs never wait on each other."""
        ctx = contextvars.copy_context()
        thread = threading.Thread(
            target=ctx.run, args=(self._fire_thread_body, claimed),
            name=f"cron-plus-fire-{str(claimed['id'])[:12]}", daemon=True)
        try:
            thread.start()
        except RuntimeError as e:  # no thread available: free the slot; the claim TTL re-arms it
            logger.error("cron-plus: could not start a fire thread for job %s: %s", claimed["id"], e)
            with self._lock:
                admission = self._admitted.pop(str(claimed["execution_id"]), None)
            if admission is not None:
                admission.release()
            return False
        with self._lock:
            self._threads = [t for t in self._threads if t.is_alive()] + [thread]
        return True

    def _fire_thread_body(self, claimed: dict) -> None:
        try:
            self.fire_claimed(claimed, adapters=self._adapters, loop=self._loop)
        except BaseException as e:
            logger.error("cron-plus: fire of job %s raised: %s", claimed.get("id"), e, exc_info=True)

    def fire_claimed(self, claimed_job: dict, *, adapters: Any = None, loop: Any = None,
                     cancel_event: Any = None) -> bool:
        """Hermes runs the claimed fire; cron-plus releases its slot and records ``after:`` use."""
        with self._lock:
            admission = self._admitted.pop(str(claimed_job.get("execution_id")), None)
        try:
            ran = super().fire_claimed(
                claimed_job,
                adapters=adapters if adapters is not None else self._adapters,
                loop=loop if loop is not None else self._loop,
                cancel_event=cancel_event)
        finally:
            if admission is not None:
                admission.release()
        if admission is not None and admission.after_claim:
            self._commit_after(claimed_job, admission.after_claim)
        return ran

    @staticmethod
    def _commit_after(claimed_job: dict, after_claim: dict) -> None:
        """Mark the upstream completions consumed once this run completed successfully."""
        from cron.jobs import get_job, update_job

        job_id = claimed_job["id"]
        job = get_job(job_id)
        if job is None:
            return
        finished = job.get("last_run_at") and job.get("last_run_at") != claimed_job.get("last_run_at")
        if not finished or job.get("last_status") not in SUCCESS_STATUSES:
            return  # a failed or unfinished run leaves the upstream completions fresh
        meta = dict(_namespace(job))
        consumed = meta.get("after_consumed")
        meta["after_consumed"] = {**(consumed if isinstance(consumed, dict) else {}), **after_claim}
        try:
            update_job(job_id, {NAMESPACE: meta})
        except Exception as e:
            logger.error("cron-plus: could not record after: consumption for job %s: %s", job_id, e)

    def stop(self) -> None:
        """``stop_event`` ends the ticker; nothing else to tear down eagerly."""
        return

    def join_fires(self, timeout: float = 10.0) -> None:
        """Wait for in-flight fire threads (tests and orderly shutdown)."""
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout)


def build_provider() -> CronPlusScheduler:
    return CronPlusScheduler()
