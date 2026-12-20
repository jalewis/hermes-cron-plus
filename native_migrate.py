"""One-way import of cron-plus jobs into Hermes' native cron store, for provider mode.

``cron-plus migrate-native`` reads ``cron-plus/jobs.json`` and creates each job in the native
store through Hermes' public ``cron.jobs`` API (``create_job``, ``update_job``, ``resume_job``).
cron-plus's own fields (``after``, the effective ``model_concurrency``, the source id) go under
the record's ``cron_plus`` key, which the provider reads.

- **Dry run by default.** Without ``--apply`` it only reports what it would do.
- **Idempotent.** A job already imported (same source id) or an import interrupted half way (same
  name, still paused by the import) is recognized on a re-run. It is never created twice.
- **Refuses ambiguity.** A name used twice in cron-plus, or a name a native job already uses, is
  refused, not merged.
- **Never touches the cron-plus store.** The import reads it and nothing more.
- **Applies only in provider mode.** ``--apply`` refuses unless config.yaml selects
  ``cron.provider: cron-plus``. Otherwise the built-in ticker would fire the imported jobs while
  the legacy ticker still fires their originals.

Each job is created paused, gets its ``cron_plus`` metadata, and then is resumed if its source
was enabled. A crash in between leaves a paused job, which the next run finishes.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

try:
    from . import fire_mode, model_slots  # type: ignore[import]
    from . import jobs as jobs_mod  # type: ignore[import]
except ImportError:
    import fire_mode  # type: ignore[import,no-redef]
    import jobs as jobs_mod  # type: ignore[import,no-redef]
    import model_slots  # type: ignore[import,no-redef]

NAMESPACE = "cron_plus"
#: ``paused_reason`` of a job the import created and has not finished; a re-run completes it.
IMPORT_PAUSE_REASON = "cron-plus migrate-native: import in progress"

#: Source fields that map onto ``create_job`` keyword arguments unchanged.
_CARRIED_FIELDS = ("prompt", "deliver", "model", "provider", "base_url", "script", "workdir",
                   "enabled_toolsets", "origin")
#: Source fields the import translates or stores itself.
_HANDLED_FIELDS = frozenset({
    "id", "name", "schedule", "enabled", "no_agent", "skills", "skill", "after",
    "model_concurrency", *_CARRIED_FIELDS,
})
#: Runtime state of the legacy store; never imported.
_RUNTIME_FIELDS = frozenset({
    "next_run_at", "last_run_at", "last_run_success", "last_status", "last_error",
    "last_delivery_error", "last_completed_at", "after_consumed", "after_claim", "created_at",
    "paused_at", "paused_reason", "state", "schedule_display", "_migrated_from_builtin", "_note",
})


@dataclass
class PlanItem:
    action: str            # "create", "finish" (resume an interrupted import), "exists" or "refuse"
    name: str
    source_id: str
    reason: str = ""
    schedule: str = ""
    create_kwargs: dict = field(default_factory=dict)
    namespace: dict = field(default_factory=dict)
    enabled: bool = True
    native_id: Optional[str] = None
    not_carried: list = field(default_factory=list)


def scheduling_timezone_name() -> str:
    """The zone the legacy store interprets cron fields in (CRON_TZ, else TZ, else UTC)."""
    zone = jobs_mod._scheduling_tz()
    return getattr(zone, "key", None) or "UTC"


def _native_schedule(schedule: Any) -> tuple[Optional[str], Optional[str]]:
    """``(native schedule string, None)``, or ``(None, refusal reason)``."""
    if not isinstance(schedule, dict):
        return None, "schedule is not a mapping"
    kind = schedule.get("kind")
    if kind == "cron":
        expr = schedule.get("expr")
        return (expr, None) if isinstance(expr, str) and expr.strip() else (None, "cron schedule has no expr")
    if kind == "interval":
        try:
            seconds = int(schedule.get("interval_s"))
        except (TypeError, ValueError):
            return None, "interval schedule has no interval_s"
        if seconds <= 0 or seconds % 60:
            return None, (f"interval of {seconds}s is not a whole number of minutes; native "
                          "intervals are in minutes")
        return f"every {seconds // 60}m", None
    if kind == "once":
        run_at = schedule.get("run_at")
        try:
            at = datetime.fromisoformat(run_at)
        except (TypeError, ValueError):
            return None, "one-shot has no valid run_at"
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        if at <= datetime.now(timezone.utc):
            return None, f"one-shot time {run_at} has passed"
        return at.isoformat(), None
    return None, f"unknown schedule kind {kind!r}"


def plan(source_jobs: list[dict], native_jobs: list[dict], *, tz_name: str) -> list[PlanItem]:
    """What importing ``source_jobs`` into a store holding ``native_jobs`` would do."""
    name_counts: dict[str, int] = {}
    for src in source_jobs:
        name = src.get("name")
        if isinstance(name, str) and name.strip():
            name_counts[name] = name_counts.get(name, 0) + 1
    by_source_id = {}
    for job in native_jobs:
        meta = job.get(NAMESPACE)
        if isinstance(meta, dict) and meta.get("source_id"):
            by_source_id[str(meta["source_id"])] = job
    native_by_name: dict[str, list[dict]] = {}
    for job in native_jobs:
        native_by_name.setdefault(str(job.get("name") or ""), []).append(job)

    items: list[PlanItem] = []
    for src in source_jobs:
        source_id = str(src.get("id") or "")
        name = src.get("name") if isinstance(src.get("name"), str) else ""
        item = PlanItem(action="refuse", name=name or "?", source_id=source_id or "?",
                        enabled=bool(src.get("enabled", True)))
        items.append(item)
        if not name.strip():
            item.reason = "job has no name"
            continue
        if name_counts.get(name, 0) > 1:
            item.reason = f"name {name!r} is used by {name_counts[name]} cron-plus jobs (ambiguous)"
            continue
        unfinished = None  # a native job an interrupted import created
        existing = by_source_id.get(source_id) if source_id else None
        if existing is not None:
            if existing.get("paused_reason") != IMPORT_PAUSE_REASON:
                item.action, item.native_id = "exists", existing["id"]
                item.reason = "already imported"
                continue
            unfinished = existing
        else:
            same_name = native_by_name.get(name, [])
            if len(same_name) > 1:
                item.reason = f"name {name!r} is used by {len(same_name)} native jobs (ambiguous)"
                continue
            if same_name and same_name[0].get("paused_reason") != IMPORT_PAUSE_REASON:
                item.reason = f"name {name!r} is already used by native job {same_name[0]['id']}"
                continue
            unfinished = same_name[0] if same_name else None
        if src.get("context_from"):
            item.reason = "context_from names cron-plus job ids, which the native store does not have"
            continue
        schedule, refusal = _native_schedule(src.get("schedule"))
        if refusal:
            item.reason = refusal
            continue
        item.schedule = schedule

        no_agent = bool(src.get("no_agent"))
        kwargs: dict = {"prompt": src.get("prompt"), "schedule": schedule, "name": name,
                        "no_agent": no_agent, "paused": True, "paused_reason": IMPORT_PAUSE_REASON}
        for key in _CARRIED_FIELDS[1:]:
            if src.get(key) is not None:
                kwargs[key] = src[key]
        skills = src.get("skills") or ([src["skill"]] if src.get("skill") else None)
        if skills:
            kwargs["skills"] = list(skills)
        if (src.get("schedule") or {}).get("kind") == "cron":
            kwargs["timezone"] = tz_name  # legacy cron fields are read in CRON_TZ/TZ, else UTC
        item.create_kwargs = kwargs

        namespace: dict = {"source_id": source_id}
        if src.get("after"):
            namespace["after"] = list(src["after"])
        if not no_agent:
            # The legacy runner serializes every agent job per model (default 1 slot); the
            # provider gates only jobs that carry the key, so carry the effective value.
            namespace["model_concurrency"] = model_slots.model_concurrency(src)
        item.namespace = namespace
        item.not_carried = sorted(k for k in src if k not in _HANDLED_FIELDS and k not in _RUNTIME_FIELDS)
        if unfinished is not None:
            item.action, item.native_id = "finish", unfinished["id"]
            item.reason = "import was interrupted; finish it"
        else:
            item.action = "create"
    return items


def apply(items: list[PlanItem]) -> list[tuple[PlanItem, Optional[str]]]:
    """Carry out ``create`` and ``finish`` items; returns ``(item, error or None)`` per item."""
    from cron.jobs import create_job, get_job, resume_job, update_job

    results = []
    for item in items:
        if item.action not in {"create", "finish"}:
            continue
        try:
            native_id = item.native_id
            if item.action == "create":
                native_id = create_job(**item.create_kwargs)["id"]
                item.native_id = native_id
            update_job(native_id, {NAMESPACE: dict(item.namespace,
                                                   migrated_at=datetime.now(timezone.utc).isoformat())})
            current = get_job(native_id) or {}
            if item.enabled and current.get("paused_reason") == IMPORT_PAUSE_REASON:
                resume_job(native_id)
            elif not item.enabled and current.get("paused_reason") == IMPORT_PAUSE_REASON:
                update_job(native_id, {"paused_reason": "imported from cron-plus (disabled there)"})
            results.append((item, None))
        except Exception as e:
            results.append((item, f"{type(e).__name__}: {e}"))
    return results


def _print_plan(items: list[PlanItem], *, dry_run: bool) -> None:
    marks = {"create": "+", "finish": "~", "exists": "=", "refuse": "!"}
    for item in items:
        print(f"  {marks[item.action]} {item.action:7s} {item.name:32s} {item.schedule or '-'}")
        if item.reason:
            print(f"      {item.reason}")
        if item.action in {"create", "finish"} and not item.enabled:
            print("      disabled in cron-plus: imported paused")
        if item.not_carried:
            print(f"      not carried in provider mode: {', '.join(item.not_carried)}")
    counts = {a: sum(1 for i in items if i.action == a) for a in marks}
    verb = "would create" if dry_run else "to create"
    print(f"\n{counts['create']} {verb}, {counts['finish']} to finish, "
          f"{counts['exists']} already imported, {counts['refuse']} refused.")


def run(args: argparse.Namespace) -> int:
    """The ``migrate-native`` subcommand."""
    try:
        from cron.jobs import load_jobs as load_native
        from hermes_constants import get_hermes_home
    except ImportError as e:
        print(f"migrate-native needs Hermes' Python environment (cron.jobs): {e}")
        return 2
    hermes_home = Path(get_hermes_home())
    source = jobs_mod.load_jobs()
    if args.names:
        wanted = set(args.names)
        source = [j for j in source if j.get("name") in wanted]
        missing = wanted - {j.get("name") for j in source}
        if missing:
            print(f"No cron-plus job named: {', '.join(sorted(missing))}")
            return 1
    tz_name = args.tz or scheduling_timezone_name()
    items = plan(source, load_native(), tz_name=tz_name)
    print(f"Import cron-plus jobs into the native store ({'apply' if args.apply else 'dry run'}):")
    print(f"  source: {jobs_mod.JOBS_FILE}")
    print(f"  target: Hermes native store under {hermes_home}")
    print(f"  cron fields read in: {tz_name}\n")
    _print_plan(items, dry_run=not args.apply)
    refused = any(item.action == "refuse" for item in items)
    if not args.apply:
        print("\nDry run: nothing written. Re-run with --apply to import.")
        return 1 if refused else 0
    if not fire_mode.provider_mode_configured(hermes_home):
        print("\nRefusing to apply: config.yaml does not set cron.provider: cron-plus. Imported jobs "
              "would be fired by Hermes' built-in ticker, ungated, while the legacy ticker still "
              "fires their originals. Set it, restart the gateway, then re-run.")
        return 1
    if not fire_mode.provider_owner_active(hermes_home / "cron-plus"):
        print("\nWarning: no cron-plus provider holds the fire-owner lock on this home. Until the "
              "gateway restarts with cron.provider: cron-plus, Hermes' built-in ticker fires the "
              "imported jobs without the after: and model-slot gates.")
    results = apply(items)
    failed = [(i, e) for i, e in results if e]
    for item, error in results:
        print(f"  {'FAILED' if error else 'ok':6s} {item.name} -> {item.native_id or '-'}"
              + (f": {error}" if error else ""))
    print(f"\nImported {len(results) - len(failed)} job(s); {len(failed)} failed. "
          "The cron-plus store was not changed.")
    return 1 if failed or refused else 0


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--apply", action="store_true",
                        help="Write to the native store (default: dry run)")
    parser.add_argument("--name", dest="names", action="append", default=None,
                        help="Import only this cron-plus job (repeatable)")
    parser.add_argument("--tz", default=None,
                        help="Zone the cron fields are read in (default: CRON_TZ, else TZ, else UTC)")
