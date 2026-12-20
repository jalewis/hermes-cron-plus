"""Which cron-plus mode may fire jobs: the legacy subprocess ticker or the 1.0 scheduler provider.

cron-plus has two ways to fire jobs. The legacy ticker reads ``cron-plus/jobs.json`` and spawns a
runner subprocess per job. Provider mode (Hermes 1.0+) is selected with ``cron.provider:
cron-plus``; it ticks Hermes' native store through the ``CronScheduler`` seam. A job imported
into the native store still has its original in ``cron-plus/jobs.json``, so both modes must never
fire on the same Hermes home at once.

Two independent guards make that impossible:

1. **Configuration.** While ``cron.provider`` is ``cron-plus`` on a runtime that has the provider
   seam, the legacy ticker refuses to start and every legacy tick refuses to fire.
2. **An owner lock** on ``cron-plus/.fire-owner.lock``. The provider holds it exclusively for as
   long as its ticker runs. Each legacy tick takes it shared for the tick's duration. Many legacy
   tickers can still share a home, as before, but a legacy tick and the provider can never hold
   it together. That covers what configuration alone cannot: a process that read an older
   config.yaml. The kernel releases the lock when its holder exits.
"""
from __future__ import annotations

import contextlib
import fcntl
import importlib.util
import logging
import os
from pathlib import Path
from typing import Iterator, Optional

import yaml

logger = logging.getLogger("cron-plus.fire-mode")

PROVIDER_NAME = "cron-plus"
OWNER_LOCK_NAME = ".fire-owner.lock"


def provider_seam_available() -> bool:
    """True on a Hermes that has the 1.0 scheduler provider seam (``cron.scheduler_provider``)."""
    try:
        return importlib.util.find_spec("cron.scheduler_provider") is not None
    except (ImportError, ValueError):
        return False


def configured_provider(hermes_home: Path) -> str:
    """``cron.provider`` from ``<hermes_home>/config.yaml``; ``""`` when unset or unreadable."""
    try:
        data = yaml.safe_load((Path(hermes_home) / "config.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return ""
    cron = data.get("cron") if isinstance(data, dict) else None
    value = cron.get("provider") if isinstance(cron, dict) else None
    return value.strip() if isinstance(value, str) else ""


def provider_mode_configured(hermes_home: Path) -> bool:
    """True when config.yaml selects cron-plus as Hermes' cron scheduler provider."""
    return configured_provider(hermes_home) == PROVIDER_NAME


def legacy_ticker_refusal(hermes_home: Path) -> Optional[str]:
    """Why the legacy ticker must not fire on this home, or ``None`` when it may.

    Provider mode needs the seam. On a runtime without it, ``cron.provider: cron-plus`` selects
    nothing, so the legacy ticker keeps firing and the caller logs that provider mode is
    unavailable (:func:`provider_mode_unavailable_reason`).
    """
    if provider_mode_configured(hermes_home) and provider_seam_available():
        return ("cron.provider is cron-plus: provider mode fires the native Hermes store, so the "
                "legacy subprocess ticker does not fire cron-plus/jobs.json")
    return None


def provider_mode_unavailable_reason(hermes_home: Path) -> Optional[str]:
    """The message for ``cron.provider: cron-plus`` on a runtime without the provider seam."""
    if provider_mode_configured(hermes_home) and not provider_seam_available():
        return ("cron.provider is cron-plus, but this Hermes has no cron scheduler provider seam "
                "(cron.scheduler_provider, Hermes 1.0+): provider mode is unavailable here, so the "
                "legacy subprocess ticker keeps firing cron-plus/jobs.json")
    return None


def _open_owner_lock(cron_plus_home: Path):
    cron_plus_home = Path(cron_plus_home)
    cron_plus_home.mkdir(parents=True, exist_ok=True)
    return open(cron_plus_home / OWNER_LOCK_NAME, "a+")


@contextlib.contextmanager
def legacy_tick_share(cron_plus_home: Path) -> Iterator[bool]:
    """Hold the owner lock shared for one legacy tick; yields False while the provider owns it."""
    handle = _open_owner_lock(cron_plus_home)
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def acquire_provider_owner(cron_plus_home: Path):
    """Take the owner lock exclusively for the provider's lifetime; ``None`` while it is held.

    It is held by a legacy tick in flight or by another provider on the same home.
    """
    handle = _open_owner_lock(cron_plus_home)
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return None
    handle.seek(0)
    handle.truncate()
    handle.write(f"provider pid={os.getpid()}\n")
    handle.flush()
    return handle


def release_provider_owner(handle) -> None:
    """Release a handle from :func:`acquire_provider_owner`; ``None`` is a no-op."""
    if handle is None:
        return
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def provider_owner_active(cron_plus_home: Path) -> bool:
    """True while some process holds the owner lock exclusively (a running provider)."""
    with legacy_tick_share(cron_plus_home) as shared:
        return not shared
