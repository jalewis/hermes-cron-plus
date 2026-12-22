# Changelog

## v0.3.3

- **Own-page lanes no longer fail runs that wrote their own pages.** When a model's receipt is missing or invalid, the runner builds one from the recorded writes. In an `item_writes: own-page` lane it credited a page to every selected item the page mentioned, and v0.3.2's ownership check then refused the receipt and failed the run. The runner now credits a page only to the item whose page it is; the other items are deferred and offered again. Page names are compared as the write path spells them, so the key `windows_forensics` owns `windows-forensics.md`. Lanes without the declaration are unchanged. (okengine#1202)

## v0.3.2

- **A run receipt can no longer credit one write to several items.** A lane whose output contract declares `item_writes: own-page` (each selection key is the page the item creates or updates) now has every accepted write checked against its own item: the write must be that item's page, or the write path's sharded rewrite of it, and a page claimed by two items is an error for both. Before, one real write copied across a batch verified every item in it; a live receipt recorded five accepted concept pages when only one was written. A refuted item is not verified and is retried. Lanes without the declaration are unchanged: a lane keyed by source still credits one page to every source it cites. (okengine#1202)

## v0.3.1

- **The runner loads on Hermes 1.0 again.** `plugin.yaml` now declares `kind: standalone`. Hermes 1.0 guesses the kind of a manifest that names none from the text of `__init__.py`; v0.3.0's mentions of the cron provider contract made it `exclusive`, so with `plugins.enabled: [cron-plus]` and no `cron.provider` the general loader skipped the plugin and the runner ticker never started, while `hermes plugins list` still showed it enabled. Provider mode (`cron.provider: cron-plus`) is unchanged: its discovery does not read the manifest kind. A new test runs Hermes' own loader in that configuration.

## v0.3.0

- **Agent jobs on Hermes 0.22 and later.** Hermes 0.22+ submits every agent cron job to the gateway by job id, and the gateway looks the id up in its own store, where cron-plus jobs do not exist. The runner now calls `run_job(run_in_process=True)` when the runtime offers that option, and otherwise fails agent jobs with `HermesRunModeUnsupported` instead of handing them to a gateway that cannot run them. Runtimes before 0.22 are called exactly as before. Stock Hermes 1.0 has no `run_in_process`: use provider mode below.
- **Provider mode for stock Hermes 1.0+.** Stock Hermes 0.22 and later runs agent cron jobs only through its gateway, which looks them up in its own store. With `cron.provider: cron-plus`, cron-plus now registers as a Hermes cron scheduler provider (`provider.py`) and ticks that native store. Hermes claims, runs and delivers each job. Due jobs fire concurrently on their own threads. `after:` freshness and per-model slots are admission gates applied before Hermes' claim. A held job stays due, creates no execution record, and is retried every tick, including fires from Hermes' misfire catch-up, the dashboard and the control socket. A manual or forced run skips `after:` but still needs a model slot. The runner's subprocess, run records and receipts, hard run timeout, slug identity guard, per-job `env` and DST fold are not available in provider mode. See README, "Hermes compatibility".
- **Runner and provider never fire together.** While `cron.provider` is `cron-plus` on a runtime with the provider seam, the runner ticker does not start and every runner tick refuses to fire. In addition, the provider holds `cron-plus/.fire-owner.lock` exclusively and each runner tick takes it shared, so a process that read an older config cannot fire beside the provider (`fire_mode.py`). On a runtime before 1.0, `cron.provider: cron-plus` logs that provider mode is unavailable and the runner keeps firing.
- **`cron-plus migrate-native`.** One-way import of `cron-plus/jobs.json` into Hermes' native store, dry run by default (`--apply` to write, `--name` to pick jobs). It is idempotent by cron-plus job id, finishes an interrupted import, refuses ambiguous names and schedules the native store cannot hold, lists the fields provider mode does not carry, pins cron jobs to the zone their fields were read in, and never changes the cron-plus store. `--apply` refuses unless provider mode is configured.
- The runner's `HermesRunModeUnsupported` message now points to provider mode.
- `model_slots.try_acquire_slot` takes a slot without waiting, using the same lock files as the runner's `model_slot`.

- Entity backfill can record an explicit skip without calling a tool when the selector embedded every selected source in full. The runner checks the receipt, the absence of writes and each source revision before recording completion. Other lanes retain the zero-call safeguard.

## [v0.2.0] — 2026-10-21

Folds in the changes OKEngine had been carrying as patches on top of v0.1.2. Requires Python 3.11 or later. Tested with Hermes-Agent v2026.9.14, which OKEngine v0.15.x runs this exact code on.

### Added

- **Per-job `env`.** A job's `env` mapping is applied inside the runner subprocess before the wake-gate or the agent starts.
- **`after:` ordering.** A due job waits until every upstream it lists has a fresh successful completion (`after_ordering.py`).
- **Run receipts.** A model-authored job with `completion: run` must make at least one governed write during the run, which the runner reads back before it reports success. `required_write_path` (with `{date}` from the UTC run date) pins a predictable publication. `model_slots.py` and `run_timeout.py` bound model concurrency and run time (`run_receipts.py`).
- **Run records and artifact contracts.** Every runner invocation writes a durable record. A deterministic job may declare an `artifact_contract` and print one `OKENGINE_ARTIFACT:` JSON line per output; the runner strips those lines, confines paths to the mounted roots, verifies each file and any reported digest, and fails an otherwise clean exit when `min_artifacts` outputs are missing (`run_records.py`, `artifact_records.py`).
- **Run deadline.** The runner exports the run's deadline to the job.
- **Slug identity guard.** A separator- or case-equivalent page that a `no_agent` run created is quarantined. It fails the job only when the page is attributed to it (`slug_identity_guard.py`).
- **CI.** GitHub Actions runs the suite on Python 3.11, 3.12 and 3.13.

### Fixed

- **DST fall-back fold.** In the repeated hour, a slot whose expression names its hour (`30 1 * * *`) fires once and a star-hour slot (`12 * * * *`) fires in both passes, as in Vixie cron and cronie. The previous guard compared against the claim time, so a late claim re-fired a daily 01:xx slot while hourly jobs lost their second pass (`dst_fold.py`).
- **Orphaned runs.** Every tick closes a lane's newest `running` record whose worker is gone, instead of waiting for that lane's next start.
- **PID ownership.** A finishing runner removes only its own PID record, so it cannot reopen the overlap window for a newer runner of the same job (`pid_ownership.py`).
- **Job-store lock.** The flock moved from `jobs.json`, which every save replaces, to a `jobs.json.lock` sidecar that is never replaced.
- **`cron-plus run`** no longer crashes on a job whose `next_run_at` is null.

## [v0.1.2] — 2026-05-03

### Fixed

- **`claim_due_jobs()` now self-heals null `next_run_at` on enabled jobs.** Sanitized deploys (typical disaster-recovery flow: snapshot live → strip runtime fields → write to source-of-truth → re-deploy a clean jobs.json) leave every enabled job with `next_run_at=null`. The original due-check inside `claim_due_jobs()` short-circuited on `if not nra: continue`, so jobs sat silent forever after a fresh deploy until something external (e.g. a `seed-cron-plus.py` workaround) wrote real timestamps. This was the same gotcha as the legacy Hermes built-in cron — fixing it here removes the need for any external seeder.
- Fix: a Phase-1 self-heal pass runs at the top of `claim_due_jobs()`'s `locked_modify` callback. For every enabled job with null `next_run_at`, it computes `compute_next_run(schedule)` and writes the result. The freshly-computed timestamp is almost always in the future, so the just-healed job falls through Phase 2 (the actual due-check) unclaimed this tick — but is correctly picked up on the tick at-or-after the new `next_run_at`. Disabled jobs are intentionally left alone (their null `next_run_at` is by-design when paused).
- `get_due_jobs()` deliberately does NOT heal (preserves its read-only contract). Docstring updated to call this out — callers using it for inspection will see an empty result for newly-deployed jobs until the first tick claim heals them. Use `claim_due_jobs()` if you need atomic heal-and-claim semantics.
- Regression tests: `test_claim_due_jobs_self_heals_null_next_run`, `test_claim_due_jobs_does_not_heal_disabled_jobs`, `test_get_due_jobs_does_not_heal` in `tests/test_scheduler.py`.

## [v0.1.1] — 2026-05-03

### Fixed

- **Inner ticker spawned inside runner subprocesses.** When `runner.py` boots Hermes' agent runtime, the plugin loader walks every enabled plugin and calls `register()`. cron-plus' `register()` would then start a fresh daemon ticker thread *inside* the short-lived runner subprocess. That inner ticker competed for the tick lock, logged noisy `cron-plus ticker started` lines on every fired job, and (under load) could claim and spawn additional due jobs as grand-children of the runner before it exited — observed in production: a source-quality-backfill subprocess spawned with PPID = active raw-backfill runner instead of the gateway. The PID-file idempotency check prevented double-execution but the process tree was wrong and the lock contention was real.
- Fix: `_spawn_job_subprocess` now sets `CRON_PLUS_DISABLED=1` in the runner subprocess's env. The existing `_start_ticker_thread` short-circuit picks it up and skips spawning the redundant ticker. Regression test `test_spawn_disables_inner_ticker` asserts the env var is set on the Popen call.

## [v0.1.0] — 2026-05-02

Initial release.

A subprocess-per-job cron scheduler plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent). Designed as an alternative to the built-in scheduler for projects where workdir-bearing job serialization causes triggered-job starvation. See [`README.md`](./README.md) for install + usage and [`WHY.md`](./WHY.md) for the production-side rationale.

### Features

**Scheduling**
- Daemon ticker thread spawned at gateway boot via `register(ctx)`. Default 60s tick interval, configurable via `CRON_PLUS_TICK_INTERVAL_S` (clamped to `[5, 3600]`).
- Three schedule kinds: standard 5-field cron expressions (croniter), interval shorthand (`30m`, `2h`, `1d`), and one-shot (`once:<ISO>`) with auto-disable after firing.
- `cron-plus` CLI: `list`, `show`, `run`, `pause`, `resume`, `rm`, `tick`, `create`. Available as `hermes cron-plus <sub>` inside agent contexts; for clean-shell access run the CLI module directly.

**Execution**
- Each due workdir-bearing job runs in its own Python subprocess via `Popen` (fire-and-forget). True parallelism — scheduler tick returns in <1 second regardless of how many or how long the spawned jobs run.
- Each subprocess has its own `os.environ`, so the `TERMINAL_CWD` pollution problem that forces Hermes' built-in scheduler to serialize workdir jobs is structurally absent.
- Atomic claim under a single jobs lock (re-verify enabled + not running, advance `next_run_at`, return claimed list) eliminates the snapshot-then-spawn race for jobs removed or paused mid-tick.
- Read-modify-write operations on the job store run under a single exclusive lock (`locked_modify(fn)` helper) so concurrent CLI / tick / runner updates can't lose changes.

**Idempotency**
- PID file per running job, JSON `{pid, started_at}`. PID-reuse defense compares OS-reported process create_time against the recorded `started_at`. Cross-platform via `psutil` (preferred) → Linux `/proc` → `ps -o lstart=` fallback chain.
- `cron run <id>` triggers set `next_run_at = now - 1s` so the next tick that samples `now` reliably picks up the triggered job (avoids the millisecond-scale race the built-in scheduler suffers from).
- `trigger_job()` refuses to re-trigger if the job's previous subprocess is still alive — duplicate-trigger pile-ups don't fire as concurrent sessions.
- If subprocess spawn fails, the runner kills the just-spawned child if PID file write fails (so the next tick can re-spawn cleanly).

**Delivery**
- Hands delivery off to upstream Hermes' `cron.scheduler._deliver_result`. Inherits every platform Hermes supports (Telegram with topic targets, Slack, Discord, Matrix), `origin`-chat delivery, per-job target syntax (`telegram:<chat>:<thread>`), comma-separated multi-target dispatch, MEDIA: attachment extraction, and config-driven response wrapping.
- Honors the `[SILENT]` marker — agent suppresses delivery by responding with exactly `[SILENT]`.
- Agent-success and delivery-success tracked separately. `last_run_success` reflects only the agent run; `last_delivery_error` is set when delivery fails. CLI renders `⚠ delivery failed (…)` distinctly from `✓`.

**Compatibility**
- Compatibility check at plugin load — verifies required Hermes internals (`cron.scheduler.run_job`, `cron.scheduler._deliver_result`) are importable. Logs `cron-plus DISABLED: <missing symbols>` and refuses to start the ticker if upstream renames or removes either.
- Tested against Hermes Agent ≥ v0.11.

**Operational**
- Per-job log file at `~/.hermes/logs/cron-plus/<job>-<ts>.log` — full subprocess stdout+stderr.
- Output archive at `~/.hermes/cron-plus/output/<id>/<ts>.md` for every run, regardless of delivery target — recoverable trail when delivery fails.
- Path-safe log filenames: job names with `/` or `..` are sanitized to `[A-Za-z0-9._-]` with length cap; resolved log path verified inside `LOG_DIR`.
- Gateway restart leaves running runner subprocesses orphaned (`start_new_session=True`) — they survive to completion and clean up their own PID files.
- Migration script (`migrate.py`) copies jobs from `~/.hermes/cron/jobs.json` to `~/.hermes/cron-plus/jobs.json`, preserving job IDs and all upstream fields (`origin`, `context_from`, `skills`, `enabled_toolsets`, `model`, `provider`, `base_url`, `repeat`, `schedule_display`).

### Tests

- 60 tests across `tests/test_jobs.py`, `tests/test_scheduler.py`, `tests/test_backports.py`, `tests/test_review_fixes.py`, `tests/test_round3.py`.
- Cron-schedule tests `pytest.importorskip("croniter")` so a bare `pytest -q` shows skips (with reason) rather than failures when `croniter` is missing. `pip install -e ".[dev]"` installs `croniter` + `PyYAML` + `pytest`.

### Documentation

- [`README.md`](./README.md) — install, CLI, migration, environment variables, architecture, troubleshooting, operational notes, trust & security model, manual end-to-end smoke test.
- [`WHY.md`](./WHY.md) — production-side rationale, the four underlying defects in Hermes' built-in scheduler that motivated this plugin, alternatives considered, "should you use this?" decision section.
- [`docs/UPSTREAM_HERMES_CRON_BUG_REPORT.md`](./docs/UPSTREAM_HERMES_CRON_BUG_REPORT.md) — bug-report-shape detail with line-numbered root causes, reproduction steps, suggested upstream fixes, and test cases. Drafted to be filed at NousResearch/hermes-agent.
