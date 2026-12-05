# Status

## Done

- Read README.md and AGENTS.md; this status file was absent and is now created.
- Added docs/DESIGN.md covering architecture, data model, collector contracts,
  alert rules, synthetic fixture testing and dependencies; the amended plan now
  contains 20 acceptance milestones.
- Added a standard-library package skeleton with five CLI subcommands, module
  execution and console entry-point metadata. Commands explicitly report that
  they are not implemented; help is usable.
- Added synthetic example configuration and one CLI smoke test covering help and
  every command stub. Replaced the placeholder gate with unittest discovery and
  Python syntax compilation.
- Verified `./check.sh` on Python 3.12.3: one smoke test passed, including all
  five subcommands, and syntax compilation passed.
- Completed milestone 2: `labwatch/config.py` loads TOML into frozen dataclasses
  with immutable tuples; rejects unknown/missing keys, incorrect types, duplicate
  IDs, invalid intervals/percentages/URLs, and unconfigured alert references.
- Added explicit Proxmox storage-pool and backup-job declarations to the example
  so its alert entities can be validated. Local ZFS entities use `zfs/<pool>`.
- External secret references are lazy: `SecretFile.read()` reads on demand without
  caching, reports unreadable/missing/invalid files by path, and suppresses content
  in diagnostics. Relative paths resolve beside the configuration file.
- Added optional `--config` before or after a subcommand; supplied config is
  validated before the existing stub response. Configuration errors exit with
  status 2. Stubs do not read secrets or execute operations.
- Added synthetic TOML/text fixtures and configuration tests covering validation,
  immutability, secret loading and safe errors, plus CLI behavior.
- Verified milestone 2 with `./check.sh`: all 18 tests and syntax compilation
  pass on Python 3.12.3.
- Closed the three design gaps: stale/failed telemetry alerts in the monitoring
  family and an independent external dead-man heartbeat; per-task/per-guest backup
  size and historical guest state with weekly stopped-volume reporting; and a
  planned 28-day synthetic demo dataset plus offline replay to fake ntfy.
- Extended configuration only with `data_stale` (`max_age_seconds`),
  `collection_failed` (`consecutive_failures`) and `backup_stopped_share`
  (`threshold_percent`). New kinds validate their parameters and configured
  source/entity/job references, including disabled-source rejection.
- Added optional frozen heartbeat config with HTTPS validation and a lazy optional
  token-file reference. Missing configuration defaults off; example delivery is
  explicitly disabled. No heartbeat transport or new CLI behavior was implemented.
- Updated synthetic fixtures and config tests for new kinds, boundary values,
  invalid references, optional/disabled heartbeat and safe lazy token loading.
- Verified the gap/config amendment with `./check.sh`: all 24 tests and syntax
  compilation pass. `git diff --check` is clean; no dependencies were added.
- Completed milestone 3: immutable raw envelopes, normalized scalar observations,
  structured error codes and per-source collection results with success/partial/
  failed outcomes, expected/received entity coverage, UTC times and provenance.
- Added collector, clock, HTTP transport and subprocess runner protocols plus a
  frozen context carrying validated config and injected I/O. Fixed clocks and
  explicit per-source sequence numbers produce deterministic envelope metadata.
- Added strict ordered fixture HTTP/command replay from a new synthetic manifest.
  Responses include HTTP success/down status, command success/nonzero exit and
  typed timeouts. Unexpected or unconsumed I/O fails explicitly; no live fallback
  exists. Manifest command arguments remain a sequence, never a shell string.
- Raw captures exclude request metadata, strip credential fields and redact known
  request secrets, including echoed values. Constructor-only secrets are not
  serialized. Invalid credential-bearing text is withheld; safe malformed text
  remains available as evidence. Error records contain codes, not exception text.
- Added offline tests for protocol injection, deterministic metadata, UTC and
  provenance checks, source outcomes, strict replay and credential exclusion.
  Tests block live socket/subprocess operations. No concrete collector was added
  in milestone 3.
- Verified milestone 3 with `./check.sh`: all 35 tests and syntax compilation
  pass; `git diff --check` is clean. No new dependencies or installations.
- Completed milestone 4: a stateless Proxmox collector issues exactly one injected
  GET for each configured node's status, QEMU, LXC and storage inventory endpoints.
  It reads the full PVEAPIToken authorization value lazily once per collection call
  and retains no credentials on the collector. No tasks, backups or writes occur.
- Added pure parsers returning typed observations with byte quantities, CPU
  percentages, guest states and storage availability. Invalid JSON, required-field
  failures and impossible values produce INVALID_RESPONSE; 401/403 produce
  AUTHENTICATION; other non-200 responses produce HTTP_STATUS. Transport failures
  retain their typed codes. Missing configured guests/pools produce INCOMPLETE.
- Source coverage tracks each endpoint independently. Failed endpoints/nodes keep
  successful observations from the rest; invalid inventory rows do not claim
  complete coverage. Stopped guests with absent runtime metrics retain unknowns.
- Added hand-written synthetic API responses and offline tests for parsing,
  multiple nodes, partial/failure outcomes, lazy credential rotation and redaction
  from envelopes, observations, errors and repr. No live requests are made.
- Generalized the motivating incident description and replaced its quoted figures
  with clearly made-up demo values: an 87% pool, 36-hour staleness and 720 GiB of
  weekly backups with 55% stopped volume (216 + 180 GiB stopped; 324 GiB running).
- Verified milestone 4 with `./check.sh`: all 46 tests and syntax compilation
  pass; `git diff --check` is clean. No dependencies were added or installed.

## Next

- Implement milestone 5: Proxmox task history and backup inventory using synthetic
  recorded responses. The Proxmox collector is not yet wired to CLI execution.
- Follow the remaining small tasks in docs/DESIGN.md; the remaining collectors,
  storage, checks, forecasting, rule evaluation, delivery, reporting and timers
  are not implemented. Backup volume extraction/aggregation, heartbeat delivery,
  the synthetic multi-week demo dataset and `labwatch demo` are also planned only.

## Blocked

- No blocker for configuration, collector contracts or source-based tests; no new dependencies or
  installations. Only Python's standard library is used in this milestone.
- Storage will require coordinator-provided `duckdb` and a pinned version.
  Packaging uses `setuptools>=68`; building/installing the console command is
  deferred to the coordinator. The current gate needs neither dependency.
