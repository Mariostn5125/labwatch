# Status

## Done

- Read README.md and AGENTS.md; this status file was absent and is now created.
- Added docs/DESIGN.md covering architecture, data model, collector contracts,
  alert rules, synthetic fixture testing, dependencies and 16 acceptance milestones.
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

## Next

- Implement milestone 3: collector contracts, envelopes and injected fixture I/O.
- Follow the remaining small tasks in docs/DESIGN.md; production collectors,
  storage, checks, forecasting, delivery, reporting and timers are not implemented.

## Blocked

- No blocker for configuration or source-based tests; no new dependencies or
  installations. Only Python's standard library is used in this milestone.
- Storage will require coordinator-provided `duckdb` and a pinned version.
  Packaging uses `setuptools>=68`; building/installing the console command is
  deferred to the coordinator. The current gate needs neither dependency.
