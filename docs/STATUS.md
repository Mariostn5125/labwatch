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
  and retains no credentials on the collector. Milestone 4 added no task/backup
  collection or writes.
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
- Completed milestone 5 through `ProxmoxCollector(history=TaskHistory(...))`.
  The caller supplies a UTC start and optional per-node `TaskCursor` values;
  inventory-only calls remain compatible. History adds one cluster backup-job
  query, bounded task pages and an archive-boundary probe per configured node.
- Task queries use the later of the requested start and cursor minus bounded
  overlap, with a fixed upper time and page cap. Raw pages remain intact; task
  observations deduplicate by source task ID. Completed evidence supersedes stale
  pending copies; contradictory copies become unknown and invalidate coverage.
- Pending, success, failure and unknown results remain distinct. Neither an OK
  string without an end time nor a conflicting running status counts as success.
  Cursor proposals are withheld for incomplete scans and pending/unknown tasks.
- Backup inventory preserves enabled state, schedule and target selection.
  Attribution requires explicit source job metadata or `TaskJobBinding` evidence;
  VM/schedule similarity is not proof. Missing or ambiguous identities remain
  unknown and prevent claiming complete coverage for affected configured jobs.
- Task/job coverage describes only the actually queried interval. A retained
  archive record at/before its start plus completed pagination is required to
  establish the boundary. Quiet history and retention loss cannot otherwise be
  distinguished: empty or truncated evidence reports unknown coverage, never a
  missing backup. Failed pages retain earlier task observations in a partial result.
- Added hand-written synthetic job/task responses and offline tests for overlap,
  repeated pages, cursor limits, task states, mappings, retention, multi-node
  coverage, failed requests and credential exclusion. No new dependencies.
- Verified milestone 5 with `./check.sh`: all 63 tests and syntax compilation
  pass; `git diff --check` is clean.
- Completed milestone 6 through
  `ProxmoxCollector(history=TaskHistory(...), backups=BackupEnrichment(...))`.
  The new `proxmox_backups` module separates pure log/metadata parsers and
  attribution from injected HTTP I/O. Enrichment requires history; inventory-only
  and history-only callers keep their existing request behavior.
- Enrichment reads bounded, numbered task-log pages and backup content metadata
  once per configured storage pool on nodes with backup tasks. Repeated log lines
  deduplicate; conflicts, gaps, page limits, malformed responses and failed
  requests yield partial source outcomes while retaining other task results.
- `backup_artifact` observations feed the planned `backup_artifacts` table with
  stable task/guest/archive identity and raw task, size and state evidence links.
  Exact archive identity associates metadata; guest/time similarity alone does
  not. Conflicting metadata or repeated ambiguous guest sections stay unknown.
  Parent totals are ignored and never become additional guest artifacts.
- Byte sizes are integers, with archive/logical basis, source units and explicit
  unknown reasons. Exact metadata takes precedence over rounded log sizes;
  transfer-only counters never substitute for artifact size. Zero remains known.
  `volume_category` separates successful, partial (failed/pending) and unknown
  measurements; later aggregations must filter it and keep size bases separate.
- State prefers explicit preflight task evidence before backup mode/actions;
  temporary stop-mode transitions do not establish an already switched-off guest.
  Otherwise caller-supplied historical guest observations must match source,
  node, kind and ID, precede backup start and satisfy `quality.max_age_seconds`.
  Stale, later, future, ambiguous and unavailable evidence remains unknown with
  a reason; current inventory is never substituted for past state.
- Log timestamps with explicit offsets normalize to UTC. Local timestamps are
  anchored only when one consistent offset in 30-minute steps within +/-14 hours
  places all local guest start/end times inside the task listing's UTC window,
  preserving start/end order. Ambiguous or inconsistent offsets and missing or
  invalid task bounds leave times unknown with explicit reasons. The collector's
  timezone is never consulted. Incomplete logs cannot establish preflight state
  or successful volume. Guest and parent-task times remain separate.
- Added hand-written synthetic multi-guest, failed-container and PBS responses,
  plus 21 offline tests for attribution, provenance, sizes, state boundaries,
  partial collection, pagination and credential redaction. Tests block live
  sockets and subprocesses; authentication is still read once per call and never
  retained in results or collector repr. No new dependencies or installations.
- Verified milestone 6 with `./check.sh`: all 84 tests and syntax compilation
  pass; `git diff --check` is clean.
- Completed the milestone 6 log-format robustness follow-up: local wall times
  remain separate until attribution can anchor them using the task's epoch-derived
  start/end bounds. Artifact observations record timestamp failure reasons and
  the inferred offset; the existing offset-aware path remains usable unchanged.
- Size parsing accepts B, decimal KB/MB/GB/TB and binary KiB/MiB/GiB/TiB, with
  decimals and optional spacing. Conversion uses exact integer/rational arithmetic,
  retains source units and rejects fractional bytes. Exact metadata still wins
  over log sizes; zero and missing sizes remain distinct.
- Added hand-written local-time/compact-size and offset-aware/binary-size fixtures
  and eight tests covering every supported unit/spacing, all permitted offsets,
  date crossings, ambiguous/inconsistent anchoring, task-wide corroboration,
  missing bounds, metadata precedence and historical-state safeguards.
- Verified the robustness fix with `./check.sh`: all 92 tests and syntax
  compilation pass; `git diff --check` is clean. No new dependencies or installs.
- Completed milestone 7: `ZFSCollector` issues one injected
  `zpool list -Hp -o name,size,alloc,free,health <configured pools>` command with
  a fixed argument sequence, no shell and no retries. Timeout defaults to 10
  seconds; caller overrides must be positive and at most 300 seconds.
- The pure ZFS parser emits `pool_status` observations under `source/zfs` with
  `zfs/<pool>` entity/canonical IDs, exact integer total/used/available bytes,
  usage percentage and health. DEGRADED and FAULTED are valid health readings,
  not collection errors. Local pool identities remain separate from Proxmox.
- Missing configured pools yield INCOMPLETE. Malformed rows, nonnumeric/negative
  or out-of-range bytes, zero capacity, inconsistent allocated/free totals,
  unknown health, duplicate pools and unexpected rows yield INVALID_RESPONSE.
  Valid pools survive independently; missing/invalid pools get no invented data.
- Unavailable commands preserve COMMAND_NOT_FOUND; timeouts preserve TIMEOUT.
  Nonzero exits yield COMMAND_FAILED while retaining any valid stdout rows as
  partial results. Raw envelopes retain sanitized stdout/stderr, exit status and
  elapsed time; typed errors reference raw evidence without exception text.
- Disabled ZFS does no I/O and records a skipped envelope with no expected pools
  or observations; orchestration must exclude disabled sources from freshness
  checks. Enabled configuration with no pools reports INCOMPLETE without invoking
  an unrestricted pool listing.
- Added hand-written synthetic ZFS command output and 15 offline tests for
  parsing, precision, coverage, unhealthy pools, failure modes, timeout bounds,
  stable metadata and disabled behavior. Tests block live commands, network I/O
  and secret reads. No model changes, dependencies or installations were needed.
- Verified milestone 7 with `./check.sh`: all 107 tests and syntax compilation
  pass; `git diff --check` is clean.
- Completed milestone 8. `GPUCollector` issues one fixed `nvidia-smi` CSV query
  through the injected runner. The timeout defaults to 10 seconds and accepts
  overrides up to 300 seconds. Disabled collection records a skipped envelope
  without invoking the runner.
- The pure GPU parser emits `gpu_samples` under `source/gpu` with UUID-based
  entity IDs and integer byte counts converted from MiB. `[N/A]` and
  `[Not Supported]` yield null fields with `not_available` and `not_supported`
  reasons. Zero measurements remain valid where the metric allows zero.
  Malformed rows, duplicate UUIDs and impossible measurements yield
  `INVALID_RESPONSE` while preserving valid samples from other devices.
- A standalone `No devices were found` message in stdout, or in stderr when
  stdout is blank, records a successful empty inventory regardless of exit
  code. Blank output from a successful command yields `INCOMPLETE`. Unavailable
  tooling and timeouts yield `COMMAND_NOT_FOUND` and `TIMEOUT`. Other nonzero
  exits yield `COMMAND_FAILED` with a partial outcome if usable rows survive.
  The raw envelope retains sanitized stdout, stderr, exit code and elapsed time.
- ZFS now accepts allocated plus free bytes below pool capacity. Usage remains
  allocated bytes divided by pool capacity. Zero capacity and totals above
  capacity still fail validation.
- Verified the GPU collector and ZFS fix with `./check.sh`. All 121 tests and
  syntax compilation passed. The new tests use hand-written synthetic fixtures
  and block live subprocesses and network access. No dependencies were added.
- Completed milestone 9. `HTTPCollector` sends one unauthenticated GET per
  configured service using the injected transport and configured HTTP timeout.
  Probe requests disable redirects and set a 16 KiB response limit. The initial
  status is compared with the configured expected status, including 3xx.
- The collector emits `service_samples` under `source/http` keyed by service ID,
  with expected and actual status, latency in milliseconds, health and error code.
  Status mismatches, timeouts, TLS errors, DNS errors, connection errors and
  oversized responses are valid down observations. Responses use transport
  latency, while failures raised by the transport use elapsed time measured
  with the injected clock.
- Raw evidence includes probe metadata and response size when available. It
  includes neither response bodies nor headers. A probe that cannot be evaluated
  records a collection error, and samples from other services remain available.
  An empty service list records an explicit skip and performs no requests.
- Verified milestone 9 with `./check.sh`. All 130 tests and syntax compilation
  passed offline. No dependencies were added.
- Completed milestone 10. `RawStore.start_run` holds a nonblocking data-directory
  lock while `RawRun.write_result` appends DuckDB Parquet files. Files are
  partitioned by source and UTC collection date. Part numbers are scoped to a
  source within a run. Only sanitized envelope fields are stored, including the
  schema version.
- Raw files are synced in the destination directory and published by an atomic
  Linux rename that rejects existing destinations. `RawStore.raw_files` lists
  published Parquet files. The run manifest records expected collectors, outcomes
  and planned and completed parts. Manifest reads recover published parts after
  an interruption between the Parquet rename and the manifest update. Call
  `RawRun.finish` to record the final run outcome.
- Pinned the coordinator-provided `duckdb==2.0.1`. `./check.sh` prefers the local
  virtual environment, falls back to `python3`, and fails clearly when DuckDB is
  unavailable. All 140 tests and syntax compilation passed offline. A separate
  invocation without the virtual environment confirmed the missing-DuckDB error.
- Completed milestone 11. `labwatch.pipeline.collect` runs the enabled collectors
  with injected I/O, persists successful, partial and failed source results, and
  refreshes analytics. A raised collector exception produces a failed source
  record with a structured error code, and the remaining collectors continue.
  Proxmox history and enrichment use caller-supplied options. Enrichment can use
  persisted guest samples as historical state evidence.
- The raw store preserves the original response envelopes and adds versioned
  Parquet records for run boundaries, source coverage, errors and observation
  context. These records support standalone replay without the run manifest.
  Earlier envelope-only files recover telemetry where the captured evidence
  suffices. Earlier manifests can identify an interrupted run that published no
  raw evidence.
- `labwatch.rebuild.rebuild` replaces the ten clean tables and weekly backup
  volume in one transaction. Raw record IDs identify evidence, and deterministic
  deduplication retains the latest known task state. Weekly volume uses task
  completion, separates size bases and unknown values, and uses proven job
  coverage intervals. Callers can supply a UTC window or use the seven complete
  UTC days preceding the latest recorded run date.
- Verified milestone 11 with `./check.sh`. All 147 tests and syntax compilation
  passed offline. Replay tests compare every table, including after copying
  raw files without manifests and adding duplicate Parquet files. Tests also
  cover rollback, partial evidence, exception isolation and backup provenance.
- Completed milestone 12. Configured loads replace `quality_results` in the
  rebuild transaction. Validation excludes invalid evidence before deduplication
  and weekly aggregation. Usable observations include explicit service-down
  probes and failed backup tasks. Collection results and quality diagnostics
  remain available for monitoring.
- Quality checks cover blank datasets, missing configured entities, staleness,
  gaps between valid samples, future timestamps beyond 60 seconds, invalid
  metrics and field consistency. Freshness and gaps use the older of collection
  and source observation time. Disabled sources are excluded. Incomplete backup
  coverage, latest partial or failed collections, and unfinished runs older
  than one collection interval produce diagnostics.
- `labwatch check --config` rebuilds from raw evidence, prints sorted diagnostics,
  and returns 0 for a clean load, 1 for quality or operational failures, and 2 for
  invalid configuration or usage. The check and collection refresh use an
  injectable clock. Later readers can use `labwatch.quality.load` to refresh
  usable tables and access the diagnostics from the same load.
- Closed the milestone 11 weekly-volume test gap. Null guest state contributes
  to unknown-state bytes. Tests reconcile stopped, running and unknown volumes
  by size basis and verify that coverage must span the entire window.
- Verified milestones 11 and 12 with `./check.sh`. All 158 tests and syntax
  compilation passed offline. No dependencies were added.
- Completed milestone 13. `labwatch forecast --config` refreshes the
  quality-checked telemetry and replaces the `forecasts` snapshot in DuckDB.
  Each configured Proxmox and enabled local ZFS pool keeps its own series.
  Evidence time uses the older of collection and observation time, and replayed
  timestamps count once.
- Forecasts fit UTC daily medians from the latest capacity segment in the rolling
  window. Coverage measures occupied collection-cadence slots across that segment,
  with 80% required for a fit. The fitted rate is anchored to the latest usable
  sample. A fresh full pool reports its sample time even with too little history
  for regression. The no-date reasons are `insufficient_data`, `stale`,
  `not_growing` for flat or declining series, and `out_of_range` for dates beyond
  the supported timestamp range.
- The sorted CLI summary includes confidence, fit statistics, daily point count,
  span, cadence coverage and the unchanged capacity and workload assumptions.
  It counts decreases in daily medians and residuals above three standard
  deviations and one byte. Both stay in the fit. Configuration errors return 2,
  operational failures return 1, and completed estimates and named outcomes return 0.
- Added synthetic tests for exact fill dates, UTC medians, capacity changes,
  confidence boundaries, insufficient coverage, stale replay, quality exclusions,
  pool identity, persisted snapshots and CLI exits.
- Updated the CLI smoke tests for the implemented forecast command. `forecast`
  requires `--config`, with the same missing-option message format as `check`.
  Both option positions run a forecast against synthetic configuration.
- Verified milestone 13 with `./check.sh`. All 170 tests and syntax compilation
  passed offline. No dependencies were added.
- Completed milestone 14. `labwatch.alerts.run` refreshes the quality-checked
  tables for the report week and evaluates all seven domain rules using the
  persisted forecast snapshot. `evaluate` reads an existing quality load.
  Stale, missing, and ambiguous evidence yields rule diagnostics alongside
  the load's quality results.
- Backup absence requires fresh enabled-job inventory and continuous coverage
  of the inclusive lookback interval through the evaluation instant. A task
  query that ends before evaluation leaves the interval incomplete, which
  later pipeline wiring will need to account for.
  Stopped-volume evaluation uses the preceding seven complete UTC days,
  combines all guests of the job on one size basis, and requires complete
  coverage with known successful artifact sizes and states.
- Domain incidents use stable keys based on canonical entity and problem family.
  They include sorted triggering rule IDs, observed values, evidence times,
  and the maximum contributing cooldown.
- Verified milestone 14 with `./check.sh`. All 187 tests and syntax compilation
  passed offline. Tests cover each rule's boundaries, grouped incidents,
  coverage gaps, ambiguous evidence, and raw replay with persisted forecasts.
  No dependencies were added.
- Completed milestone 15. Monitoring rules group stale source and entity
  evidence with consecutive collection failures in one incident per enabled
  source. Configured entities and collector stream coverage each contribute
  to source freshness. First-expected timestamps survive analytics rebuilds
  and restarts, including when no valid samples have arrived.
- Monitoring reads validated samples and persisted collection outcomes even
  when the load reports quality errors. A complete valid result resets a
  source's failure streak. An explicit service-down probe remains valid, and
  an unfinished run does not increment the count.
- Fixed milestone 14 backup-failure freshness. A failed weekly backup stays
  active while complete task-query coverage for its job is current and the
  failure is still the latest completed execution.
- Verified with `./check.sh`. All 196 tests and syntax compilation passed
  offline. No dependencies were added.
- Completed milestone 16. `labwatch alert --config` refreshes and evaluates
  telemetry, then sends due incidents to ntfy under the same data-directory
  lock. It returns 0 after successful or suppressed delivery, 1 for delivery
  or operational failures, and 2 for configuration errors.
- The outbox and incident cooldowns live in `state.duckdb`. Messages commit
  before POST and retain their original payload and delivery ID across
  retries, including when a queued incident has cleared. A 2xx commits
  delivery and the group cooldown together. An interruption between acceptance
  and that commit can repeat a message with the same delivery ID.
- Delivery reads the optional bearer token only when a POST is due. Transient
  failures retry with delays from one second up to 30 seconds, subject to the
  configured attempt limit. Other failures stay pending for a later invocation.
  Delivery diagnostics contain safe error codes.
- Verified milestone 16 with `./check.sh`. All 211 tests and syntax compilation
  passed offline. Tests cover grouped monitoring incidents, transient and
  permanent failures, restart, cooldown boundaries, rebuild, incident reopening,
  lock contention, CLI exits, and credential redaction. No dependencies were added.
- Completed milestone 17. `labwatch.heartbeat.deliver` sends an optional HTTPS
  success ping with the run ID and UTC completion time after all required
  stages succeed. It reads the optional token on demand, uses the shared writer
  lock, and returns a typed status and safe failure code. Transient errors use
  bounded retries, and redirects fail immediately.
- Verified milestone 17 with `./check.sh`. All 223 tests and syntax compilation
  passed offline. Tests cover eligible and skipped runs, standalone CLI commands,
  retry and timeout behavior, lock contention, secret redaction, and a simulated
  external checker that detects when pings stop. No dependencies were added.
- Completed milestone 18. `labwatch report --config` renders the previous seven
  complete UTC days to stdout or atomically replaces a Markdown file with
  `--output`. It refreshes quality-checked telemetry and uses the existing
  forecast and incident evaluators under the shared lock. The report includes
  collection and job coverage, availability, GPU activity and delivery counts
  without sending notifications or writing raw data.
- Successful backup totals reconcile to deduplicated guest artifacts within
  each size basis. The report shows missing artifact evidence, unknown sizes and
  states, and failed partial volume separately. The offline fixture exercises the
  720 GiB and 55% stopped case, exact UTC window bounds, and CLI error handling.
- Verified milestone 18 with `./check.sh`. All 231 tests and syntax compilation
  passed offline. No dependencies were added.
- Completed milestone 19. `labwatch collect` uses bounded direct HTTPS with
  system certificate verification, supports configured plain HTTP health probes,
  and runs local telemetry commands with a clean environment and bounded runtime
  and output. Live collection enables task history and artifact enrichment for
  configured backup jobs and reuses cursor evidence from successful collections.
- `labwatch run` calls collect, check, forecast and ntfy alert delivery in order.
  It attempts every stage after earlier failures and hands the aggregate result
  to heartbeat delivery once after the stages release their locks. An unreadable
  telemetry load raises a monitoring incident through the existing outbox.
- Backup absence uses the freshest complete task-query endpoint as the end of
  its coverage window, so the gap between collection and alert evaluation does
  not prevent a decision for a fully covered interval.
- Added hardened systemd templates for 15-minute pipeline runs and Monday UTC
  reports, plus external config, data directory and heartbeat checker setup.
  Offline tests cover stage ordering, lock contention, partial collection,
  failed checks, failed delivery, and disabled heartbeats.
- Verified milestone 19 with `./check.sh`. All 252 tests and syntax compilation
  passed offline. No dependencies were added.
- Completed milestone 20. `labwatch demo` replays 28 days of packaged synthetic
  collector recordings through the scheduled pipeline with an injected UTC
  clock, offline delivery, and heartbeat disabled. It retains the Markdown
  report, recorded ntfy attempts, and replay data in an isolated output directory.
- Demo tests reproduce the 87% pool, 36-hour stale service source, failed backup,
  and 720 GiB weekly total with a 55% stopped-guest share. They exercise task
  deduplication, notification retry and cooldown, output repeatability, and
  replay with sockets, subprocesses, and secret file access blocked.
- Added optional PEM trust files for Proxmox and HTTPS probes while retaining
  certificate and hostname verification. Scheduled exceptions now report
  their class names. Added offline tests for both review fixes.
- Verified milestone 20 with `./check.sh`. All 263 tests and syntax compilation
  passed. The built wheel contains the demo config and manifest.

- Completed offline adversarial testing across collectors, redaction, storage
  failures, alerts, forecasts, CLI validation, and demo isolation. Findings and
  regression tests are listed in [ADVERSARIAL.md](ADVERSARIAL.md).
- Monitoring expectations now survive a deleted analytics database. Corrupt
  analytics raises a dataset incident, and a report identifies corrupt delivery
  history. Delivery uses a persisted clock watermark and bounds grouped
  messages. Interrupted sends retain their delivery ID.
- cProfile measured 71.25 s before and 11.67 s after for a single demo.
  Analytics rebuilds fell from 113 to 29. Each step shares one snapshot,
  and staging batches rows. The original Markdown report, fake notification
  JSON, run manifests, decoded Parquet, and rows in all original DuckDB tables
  matched.
- Unprofiled demo runs took 65.71–65.97 s before and 10.82–10.91 s after.
  The demo test module took 131.77 s before and 22.03 s after, including both
  replays used to check repeatability.
- The full `./check.sh` gate printed `OK` after 66.25 s wall time.
  All 282 tests and syntax compilation passed without new dependencies.
- The weekly report now ranks stopped guests by recorded backup bytes, lists
  partial stops and unknown states, and estimates savings for the displayed
  guests. The demo shows 396 GiB in potential savings and a projected 0% stopped
  share from its 720 GiB week with 55% stopped volume.
- Added separate `allow_private_http` opt-ins for ntfy and heartbeat. HTTP
  delivery requires a private or loopback IP literal. Both transports use
  status-only responses and keep credentials out of diagnostics. Documented
  the cleartext token risk and added offline config and delivery tests.
- Verified the private HTTP opt-in with `./check.sh`. All 292 tests and syntax
  compilation passed. No dependencies were added.

- Fixed two findings from the first PVE 9.2 live collection with synthetic
  regressions: public token identities and UPIDs survive redaction, while the
  secret and full Authorization value remain excluded from outputs; scheduler
  backups can map to a unique enabled node-compatible calendar job.
- Added `schedule` mapping, a conservative calendar parser, validated optional
  Proxmox IANA time zone (UTC default), and configurable start tolerance
  (30 minutes default). Reports distinguish schedule inference from explicit
  identity. Tests cover DST changes, daily/weekly calendars, manual runs,
  ambiguity, unsupported syntax and complete coverage.
- Updated the example config, mapping design and adversarial findings table.
  `./check.sh` printed `OK`: all 303 tests and syntax compilation passed,
  including secret exclusion and the unchanged demo figures (720 GiB weekly,
  55% stopped share, 396 GiB potential savings). No dependencies were added.

- Added optional external backup reports with bounded HTTP(S) collection,
  strict schema validation, and rebuildable run and guest result tables.
  Configured restore-test failure and freshness rules use the ntfy outbox
  and cooldown. Weekly reports show the latest run for each configured
  endpoint or explicitly show that the window has no valid report.
- Added synthetic tests for disabled collection, valid and malformed payloads,
  endpoint failures, startup grace, age limits, notification grouping and
  sanitization, and weekly output. The demo remains unchanged.

## Next

- The coordinator can install the package and provision the deployment and
  external heartbeat checker.
- Configure the report endpoints and corresponding alert rules during deployment.

## Blocked

- No implementation blockers. Live installation and external checker
  provisioning remain deployment work.
