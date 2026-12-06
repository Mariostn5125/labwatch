# labwatch build plan

## Scope and execution

Target Python 3.12. One CLI provides `collect`, `check`, `forecast`, `alert`,
`report`, `run`, and the offline `demo` command. Systemd timers
schedule individual invocations. Run the CLI with `python3 -m labwatch`.
Packaging declares the installed `labwatch` command.

`labwatch run` executes collect, check, forecast, and alert. A separate weekly
timer runs report. Live pipeline commands require an explicit config path such as
`--config /etc/labwatch/config.toml`.
Exit statuses are 0 for successful execution, 1 for operational or quality
failure, and 2 for invalid usage/configuration. Finding and successfully delivering
an alert is successful execution. Partial collection preserves successful results
and records failures before returning 1.

The scheduled runner must attempt `alert` even when collection, quality checks or
forecasting fail; a shell chain that stops at the first nonzero status would hide
monitoring failures. When a stage raises an exception, log its class name as
part of the stage diagnostic. Persist collection outcomes first, evaluate what remains
usable, then return an aggregate failure status. If telemetry storage cannot be
read, use an explicit monitoring incident for that operational failure rather
than report no incidents. A stopped process cannot notify for itself: the external
dead-man heartbeat below covers that case independently of labwatch and its host.

All loading paths run quality validation, including forecast, alert, and report;
running `check` explicitly is also useful for operators. A failed check must not
hide a separately observed service outage or backup failure: downstream commands
evaluate valid evidence and identify unavailable evidence as unknown. Unknown
state is never treated as healthy or as proof of a domain failure. Absence of fresh
valid evidence and recorded collector failures are themselves alertable monitoring
problems, not just report diagnostics.

The motivating incident combines stale dashboard health data, a stopped monitoring
container and disabled collection schedules with storage pressure and substantial
backup volume from switched-off guests. Reproduce these failure modes using
clearly made-up demo data. Valid observations of the pool and stopped guest should
alert independently, missing telemetry should produce a
monitoring alert, and absence of labwatch itself must be detected outside labwatch.
Backup reporting must explain both total volume and its guest-state composition.

## Dependencies and operating requirements

- Python standard library: `argparse`, `tomllib`, `dataclasses`, `typing`, `json`,
  `datetime`, `pathlib`, `uuid`, `hashlib`, `urllib.request`, `ssl`, `subprocess`,
  `statistics`, `math`, `fcntl`, `tempfile`, `os`, `unittest`, and `unittest.mock`.
  These cover parsing, HTTP, typed records, locking, calculations, files, and tests.
- `duckdb`: the only planned third-party runtime dependency. It reads/writes
  Parquet and maintains rebuildable SQL tables. Its version will be selected and
  pinned by the coordinator before the storage milestone. No pandas, NumPy,
  SciPy, PyArrow, requests, or Proxmox client library is planned.
- `setuptools>=68`: the declared packaging/build dependency, used only to build
  the package and console entry point. Source execution and this milestone's gate
  require no third-party package. No installer is needed to run the smoke test.
- Deployment tools: systemd, `zpool` for local ZFS, and `nvidia-smi` for local GPUs.
  The coordinator provisions these tools and the read-only Proxmox API token.
  Tests require none of these tools or a running server.

Do not install or download dependencies during worker tasks. Stop at a milestone
that requires a missing dependency and report its name to the coordinator. The
skeleton intentionally has no runtime dependencies; add duckdb to package metadata
when storage is implemented and its version has been supplied.

## Module layout

```text
labwatch/
  __init__.py          package
  __main__.py          python -m entry point
  cli.py              argument parsing and command dispatch
  config.py           TOML parsing, validation, external secret-file reading
  models.py           typed envelopes, observations, quality results, incidents
  collectors/
    base.py           collector protocol and injected I/O/clock contracts
    production.py     bounded HTTP(S) and local command adapters
    proxmox.py        nodes, guests, storage, tasks, backup job inventory/results
    zfs.py            zpool output parser
    gpu.py            nvidia-smi CSV parser
    http.py           configured service health probes
    reports.py        external backup report collection and schema validation
  store.py            append-only raw Parquet, DuckDB rebuilds, state transactions
  quality.py          per-load freshness, gaps, range and consistency rules
  forecast.py         daily points, linear fit, confidence diagnostics
  alerts.py           typed rules, incident grouping, cooldown and outbox
  notify.py           ntfy HTTP delivery with bounded retries
  heartbeat.py        optional success ping to an external dead-man checker
  schedule.py         frequent pipeline entry point and heartbeat handoff
  report.py           weekly Markdown rendering
  demo.py             deterministic recorded-response replay, fake delivery
  demo_data/          packaged multi-week recordings, replay manifest and expectations
tests/
  fixtures/           hand-written synthetic API bodies and command output
  test_*.py           offline unittest suites
deploy/               systemd service/timer templates
config.example.toml   validated synthetic schema; no working credentials
docs/                 design and current status
```

The package entry points, configuration, collectors, storage, checks, forecasts,
alerts, delivery, reporting, scheduled execution and demo replay have offline tests.
Keep adapters separate from parsers and
calculations so tests can inject time and transport.

## Configuration and collection

`config.example.toml` defines the proposed external configuration, using only
synthetic identifiers and permitted example addresses. Secrets are referenced by
file path, never embedded in the example, command line, fixtures, raw payloads, or
logs. Read deployment credentials only when executing a configured operation.
Validate configuration before opening a network connection or writing data;
reject unknown rule kinds, duplicate IDs, missing fields, invalid intervals,
percentages outside 0–100, and malformed URLs. Require verified HTTPS for the
Proxmox API. Ntfy and heartbeat also require verified HTTPS by default. Service
probes and backup report endpoints may use HTTP. Production HTTP clients connect directly
without following redirects. Bound response sizes, command runtime, HTTP
attempts, and connection timeouts.

`[ntfy]` and `[heartbeat]` each accept the optional boolean `allow_private_http`,
which defaults to `false`. Setting it to `true` lets that section use an `http://`
URL with an RFC 1918 IPv4, IPv4 loopback (`127.0.0.0/8`), IPv6 unique-local
(`fc00::/7`), or IPv6 loopback (`::1`) literal. Hostnames and addresses outside
those ranges are rejected for HTTP. For example, `[ntfy].base_url` can use
`http://10.0.0.5` with the opt-in. HTTP sends any configured bearer token in <!-- privacy-gate: allow -->
cleartext on the LAN. Both delivery clients use the response status to
determine the delivery outcome and discard the response body.

Proxmox, individual HTTPS probes and HTTPS report endpoints accept an optional `ca_file` with a PEM
trust bundle or self-signed server certificate. `ca_file` requires HTTPS.
Resolve relative paths beside the config file. The transport uses that file to
build the SSL context for the request, with certificate and hostname
verification enabled. The system trust store is the default.

Configuration is immutable. Unknown keys and parameters for the wrong alert kind
are errors. Durations and failure counts must be positive integers, not booleans;
percentage thresholds must be finite numbers from 0 to 100. Proxmox storage and
backup rule targets must occur in `proxmox.storage_pools` and `proxmox.backup_jobs`;
guest targets must occur in `expected_running_guests`. Local ZFS pools have IDs
`zfs/<pool>`, distinct from Proxmox's `<node>/storage/<pool>`.

Monitoring source IDs are `source/proxmox` (the required Proxmox configuration),
`source/zfs` and `source/gpu` (only when those collectors are enabled), and
`source/http` and `source/reports` (only when a service or backup report,
respectively, is configured). `collection_failed`
accepts only these source IDs. `data_stale` also accepts configured node IDs,
expected-running guest IDs, Proxmox pool IDs, enabled local ZFS pool IDs, backup
job IDs, service IDs and backup report IDs. Source-wide rules cover discovered entities such as GPUs
without needing individual hardware IDs in config. Invalid or disabled-source
references are rejected at load time. Use distinct IDs for nodes, jobs, services and reports
so an individual monitoring target has unambiguous ownership.

Each optional `[[backup_reports]]` entry sets a unique `id`, a `url` with the
same HTTP(S) validation as a service probe, and optionally `ca_file` and a
positive integer `max_age_hours` (default 192, or eight days). With zero entries
the reports source has no expected collections, alerts or weekly section.

`[heartbeat]` is optional and defaults to disabled when absent. If present it
requires boolean `enabled` and accepts `url`, `token_file`, and `allow_private_http`.
An enabled heartbeat requires a URL. Disabled configuration may omit the URL,
and any supplied URL must still validate. A token reference requires a URL and
uses the same lazy `SecretFile` loader as other credentials. Resolve relative
paths beside the config file. Ntfy and heartbeat URLs reject credentials,
fragments, and query strings. The example explicitly sets `enabled = false` and
supplies a synthetic URL. Only `run` can send the enabled heartbeat.

The collector protocol is conceptually:

```python
class Collector(Protocol):
    def collect(self, context: CollectionContext) -> CollectionResult: ...
```

`CollectionContext` contains a run ID, validated source configuration, an injected
UTC clock, an HTTP transport, and a subprocess runner. `CollectionResult` contains
raw envelopes, parsed observations, and typed errors. Collectors do not write
storage or send alerts. Parsers accept response bytes/text and return typed data
or explicit validation failures. The CLI orchestrator timestamps requests, stores
raw evidence even when parsing fails, validates normalized rows, and refreshes the
clean tables. Transport failures produce error envelopes without invented values.

Collectors cover:

- Proxmox: node status; both VM and container inventory/state; storage capacity
  and usage; paginated task history; configured backup job inventory and completed
  backup task results. Use the read-only token and a bounded overlap since the
  last successful task cursor. Preserve each retrieval in raw data, but identify
  task records by their stable source task ID in clean tables. An unfinished task
  is pending, not successful. Prefer explicit `jobid`/`job-id`/`job_id` or trusted
  task bindings (`job_mapping = explicit`). Without explicit identity, a `vzdump`
  task from `root@pam` with an empty `id` can use `job_mapping = schedule` when
  exactly one enabled backup job in the API inventory matches its node (or all
  nodes) and calendar window. Include unmonitored inventory jobs as candidates
  so they cannot create a false unique match. Manual runs with other users or
  nonempty IDs never acquire a schedule mapping. Conflicting task copies cannot
  acquire one either. Multiple matching jobs are `ambiguous`; absent matches and
  unsupported calendars are `unknown`. An eligible job with an unsupported
  calendar prevents a unique schedule inference. Uncertain candidate jobs have
  incomplete coverage. Reports show schedule and explicit mappings separately.

  Supported calendars are `<dow>[,<dow>...] HH:MM`, `<dow>..<dow> HH:MM`, daily
  `HH:MM`, `daily` (00:00), `weekly` (mon 00:00), and bare `*/N` minute steps
  (1..59, starting at minute zero each hour). Weekdays use lowercase `mon` through
  `sun`; ranges include both ends and may wrap through Sunday. Other syntax is
  unsupported, not approximated. `[proxmox] timezone` is an optional IANA name,
  defaults to `UTC`, and is validated with standard-library `zoneinfo`. Set it
  to the nodes' local zone; nodes collected together must share that zone.
  `schedule_tolerance_minutes` defaults to 30 (integer 1..1440). Task start times
  are UTC epochs; a match requires an actual scheduled instant at or before the
  start, with elapsed time at most the tolerance, inclusive. Nonexistent local
  times during spring DST are skipped; both repeated autumn times are eligible.

  Proxmox token identities (`user@realm!tokenid`) are public task identifiers,
  not credentials. Preserve UPIDs, user fields and other identifiers. Redact the
  configured token secret and full Authorization value wherever echoed, including
  strings containing the secret; continue dropping credential fields and
  withholding header-like credential text. Token-name suffixes inside identities
  must not be interpreted as credential field names.

  Report gaps if server retention cannot cover the
  requested history. Missing backups require an expected job and complete query
  coverage; an empty response alone is insufficient.
  Also retrieve available task details/backup metadata identifying each task's
  guest artifacts and their sizes. Retain source units and size basis, normalize
  to integer bytes, and never substitute guest disk capacity for backup size.
  Collect guest-state evidence at or before backup start; task metadata is usable
  only if it explicitly describes that time. A stopped backup mode may briefly
  stop a running guest, which must not be mistaken for an already switched-off
  guest. If historical state cannot be established, store unknown rather than
  joining to today's guest inventory.
- ZFS: invoke local `zpool` through a fixed argument list requesting numeric
  capacity, allocated, and free bytes plus health. No shell interpolation. Parse
  synthetic recorded stdout, stderr, and exit status; distinguish absent tooling
  from an unhealthy pool. Remote ZFS execution is outside the initial scope.
- GPU: invoke local `nvidia-smi` with a fixed CSV query and units suppressed for
  GPU ID, utilization, memory usage/total, temperature, and power. Unsupported
  values become null with a reason; absence is distinct from zero utilization.
- HTTP: probe the configured service list, recording expected versus actual
  status, elapsed milliseconds, and timeout/TLS/connection errors. Do not store
  arbitrary response bodies. An explicit failed probe is an observation of down;
  no recent probe is unknown.
- Reports: issue one unauthenticated GET per configured endpoint with the runtime
  HTTP timeout and a 64 KiB response limit. Store the response in a sanitized
  raw envelope. Accept only complete `homelab.backup.report/1` objects with
  `restore-test` or `offsite` jobs, UTC `Z` start and finish timestamps, a boolean
  `ok`, and typed guest or repository results. Result status is `ok`, `failed`,
  or `stale`. Error text is nullable and limited to 200 characters on one line.
  Malformed reports are invalid. Non-200 HTTP responses, timeouts, and
  connection failures leave the report unavailable with a typed collection error.

## Data model and storage

All timestamps are timezone-aware UTC. Byte quantities are integers, percentages
are explicitly 0–100, and durations are seconds unless a column says otherwise.
Use stable configured source/entity IDs; display names may change. Proxmox and ZFS
pool observations remain distinct unless config explicitly maps them to a common
canonical pool ID, with one authoritative source for forecasting. Never sum two
views of the same pool or silently mix their capacity definitions.

Raw data lives outside the repository at
`data_dir/raw/source=<source>/date=<UTC-date>/<run-id>-<part-id>.parquet`.
Each completed collection appends new immutable files. Write a temporary file,
flush it, and atomically rename on the same filesystem; readers ignore temporary
files. Never replace an existing raw file. Persist a run manifest with expected
collectors and completed parts so a crash or partial run remains visible.

| Table | Identity and key columns | Meaning |
| --- | --- | --- |
| raw_envelopes (Parquet) | record_id, schema_version, run_id, source_id, collector, entity_id, collected_at, observed_at, payload_json/text, parse_status, error_code | Original telemetry body/output, without request authorization or secrets; collection time always present, source time optional |
| collection_runs | run_id, started_at, completed_at, expected_collectors, outcome | Distinguishes empty, partial, failed and complete runs; manifests survive collector errors |
| collection_results | run_id, source_id, started_at, completed_at, expected_entities, received_entities, outcome, error_code | Per-source success/partial/failure evidence for consecutive-failure rules; interrupted runs become failed after their deadline |
| node_samples | source_id, node_id, collected_at, cpu_percent, memory_used_bytes, memory_total_bytes, uptime_seconds | Node status |
| guest_samples | source_id, node_id, guest_kind, guest_id, collected_at, state, cpu_percent, memory_used_bytes, memory_total_bytes | Observed state; expected state comes from config |
| pool_samples | canonical_pool_id, source_id, collected_at, used_bytes, total_bytes, health | Consistent authoritative series per pool |
| task_events | source_id, task_id, job_id, guest_id, task_kind, started_at, ended_at, result, collected_at | Tasks including backup executions and final results |
| backup_artifacts | source_id, task_id, guest_id, artifact_id, job_id, started_at, ended_at, result, backup_size_bytes, size_basis, guest_state_at_backup, state_observed_at, state_evidence_record_id, collected_at | Nullable size/state with explicit unknown reasons; one guest artifact per task, linked to raw task/backup and state evidence |
| backup_jobs | source_id, job_id, collected_at, enabled, schedule, target_ids, coverage_start, coverage_end | Expected backup inventory and task-query coverage |
| gpu_samples | source_id, gpu_id, collected_at, utilization_percent, memory_used_bytes, memory_total_bytes, temperature_c, power_w | Nullable unsupported metrics |
| service_samples | service_id, collected_at, status_code, latency_ms, healthy, error_code | Health probe evidence, including observed failures |
| backup_report_runs | record_id, report_id, job, host, started_at, finished_at, ok, ok_count, failed_count, stale_count, collected_at | One row per valid fetched report, preserving both execution and collection times |
| backup_report_results | record_id, result_index, guest, archive_id, archive_age_hours, restore_seconds, result, error | Guest or repository results linked to their report by raw record ID |
| quality_results | run_id, entity_id, rule, severity, observed_at, detail | Freshness, missing intervals and invalid values |
| forecasts | pool_id, as_of, window_start, daily_rate_bytes, full_at, confidence, r_squared, residual_std_bytes, sample_count, reason | Explainable derived estimate |
| weekly_backup_volume | window_start, window_end, job_id, guest_id, size_basis, total_bytes, stopped_bytes, known_size_count, unknown_size_count, unknown_state_count, unknown_state_bytes, coverage_complete | Rebuildable aggregation of successful completed guest artifacts, used by report and share rule |
| alert_state / outbox | incident_key, active, last_seen_at, last_sent_at, payload_hash, delivery_id, delivery_status | Mutable delivery state; kept outside rebuildable telemetry tables |

DuckDB queries raw Parquet directly and rebuilds typed clean tables in transactions
in `data_dir/analytics.duckdb`. Rows retain their raw record ID for traceability.
Deduplicate repeated task retrievals by source and task ID, keeping the latest
known state; samples use source/entity/collection time plus a deterministic raw-ID
tie break. Rebuilding twice from identical raw files must yield identical tables.
Invalid observations remain in raw storage and quality diagnostics, excluded from
usable clean views. Never rewrite historical raw data to correct parsing.

Deduplicate backup artifacts by source/task/guest/artifact identity, not retrieval
time. Multi-guest parent-task totals must not be added again to their child rows;
derive task totals from those rows where attribution is complete. Size zero is a
known value, missing size is null. Keep archive-size, logical-size and transferred
byte measurements distinct via `size_basis`; only compare and sum the same basis.
Do not treat deduplicated transfer traffic as the full backup artifact size.
Failed or incomplete artifacts remain recorded with known sizes where available,
but their partial bytes are reported separately from successful backup volume.

`guest_state_at_backup` describes the state immediately before the backup operation
starts. Prefer explicit historical task evidence; otherwise use the latest valid
guest sample at or before start within `quality.max_age_seconds`. Later samples,
ambiguous states and older evidence yield unknown, with an attribution reason.
Weekly aggregation uses task completion in `[window_start, window_end)`, preserves
guest identity and sums each artifact once even when task pages overlap.

Keep mutable notification state in a separate `state.duckdb` so a rebuild cannot
erase cooldowns. Each stage acquires the shared nonblocking `fcntl.flock` while
writing and fails clearly if another writer holds it. `run` calls stages in order
and releases their locks before handing off to heartbeat delivery. Transaction
boundaries and atomic files protect readers from interrupted writes. Schema versions select
normalizers; unknown versions are reported, not silently coerced. No automatic
raw retention/deletion is planned initially.

## Quality and forecast behavior

Every load validates required fields, types, finite numeric values, nonnegative
byte counts/durations, positive capacity, usage no greater than capacity, and
percentages within 0–100. Validate source-specific ratios before normalizing them.
Detect future timestamps beyond a configured tolerance, stale latest samples,
and missing expected intervals per configured entity, including entities with no
rows. Freshness uses collection time and checks source observation time where
available; replaying old source observations must not make them current. Explicit
failed probes count as collection evidence but not healthy service observations.
Empty datasets and insufficient coverage return named failures, not green checks.

`data_stale` compares evaluation time to the last valid collection time and source
observation time where supplied, using the older evidence time. Invalid/replayed
samples never reset freshness. For an entity with no valid samples, persist the
time it was first expected and alert after `max_age_seconds`; restarts do not reset
that grace period. A source-wide sample is complete only when all expected streams
and configured entities are covered: one healthy entity cannot mask another's
missing data. Backup-job freshness concerns inventory/task-query coverage, not the
time of the last successful weekly execution (`backup_missing` covers that).
Backup report telemetry freshness uses the last valid fetch. Restore-test
freshness uses the producer's completion timestamp.

For `collection_failed`, a partial or failed source result increments the source's
consecutive-failure count; a complete valid result resets it. Counters survive
restarts through persisted run results. Explicit service-down observations are
valid telemetry and do not count as collector failures. A run that never starts
cannot increment the counter; stale-data rules and the external checker detect
that silence. Quality failures must still reach monitoring-rule evaluation.

Forecast each authoritative pool series using the configured window (default
30 days). Take the median used bytes for each UTC day, then use ordinary least
squares on elapsed days versus used bytes using `statistics`/`math`. Require at
least seven daily points spanning at least seven days by default, sufficient
configured interval coverage, and a fresh latest observation. A capacity change
starts a new segment; do not fit across resizing. Reject invalid or unknown data
before fitting. Report deletions/outliers as diagnostics rather than silently
discarding them.

For positive slope, estimate remaining days as
`(latest_total_bytes - latest_used_bytes) / fitted_bytes_per_day`, anchored at the
latest sample time. At capacity, report that sample time as full. For zero or
negative slope, return no fill date with reason `not_growing`. Insufficient or
stale data returns `insufficient_data` or `stale`, not an infinite safe horizon.

Confidence is a disclosed heuristic, not a probability: publish point count,
time span, coverage, R-squared, residual standard deviation, and assumptions of
unchanged capacity/workload. Initial grades: high with at least 14 daily points,
90% coverage and R-squared >= 0.8; medium with at least seven points, 80% coverage
and R-squared >= 0.5; otherwise low. Degenerate fits explicitly have no meaningful
R-squared. A fill-date alert requires at least medium confidence; capacity
threshold alerts remain independent. Test these thresholds and explain the grade
and fitted rate in reports. This method does not promise a statistical date range.

## Alert rules and delivery

Rules are TOML `[[alerts]]` entries with unique `id`, enumerated `kind`, an exact
configured `entity`, `cooldown_seconds`, and the kind-specific parameter below.
See examples in `config.example.toml`. Each rule is enabled by its presence.

| Kind | Parameter | Trigger on valid evidence |
| --- | --- | --- |
| pool_usage | threshold_percent | Latest used/total percentage >= threshold |
| pool_full_within | within_days | Medium/high confidence full_at <= now + horizon |
| backup_failed | none | Latest completed expected job execution failed, with no newer success |
| backup_missing | missing_days | No successful completion in the interval, given complete task coverage and an enabled expected job |
| guest_stopped | none | Guest configured as expected-running has an explicit stopped state |
| service_down | none | Latest fresh health probe explicitly failed |
| data_stale | max_age_seconds | Entity or source has no valid sample within the positive maximum age; age strictly greater than the limit triggers |
| collection_failed | consecutive_failures | Configured source has at least this positive count of consecutive partial/failed collection runs |
| backup_stopped_share | threshold_percent | For a configured backup job, the share of the preceding seven complete UTC days' successful backup bytes from stopped guests is strictly above the threshold |
| restore_test_failed | none | The latest valid report for the configured report ID has `ok = false` or at least one `failed` or `stale` result |
| restore_test_stale | none | No valid report for the configured report ID finished within its `max_age_hours` |

Select the latest valid report by `finished_at`, breaking ties by collection time
and raw record ID. A failed fetch leaves earlier valid reports usable within their
age limit. For an endpoint with no valid report, start the stale rule's grace
period at the persisted first expectation and trigger when it exceeds
`max_age_hours`. Failure messages include a bounded list of failing guests and
their short errors, with control characters stripped.

For a newly configured backup job, wait until the entire missing interval is
covered before declaring it missing. The interval ends at the newest fresh,
validated task-query endpoint. Disabled jobs do not trigger missing rules.
Unknown, stale, or ambiguous state appears in diagnostics and the weekly report;
stale or failed collection also triggers the configured monitoring rules.

For `backup_stopped_share`, use exactly the report's seven-complete-day window and
size basis. Compute `100 * stopped_bytes / total_successful_backup_bytes` for the
selected job, across all its guests. Require complete task-query coverage, known
sizes and known pre-backup state for each successful artifact. A zero denominator,
unknown size/state or mixed size basis has no definitive percentage and must not
produce a falsely precise volume alert. Report the missing coverage explicitly;
monitoring rules remain independent. Failure alerts still cover failed backups.
This volume threshold does not automatically disable or remove any backup job.

Evaluate rules into incidents, then group by canonical entity and problem family:
storage capacity, backup execution, backup volume, restore test, guest
availability, service availability, or monitoring. Restore-test alerts group by
configured report ID.
Thus a high pool percentage and a near fill date produce one message with both
reasons; failed and overdue backups for one job also group together. Independent
entities remain separate. Rule IDs, observed values and evidence times accompany
the incident. Use the maximum cooldown of the contributing rules. Persist the
last successful send time per group; changes to wording or triggering rules do
not bypass it. A resolved/reopened incident still respects that timestamp.

Group `data_stale` and `collection_failed` by their owning source in the monitoring
family. A stale source, its stale entities and its consecutive failures produce
one incident listing the affected subjects and reasons, not a notification per
missing sample. If only one entity is stale, identify it in that source incident.
An unrelated storage threshold or stopped-guest incident remains independently
actionable. Retain the last valid timestamp, age, failing run count and configured
thresholds in messages. Monitoring alerts use the same persistent outbox/cooldown
as other rules; failed ntfy delivery must not mark them sent.

Write a pending outbox item before sending an HTTP POST to the configured ntfy
topic. Mark sent only after a successful response; retry transient failures with
bounded backoff and preserve failed delivery state for the next run. Do not retry
permanent authentication/configuration errors within the same invocation.
Serialize evaluation/delivery under the process lock to prevent duplicate workers.
Cooldown survives restarts. A crash after HTTP acceptance but before recording
success can still duplicate delivery: HTTP cannot guarantee exactly-once delivery
without recipient support. Include a stable delivery ID in the message for
diagnosis. No recovery notifications are planned in the first version.

### External dead-man heartbeat

When explicitly enabled, send one POST to `heartbeat.url` after a successful
scheduled pipeline run. The JSON body contains `run_id` and `completed_at` (ISO
8601 UTC). Use the configured HTTP timeout and attempt limit. Retry timeouts,
connection and DNS errors, HTTP 429 and 5xx with exponential delays starting at
one second and capped at 30 seconds. An acknowledged 2xx ends delivery. A lost
response can cause the same run ID to be posted again. Optional bearer authorization
comes from the external token file, read only at delivery. Keep request paths,
queries and credentials out of diagnostics and persisted state. Treat redirects as
delivery failures.

A scheduled run covers the complete collect/check/forecast/alert sequence.
Success requires all required collectors and checks to complete
and required notifications to be accepted. A documented insufficient-history
forecast counts as complete. A service outage can still produce valid telemetry
and a successful alert. Partial collection, stale required data, a crashed stage
or failed delivery must not send a success ping. Standalone help, reports, checks
and demo runs never send a heartbeat. The runner calls
`labwatch.heartbeat.deliver` once with a `RunResult` after the scheduled stages
release their locks. Delivery uses the same data-directory lock while sending.

The checker runs outside the monitored host/container and notifies through an
independent route when pings cease. Set its timeout to
`runtime.collection_interval_seconds` plus a grace period that covers normal run
and delivery delays. For example, with the example config's 15-minute cadence
and five minutes of grace, alert when 20 minutes have elapsed since the last
received ping. Disabling the timer, stopping labwatch or losing the entire host
must be visible without local execution. Heartbeat delivery returns an operational
failure to the runner, which records it. Heartbeat code sends only the configured
success ping and its bounded retries. The operator provisions the external
checker and its notification route.

## Reports, timers, and tests

`report` emits a Markdown summary for the preceding seven complete UTC days with
an explicit start/end (exclusive) interval. Include collection coverage and
quality failures, pool usage/rates/fill dates/confidence, backup outcomes and
missing evidence, weekly backup bytes per guest and job, stopped-guest bytes and
their share, guest/service availability, GPU summaries, monitoring incidents and
alerts/delivery failures. Show disabled expected jobs/schedules and missing
collection coverage, so deliberate disabling does not disappear from the summary.
Present known volume separately from unknown-size tasks, unknown-state bytes and
failed-task partial volume; label an incomplete share as unknown rather than zero.
Show bytes and GiB (2^30 bytes), with an explicit size basis and UTC window.
Empty periods render an explicit no-data section. Sort output stably
and inject the clock for exact fixture comparisons.

The Restore tests section shows the latest run that finished in the reporting
window for each configured report, including its `ok` flag and per-guest results.
Endpoints without a valid run in that window show `no valid report in window`.

The Backup savings section ranks guests whose successful backup artifacts all
show a stopped state, ordered by recorded bytes descending and numeric guest ID
ascending. A guest with any unknown artifact state is listed under State unknown.
Guests with evidence of both stopped and other states, or a successful start or
stop task during the window, are listed under Partially stopped. Guest samples
can reveal activity between backups. The last seen running time uses samples and
artifact state evidence before the end of the report window.

Optional `[report].backup_savings_max_rows` is a positive integer and defaults
to 10. It caps the ranked recommendations. Potential weekly saving sums the
recorded bytes of the displayed guests as an estimate for excluding them from
their backup jobs. The projected stopped share subtracts that saving from both
the recorded stopped bytes and the recorded total bytes. Shares and savings use
known measurements in a single archive or logical size basis. The section gives
advice only.

`labwatch report --config PATH` writes to stdout. Add `--output PATH` to replace
a Markdown file atomically. The command returns 0 when it produces the report,
including when it reports quality failures or an empty week. Operational and
configuration errors return 1 and 2, respectively. Weekly counts use the UTC
window. Open incidents, freshness, job inventory, and forecasts use evidence
available as of the injected clock. The report holds the shared data-directory
lock through rendering and file publication. It reads alert delivery counts,
with no alert or heartbeat sends.

The systemd oneshot templates run `labwatch run` every 15 minutes (900 seconds)
and `labwatch report` every Monday at 00:07 UTC. Both use an unprivileged service
account, `/etc/labwatch/config.toml`, external secret files, and the same
nonblocking writer lock in `/var/lib/labwatch`. The report replaces
`/var/lib/labwatch/weekly.md` and runs independently of heartbeat delivery.
Grant only the local telemetry access needed and use a read-only Proxmox token.
Keep logs free of credentials and response bodies.

All recorded responses are hand-authored synthetic recordings, never captured
from an actual deployment. Fixtures include Proxmox JSON pages, backup inventories
and success/failure/pending tasks; ZFS stdout; GPU CSV with unsupported fields;
per-guest backup artifact sizes, historical running/stopped/unknown guest states;
HTTP statuses/errors; and malformed, empty and partial inputs. A small fixture
manifest states the request or command arguments, response/exit status, timestamps
and expected records. Use only example.com, addresses in 192.0.2.0/24 and made-up
identifiers. Do not generate fixtures by contacting a real system.

Inject fake HTTP/subprocess adapters and a fixed clock; unexpected I/O fails the
test immediately. Exercise parsers on fixture bytes and collectors through their
full injected interface. Use temporary directories for Parquet/DuckDB tests and
compare typed rows, rebuild determinism, quality outcomes and persisted cooldowns.
Test forecasts against known synthetic linear/flat/declining/noisy series and
alerts against boundary times. Full-pipeline tests must never contact Proxmox,
ntfy, local hardware, or any external service. No tests may silently skip a
required missing dependency; stop and report it for coordinator installation.

### Synthetic demo dataset and offline replay

`labwatch/demo_data/` ships a versioned, entirely synthetic dataset with 28
days of recorded Proxmox JSON, zpool text, GPU CSV, and HTTP probe responses,
plus a final collection at the UTC report boundary. The manifest records
expected requests and command arguments, responses and failures, collection
and observation times, and reference normalized values. The demo config
sets a daily cadence to match the dataset.

Include made-up nodes, running and stopped guests, a stopped monitoring container,
two pools and configured services. These are made-up example quantities: one pool
grows steadily to 87%; a service telemetry source is stale for 36 hours, including
the effect of disabled collection schedules, with separate consecutive failed-run evidence.
Include both successful and failed backup tasks, overlapping task pages, and
backups of guests already stopped before the operation. For each of four synthetic
weekly successful runs, use 720 GiB total: 396 GiB from stopped guests (216 GiB and
180 GiB) and 324 GiB from a running guest (55% stopped). Record per-guest rows adding
to those totals; set the demo share threshold to 50% so its optional volume rule
triggers. A separate failed job avoids replacing the volume scenario with a failure
case. Companion edge fixtures cover unknown sizes/state and zero weekly bytes.

`labwatch demo` replays that manifest through the real
collector interfaces, quality checks, Parquet/DuckDB pipeline, forecasting, rule
evaluation and report rendering. Only clock, HTTP/subprocess I/O and delivery
adapters are fake. Replay source omissions and failures explicitly, preserving
coverage and run outcomes. Route all ntfy sends to an in-process recorder that
returns synthetic success/failure responses; never use the configured topic.
Heartbeat delivery is disabled. The demo generates its own config and supplies
synthetic authorization in memory. The fixture adapters reject unexpected I/O.
The command retains raw files, databases, alert state, `fake-ntfy.json` and
`report.md` in a new temporary directory and prints the two output file paths.
Use `--output-dir DIR` to select a new or empty directory. The command rejects
the production default data path, populated output directories, and nested
paths inside initialized telemetry directories.

Acceptance is deterministic: the final report reproduces the made-up 720 GiB and 55%
stopped for the reference weekly job, recommends reviewing 396 GiB of potential
weekly savings, and identifies the failed backup and stopped
monitoring guest, and explains the pool forecast and stale source. Fake ntfy
contains storage, backup failure, stopped-guest, backup-volume and grouped
monitoring incidents; a repeated evaluation inside cooldown sends no duplicates.
Two isolated replays produce the same report, recorded notifications and
normalized telemetry. Heartbeat absence is tested separately with a simulated
outside clock.

`./check.sh` is the gate for every change: `python3 -m unittest discover` followed
by a syntax check using `python3 -m compileall -q labwatch tests`. No downloads,
package installs, daemon, real credentials or external services are required for
the current gate. Packaging installation is separate coordinator work.

## Milestones and acceptance checks

Each task includes tests and must pass `./check.sh` before handoff.

| # | Small task | Acceptance check |
| --- | --- | --- |
| 1 | Design, CLI skeleton, package metadata and gate (done) | Help lists all five pipeline commands; each stub fails explicitly; smoke test and syntax check pass |
| 2 | Typed config and external secret loading, including gap fixes (done) | Example parses into frozen types; all nine rule kinds validate references and parameters; heartbeat defaults off, requires HTTPS by default and loads tokens lazily; errors never echo contents |
| 3 | Collector contracts, envelopes and fixture transport | Fixed clock produces stable metadata; unexpected HTTP/subprocess requests fail offline |
| 4 | Proxmox node, guest and storage collection | Synthetic responses yield expected typed records; auth errors, malformed bodies and partial responses are reported |
| 5 | Proxmox tasks and backup inventory | Paginated/repeated tasks deduplicate; pending/success/failure and incomplete history coverage stay distinct |
| 6 | Per-guest backup artifact enrichment | Recorded task/backup responses produce byte sizes and historical guest state; parent totals are not counted twice; stale/future state, transient backup stops and unavailable sizes remain distinct |
| 7 | ZFS collector | Synthetic numeric output parses; malformed output, unavailable binary and failed command have separate results |
| 8 | GPU collector | Multi-GPU CSV and unsupported values parse; command timeout and no-device output are covered |
| 9 | HTTP collector | Fake healthy, bad-status, timeout and TLS-error responses produce correct state/latency without network access |
| 10 | Append-only Parquet storage (requires coordinator-provided duckdb) | Two runs append distinct files; interrupted temp writes are ignored; existing raw content stays byte-identical |
| 11 | DuckDB clean rebuild and orchestration | Identical raw replays produce identical rows and weekly per-guest backup aggregates; partial source outcomes and raw links survive; byte bases are not mixed |
| 12 | Per-load quality gate and check command | Staleness, gaps, no rows, future time, NaN and >100% usage fail; downstream readers exclude invalid evidence while retaining monitoring failures |
| 13 | Storage forecasts | Known linear series predicts the expected date; resize, insufficient, noisy, flat and declining series produce documented grades/reasons |
| 14 | Domain rule evaluation and incident grouping | Original six kinds plus backup_stopped_share pass boundaries; known stopped volume triggers, unknown/zero/mixed-basis volume does not; overlapping domain rules group correctly |
| 15 | Monitoring rule evaluation | Synthetic data stale for 36 hours and consecutive failures trigger one monitoring incident per source; source freshness cannot hide missing entities; startup grace, failures interrupted by success, restart and disabled-source cases pass |
| 16 | Durable ntfy outbox and cooldown | Fake HTTP success/failure, restart, cooldown boundaries and lock contention verify retries and persisted suppression, including monitoring incidents |
| 17 | Optional external heartbeat delivery (done) | Fake transport observes exactly one ping after complete success, none after partial failure or when disabled; simulated outside checker detects absent pings after timer/process stop; missing-token/HTTP failures remain safe |
| 18 | Weekly Markdown report (done) | Fixed seven-day fixture shows per-guest bytes, stopped share, quality and job/schedule coverage; totals reconcile to deduplicated tasks; unknown sizes/state, failed partial bytes and empty periods are explicit |
| 19 | Complete pipeline runner and scheduled deployment templates (done) | Injected failed collection/check still invokes monitoring alerts and withholds heartbeat; successful full sequence pings once; timers and external paths agree |
| 20 | Ship multi-week demo dataset and offline replay command (done) | Replay shipped manifest through real pipeline in a temp directory with fake ntfy; report reproduces the made-up 87% pool, 36-hour stale source, failed backup and 720 GiB/55% stopped share; cooldown and repeatability checks pass without network or secrets |

After task 20, the coordinator can separately validate deployment with locally
provisioned dependencies and configuration. Worker acceptance remains entirely
synthetic and offline.
