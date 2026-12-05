# labwatch build plan

## Scope and execution

Target Python 3.12. One CLI provides `collect`, `check`, `forecast`, `alert`, and
`report`. Each invocation finishes; a systemd timer schedules work. There is no
daemon. The repository currently contains only the CLI skeleton and its smoke
test. Commands return status 2 until implemented; `--help` works. Run the skeleton
with `python3 -m labwatch`. Packaging declares the installed `labwatch` command.

The eventual command sequence is collect, check, forecast, alert. A separate
weekly timer runs report. Each command accepts `--config /etc/labwatch/config.toml`;
there will be no implicit search of the repository for deployment configuration.
Exit statuses will be 0 for successful execution, 1 for operational or quality
failure, and 2 for invalid usage/configuration. Finding and successfully delivering
an alert is successful execution. Partial collection preserves successful results
and records failures before returning 1.

All loading paths run quality validation, including forecast, alert, and report;
running `check` explicitly is also useful for operators. A failed check must not
hide a separately observed service outage or backup failure: downstream commands
evaluate valid evidence and identify unavailable evidence as unknown. Unknown
state is never treated as healthy or as proof of a domain failure.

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
    proxmox.py        nodes, guests, storage, tasks, backup job inventory/results
    zfs.py            zpool output parser
    gpu.py            nvidia-smi CSV parser
    http.py           configured service health probes
  store.py            append-only raw Parquet, DuckDB rebuilds, state transactions
  quality.py          per-load freshness, gaps, range and consistency rules
  forecast.py         daily points, linear fit, confidence diagnostics
  alerts.py           typed rules, incident grouping, cooldown and outbox
  notify.py           ntfy HTTP delivery with bounded retries
  report.py           weekly Markdown rendering
tests/
  fixtures/           hand-written synthetic API bodies and command output
  test_*.py           offline unittest suites
deploy/               later systemd service/timer templates
config.example.toml   synthetic planned schema; no working credentials
docs/                 design and current status
```

Only the three top-level package files and the smoke suite exist at this milestone.
Create the other modules when their small tasks are implemented. Keep adapters
separate from parsers and calculations so tests can inject time and transport.

## Configuration and collection

`config.example.toml` defines the proposed external configuration, using only
synthetic identifiers and permitted example addresses. Secrets are referenced by
file path, never embedded in the example, command line, fixtures, raw payloads, or
logs. Read deployment credentials only when executing a configured operation.
Validate configuration before opening a network connection or writing data;
reject unknown rule kinds, duplicate IDs, missing fields, invalid intervals,
percentages outside 0–100, and malformed URLs. Require TLS verification for the
Proxmox API and ntfy; service probes may explicitly use HTTP. Do not follow
cross-origin redirects with authorization headers. Bound response sizes, command
runtime, HTTP attempts, and connection timeouts.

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
  is pending, not successful. Map job IDs to tasks explicitly; ambiguous matches
  produce unknown job coverage. Report gaps if server retention cannot cover the
  requested history. Missing backups require an expected job and complete query
  coverage; an empty response alone is insufficient.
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
| collection_runs | run_id, started_at, completed_at, expected_collectors, outcome | Distinguishes empty, partial, failed and complete runs |
| node_samples | source_id, node_id, collected_at, cpu_percent, memory_used_bytes, memory_total_bytes, uptime_seconds | Node status |
| guest_samples | source_id, node_id, guest_kind, guest_id, collected_at, state, cpu_percent, memory_used_bytes, memory_total_bytes | Observed state; expected state comes from config |
| pool_samples | canonical_pool_id, source_id, collected_at, used_bytes, total_bytes, health | Consistent authoritative series per pool |
| task_events | source_id, task_id, job_id, guest_id, task_kind, started_at, ended_at, result, collected_at | Tasks including backup executions and final results |
| backup_jobs | source_id, job_id, collected_at, enabled, schedule, target_ids, coverage_start, coverage_end | Expected backup inventory and task-query coverage |
| gpu_samples | source_id, gpu_id, collected_at, utilization_percent, memory_used_bytes, memory_total_bytes, temperature_c, power_w | Nullable unsupported metrics |
| service_samples | service_id, collected_at, status_code, latency_ms, healthy, error_code | Health probe evidence, including observed failures |
| quality_results | run_id, entity_id, rule, severity, observed_at, detail | Freshness, missing intervals and invalid values |
| forecasts | pool_id, as_of, window_start, daily_rate_bytes, full_at, confidence, r_squared, residual_std_bytes, sample_count, reason | Explainable derived estimate |
| alert_state / outbox | incident_key, active, last_seen_at, last_sent_at, payload_hash, delivery_id, delivery_status | Mutable delivery state; kept outside rebuildable telemetry tables |

DuckDB queries raw Parquet directly and rebuilds typed clean tables in transactions
in `data_dir/analytics.duckdb`. Rows retain their raw record ID for traceability.
Deduplicate repeated task retrievals by source and task ID, keeping the latest
known state; samples use source/entity/collection time plus a deterministic raw-ID
tie break. Rebuilding twice from identical raw files must yield identical tables.
Invalid observations remain in raw storage and quality diagnostics, excluded from
usable clean views. Never rewrite historical raw data to correct parsing.

Keep mutable notification state in a separate `state.duckdb` so a rebuild cannot
erase cooldowns. Lock the data directory during writes with `fcntl.flock` and fail
clearly on overlap. Timers run sequential commands; transaction boundaries and
atomic files protect readers from interrupted writes. Schema versions select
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
See all six example rules in `config.example.toml`.

| Kind | Parameter | Trigger on valid evidence |
| --- | --- | --- |
| pool_usage | threshold_percent | Latest used/total percentage >= threshold |
| pool_full_within | within_days | Medium/high confidence full_at <= now + horizon |
| backup_failed | none | Latest completed expected job execution failed, with no newer success |
| backup_missing | missing_days | No successful completion in the interval, given complete task coverage and an enabled expected job |
| guest_stopped | none | Guest configured as expected-running has an explicit stopped state |
| service_down | none | Latest fresh health probe explicitly failed |

For a newly configured backup job, wait until the entire missing interval is
covered before declaring it missing. Disabled jobs do not trigger missing rules.
Unknown, stale, or ambiguous state appears in diagnostics and the weekly report.

Evaluate rules into incidents, then group by canonical entity and problem family:
storage capacity, backup execution, guest availability, or service availability.
Thus a high pool percentage and a near fill date produce one message with both
reasons; failed and overdue backups for one job also group together. Independent
entities remain separate. Rule IDs, observed values and evidence times accompany
the incident. Use the maximum cooldown of the contributing rules. Persist the
last successful send time per group; changes to wording or triggering rules do
not bypass it. A resolved/reopened incident still respects that timestamp.

Write a pending outbox item before sending an HTTP POST to the configured ntfy
topic. Mark sent only after a successful response; retry transient failures with
bounded backoff and preserve failed delivery state for the next run. Do not retry
permanent authentication/configuration errors within the same invocation.
Serialize evaluation/delivery under the process lock to prevent duplicate workers.
Cooldown survives restarts. A crash after HTTP acceptance but before recording
success can still duplicate delivery: HTTP cannot guarantee exactly-once delivery
without recipient support. Include a stable delivery ID in the message for
diagnosis. No recovery notifications are planned in the first version.

## Reports, timers, and tests

`report` emits a Markdown summary for the preceding seven complete UTC days with
an explicit start/end (exclusive) interval. Include collection coverage and
quality failures, pool usage/rates/fill dates/confidence, backup outcomes and
missing evidence, guest/service availability, GPU summaries, and alerts/delivery
failures. Empty periods render an explicit no-data section. Sort output stably
and inject the clock for exact fixture comparisons.

Deploy systemd oneshot units and timers after end-to-end testing: frequent
collection/pipeline runs and weekly reporting. Use an unprivileged service account,
external config/secret files, a writable external data directory, and the same
lock for overlapping schedules. Grant only the local telemetry access needed;
the Proxmox token is read-only. Keep logs free of credentials and response bodies.

All recorded responses are hand-authored synthetic recordings, never captured
from an actual deployment. Fixtures include Proxmox JSON pages, backup inventories
and success/failure/pending tasks; ZFS stdout; GPU CSV with unsupported fields;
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

`./check.sh` is the gate for every change: `python3 -m unittest discover` followed
by a syntax check using `python3 -m compileall -q labwatch tests`. No downloads,
package installs, daemon, real credentials or external services are required for
the current gate. Packaging installation is separate coordinator work.

## Milestones and acceptance checks

Each task includes tests and must pass `./check.sh` before handoff.

| # | Small task | Acceptance check |
| --- | --- | --- |
| 1 | Design, CLI skeleton, package metadata and gate (this change) | Help lists all five commands; each stub fails explicitly; smoke test and syntax check pass |
| 2 | Typed config and external secret loading | Parse example TOML; reject invalid thresholds/duplicate IDs; missing secrets fail without echoing values |
| 3 | Collector contracts, envelopes and fixture transport | Fixed clock produces stable metadata; unexpected HTTP/subprocess requests fail offline |
| 4 | Proxmox node, guest and storage collection | Synthetic responses yield expected typed records; auth errors, malformed bodies and partial responses are reported |
| 5 | Proxmox tasks and backup inventory | Paginated/repeated tasks deduplicate; pending/success/failure and incomplete history coverage stay distinct |
| 6 | ZFS collector | Synthetic numeric output parses; malformed output, unavailable binary and failed command have separate results |
| 7 | GPU collector | Multi-GPU CSV and unsupported values parse; command timeout and no-device output are covered |
| 8 | HTTP collector | Fake healthy, bad-status, timeout and TLS-error responses produce correct state/latency without network access |
| 9 | Append-only Parquet storage (requires coordinator-provided duckdb) | Two runs append distinct files; interrupted temp writes are ignored; existing raw content stays byte-identical |
| 10 | DuckDB clean rebuild and orchestration | Replaying identical raw data twice yields identical rows; partial run evidence and raw links survive |
| 11 | Per-load quality gate and check command | Staleness, gaps, no rows, future time, NaN and >100% usage fail; downstream readers exclude invalid evidence |
| 12 | Storage forecasts | Known linear series predicts the expected date; resize, insufficient, noisy, flat and declining series produce documented grades/reasons |
| 13 | Rule evaluation and incident grouping | All six rule kinds pass boundary fixtures; overlapping pool/backup rules make one incident per problem; unknown evidence never fabricates failure |
| 14 | Durable ntfy outbox and cooldown | Fake HTTP success/failure, restart, cooldown boundaries and lock contention verify retries and persisted suppression |
| 15 | Weekly Markdown report | Fixed seven-day fixture matches expected sections/order; empty periods and missing quality evidence are explicit |
| 16 | Complete CLI and scheduled deployment templates | Offline CLI sequence collects, checks, forecasts, alerts and reports in a temp directory; timer templates and documented external paths agree |

After task 16, the coordinator can separately validate deployment with locally
provisioned dependencies and configuration. Worker acceptance remains entirely
synthetic and offline.
