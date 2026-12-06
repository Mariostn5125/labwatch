# Adversarial testing

The offline suite in `tests/test_adversarial.py` uses synthetic fixtures,
fixed-seed mutations, fake transports, and injected filesystem failures.

| Bug | Severity | Fix | Regression test |
| --- | --- | --- | --- |
| Oversized Proxmox integers escaped typed parsing. Fractions could round into range, and storage usage plus free space could exceed capacity. | High | Bound counters and IDs, check fractions before float conversion, and validate storage totals. | `test_seeded_proxmox_numbers_and_wrong_shapes_are_typed` |
| Credential redaction could collapse duplicate JSON fields or round numeric evidence. | High | Preserve numeric spellings and withhold duplicate payloads that require rewriting. | `test_redaction_cannot_choose_duplicate_json_values_or_round_an_invalid_fraction` |
| Credentials in unexpected adapter exceptions or echoed server output could escape redaction. | High | Redact the full credential and secret component. Preserve public token identities. Convert adapter errors to safe codes and retain strict fixture mismatch errors. | `test_credentials_stay_out_of_exceptions_streams_logs_and_persisted_outputs` |
| First live PVE 9.2 collection: token identity redaction and credential-like token-name suffixes corrupted UPIDs, collapsed distinct tasks and made coverage permanently incomplete. | High | Exclude public identities from secret values and require credential-name boundaries when sanitizing text. Keep secret/full-header exclusion tests. | `test_token_identities_preserve_distinct_upids_and_complete_coverage` |
| First live PVE 9.2 collection: scheduler backup tasks have no job ID, so a weekly all-guests job remained uncertain and backup alerts lacked coverage. | High | Infer `schedule` only for root scheduler tasks with empty IDs and one enabled node-compatible calendar match; add validated node time zone and bounded tolerance. | `test_weekly_schedule_maps_across_bucharest_dst_with_complete_coverage`, `test_daily_schedule_window_is_inclusive_and_configurable`, `test_manual_runs_and_unsupported_calendars_stay_unknown`, `test_schedule_candidates_respect_enabled_node_and_ambiguity` |
| Oversized GPU counters, duplicate GPU indices, and malformed duplicate ZFS rows could leave invalid samples. | Medium | Validate numeric limits and invalidate conflicting readings. | `test_seeded_command_rows_never_publish_invalid_counters` |
| Backup logs could yield oversized archive sizes, date-only or contradictory timestamps, or false success from truncated completion lines. | High | Bound sizes, require actual clock times, and mark conflicting sizes, invalid times, and incomplete completion evidence unknown. | `test_seeded_vzdump_sizes_and_timestamp_ambiguity` |
| A wrong-type HTTP response body could crash a probe or produce an invalid byte count. | Medium | Enforce the transport's byte-body contract with a typed error. | `test_http_probe_ignores_body_bytes_but_rejects_bad_type_and_size` |
| Removing analytics could reset the age of expected inputs and suppress staleness alerts. | High | Atomically persist expectations beside the rebuildable database and emit a quality error when restoring lost analytics state. | `test_deleted_analytics_preserves_expectations_and_corruption_alerts` |
| Corrupt delivery state prevented weekly reports even when telemetry was readable. | Medium | Render an explicit delivery-history gap and fail closed for delivery. | `test_corrupt_delivery_state_fails_closed_and_report_exposes_gap` |
| Atomic creation depended on the availability of `renameat2`. | Medium | Use a same-directory hard link when the rename flag or syscall is unavailable, preserving the no-overwrite guarantee. | `test_rename_fallback_publishes_without_overwriting` |
| A clock rollback could regress delivery timestamps, shorten cooldown, or reopen a newer resolved incident. | High | Persist the latest evaluation time and bound delivery timestamps by the evaluation time. | `test_delivery_clock_rollback_and_flapping_respect_exact_cooldown` |
| An oversized grouped alert could exceed the delivery budget and keep retrying. | High | Cap the UTF-8 message and title, preserve the delivery ID, and point to the report when reasons are omitted. | `test_many_grouped_reasons_are_bounded_and_restart_resumes_pending_only` |
| Forecasts could fit across a sustained usage jump or choose an arbitrary conflicting latest reading. | Medium | Start a new series at sustained jumps of at least half the pool capacity and mark conflicting latest data unknown. | `test_seeded_forecast_regimes_are_bounded_and_explicit`, `test_forecast_does_not_select_an_arbitrary_conflicting_latest_reading` |
| Deeply nested TOML escaped CLI error handling, and default demo output could be created inside a production data directory. | Medium | Handle TOML recursion errors and validate the temporary parent before creating output. | `test_cli_fails_safely_on_bad_args_config_and_demo_aliases` |
| A single demo rebuilt analytics 113 times and spent most of its time staging rows one by one. | Medium | Batch staging inserts, reuse one snapshot per fixed-clock step, and cache decoded evidence from completed demo runs. Sync final manifests and Parquet while keeping intermediate demo manifest replacements atomic. | `test_replay_outputs_are_repeatable`, `test_replay_outputs_exclude_fixture_credentials` |

The tests also cover failed publication and disk-full retry, duplicate run IDs,
competing writers through a symlink, redirect and timeout handling, and
cooldown boundaries. The privacy checks search raw file bytes, decoded Parquet
and DuckDB rows, stdout, stderr, logs, the weekly report, and demo artifacts.
Heartbeat query parameters remain rejected by the public config loader.

An interrupted delivery retries with the same delivery ID. If ntfy accepted the
request immediately before a crash, the receiver can see that ID again because
the local outbox has no acknowledgment to recover. Corrupt databases are
preserved. Corrupt analytics raises a dataset incident, and corrupt delivery
state blocks sends until state is restored. The monitoring journal is seeded
when the upgraded code first successfully loads a configured dataset.
