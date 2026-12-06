# labwatch

A telemetry pipeline for a single-node Proxmox homelab: collect, store, test, forecast and alert.

- **collect**: Proxmox API (read-only token), ZFS pool usage, backup job results, GPU state, HTTP health of services
- **store**: DuckDB over Parquet files; raw data is append-only, cleaned tables are rebuilt from it
- **test**: data-quality checks on every load (freshness, gaps, impossible values)
- **forecast**: the date each storage pool fills up at the current rate
- **alert**: rules that push to an ntfy topic, grouped so that one problem gives one message
- **report**: a weekly Markdown summary

Run `labwatch demo` for the offline, 28-day synthetic replay. It prints paths
to the weekly report and recorded notifications. Pass `--output-dir DIR` to
choose a new or empty directory.

The deployment config lives outside the repository. See `deploy/README.md`
for setup and `docs/STATUS.md` for project status.
