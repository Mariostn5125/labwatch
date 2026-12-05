# labwatch

A telemetry pipeline for a single-node Proxmox homelab: collect, store, test, forecast and alert.

- **collect**: Proxmox API (read-only token), ZFS pool usage, backup job results, GPU state, HTTP health of services
- **store**: DuckDB over Parquet files; raw data is append-only, cleaned tables are rebuilt from it
- **test**: data-quality checks on every load (freshness, gaps, impossible values)
- **forecast**: the date each storage pool fills up at the current rate
- **alert**: rules that push to an ntfy topic, grouped so that one problem gives one message
- **report**: a weekly Markdown summary

Demo data is synthetic. The deployment config (hosts, tokens) lives outside the repository.

Status: planned. See `docs/`.
