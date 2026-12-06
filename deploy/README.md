# Deploy Labwatch

1. Provision the unprivileged `labwatch` system user and group. Install the
   package and its pinned dependency in a Python 3.12 environment with the
   entry point at `/opt/labwatch/venv/bin/labwatch`. Grant the account only
   the local ZFS and GPU access required for the collectors you enable.
2. Copy `config.example.toml` to `/etc/labwatch/config.toml` and provision the
   configured token files under `/etc/labwatch`. Give the `labwatch` group read
   access to the config and credentials and restrict access for other users.
   Use a read-only Proxmox API token. If Proxmox uses a private CA or a
   self-signed certificate, set `[proxmox].ca_file` to a PEM file containing
   the trusted CA or self-signed certificate. HTTPS probes can set their own
   `ca_file` in the corresponding `[[services]]` entry. Relative paths resolve
   beside the config file and must be readable by the service account.
   With no `ca_file`, the client uses the system trust store. Certificate and
   hostname verification remain enabled with either trust store.
   Keep the default data directory at `/var/lib/labwatch`. The service units
   create it for the service account.
3. Install both service and timer pairs in `/etc/systemd/system`. Run
   `systemctl daemon-reload` and `systemctl enable --now labwatch-run.timer labwatch-report.timer`.
   Check the first run with `journalctl -u labwatch-run.service`. The weekly
   report is written to `/var/lib/labwatch/weekly.md`.

The frequent timer runs every 15 minutes. The weekly report runs Mondays at
00:07 UTC. If you change `collection_interval_seconds` or `data_dir`, update
the corresponding timer or service settings too. Writers use the same
nonblocking lock. If schedules overlap at a write, the contending stage exits
with an operational failure. A failed stage withholds the run's success ping.
If a stage raises an exception, the diagnostic includes its class name.

Ntfy and heartbeat use HTTPS by default. For an HTTP-only LAN ntfy server,
set `allow_private_http = true` and `base_url = "http://10.0.0.5"` in `[ntfy]`. <!-- privacy-gate: allow -->
For an HTTP-only heartbeat checker, set `allow_private_http = true` separately
in `[heartbeat]` and use a URL such as `http://192.168.0.5/heartbeat`. Each <!-- privacy-gate: allow -->
HTTP URL must use an RFC 1918 IPv4, IPv4 loopback, IPv6 unique-local
(`fc00::/7`), or IPv6 loopback (`::1`) literal. A bearer token configured for
either HTTP endpoint travels in cleartext on the LAN. `ca_file` requires HTTPS.

To enable the heartbeat, provision a checker outside the monitored host with
an independent notification route. Set its timeout to the collection interval
plus enough grace for normal runtime and delivery retries. For the default
15-minute interval with five minutes of grace, alert after 20 minutes without a
ping. Verify the checker can notify independently by stopping the frequent
timer after a successful ping and waiting through the timeout.
