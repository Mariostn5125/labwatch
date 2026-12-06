"""Strict TOML configuration and lazy external secrets, using only the stdlib.

Heartbeat, report settings and backup reports are optional. Authorization
files for ntfy and heartbeat are optional; each alert kind selects its required
parameter. Lists may be empty. Relative file/directory
paths are relative to the config file, never to the invoking working directory.
Proxmox storage IDs are node/storage/pool; local ZFS IDs are zfs/pool.
"""

from dataclasses import dataclass, field
from enum import StrEnum
import ipaddress
import math
from pathlib import Path
import re
import tomllib
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class ConfigError(ValueError):
    """Invalid configuration or unavailable external secret; safe to display."""


_PRIVATE_HTTP_NETWORKS = tuple(ipaddress.ip_network(network) for network in (
    "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8", "fc00::/7", "::1/128",  # privacy-gate: allow
))


def is_private_http_host(host: str) -> bool:
    """Accept only unscoped IP literals in the configured private and loopback ranges."""
    if "%" in host:
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return any(address in network for network in _PRIVATE_HTTP_NETWORKS)


@dataclass(frozen=True)
class SecretFile:
    """A secret reference; no file access or cached secret until read() is called."""

    path: Path

    def read(self) -> str:
        """Read one nonempty UTF-8 header value without exposing errors' contents."""
        try:
            value = self.path.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError, ValueError):
            raise ConfigError(f"cannot read token file: {self.path}") from None
        if not value or any(ord(char) < 32 or ord(char) == 127 for char in value):
            raise ConfigError(f"invalid token file: {self.path}") from None
        return value


@dataclass(frozen=True)
class RuntimeConfig:
    data_dir: Path
    collection_interval_seconds: int
    http_timeout_seconds: int
    max_attempts: int


@dataclass(frozen=True)
class ProxmoxConfig:
    base_url: str
    token_file: SecretFile
    nodes: tuple[str, ...]
    expected_running_guests: tuple[str, ...]
    storage_pools: tuple[str, ...]
    backup_jobs: tuple[str, ...]
    ca_file: Path | None = None
    timezone: str = "UTC"
    schedule_tolerance_minutes: int = 30

    def __post_init__(self) -> None:
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError, TypeError):
            raise ConfigError("proxmox.timezone: expected an available IANA time zone") from None
        if type(self.schedule_tolerance_minutes) is not int or not 1 <= self.schedule_tolerance_minutes <= 1440:
            raise ConfigError("proxmox.schedule_tolerance_minutes: expected an integer from 1 to 1440")


@dataclass(frozen=True)
class ZFSConfig:
    enabled: bool
    pools: tuple[str, ...]


@dataclass(frozen=True)
class GPUConfig:
    enabled: bool


@dataclass(frozen=True)
class ServiceConfig:
    id: str
    url: str
    expected_status: int
    ca_file: Path | None = None


@dataclass(frozen=True)
class BackupReportConfig:
    id: str
    url: str
    max_age_hours: int = 192
    ca_file: Path | None = None


@dataclass(frozen=True)
class QualityConfig:
    max_age_seconds: int
    max_gap_seconds: int


@dataclass(frozen=True)
class ForecastConfig:
    window_days: int
    minimum_days: int
    minimum_samples: int


@dataclass(frozen=True)
class NtfyConfig:
    base_url: str
    topic: str
    token_file: SecretFile | None
    allow_private_http: bool = False


@dataclass(frozen=True)
class HeartbeatConfig:
    enabled: bool = False
    url: str | None = field(default=None, repr=False)
    token_file: SecretFile | None = field(default=None, repr=False)
    allow_private_http: bool = False


@dataclass(frozen=True)
class ReportConfig:
    backup_savings_max_rows: int = 10


class AlertKind(StrEnum):
    POOL_USAGE = "pool_usage"
    POOL_FULL_WITHIN = "pool_full_within"
    BACKUP_FAILED = "backup_failed"
    BACKUP_MISSING = "backup_missing"
    GUEST_STOPPED = "guest_stopped"
    SERVICE_DOWN = "service_down"
    DATA_STALE = "data_stale"
    COLLECTION_FAILED = "collection_failed"
    BACKUP_STOPPED_SHARE = "backup_stopped_share"
    RESTORE_TEST_FAILED = "restore_test_failed"
    RESTORE_TEST_STALE = "restore_test_stale"


@dataclass(frozen=True)
class AlertConfig:
    id: str
    kind: AlertKind
    entity: str
    cooldown_seconds: int
    threshold_percent: float | None = None
    within_days: int | None = None
    missing_days: int | None = None
    max_age_seconds: int | None = None
    consecutive_failures: int | None = None


@dataclass(frozen=True)
class Config:
    runtime: RuntimeConfig
    proxmox: ProxmoxConfig
    zfs: ZFSConfig
    gpu: GPUConfig
    services: tuple[ServiceConfig, ...]
    quality: QualityConfig
    forecast: ForecastConfig
    ntfy: NtfyConfig
    alerts: tuple[AlertConfig, ...]
    heartbeat: HeartbeatConfig = HeartbeatConfig()
    report: ReportConfig = ReportConfig()
    backup_reports: tuple[BackupReportConfig, ...] = ()


class _Table:
    """Validate shape and scalar types without echoing untrusted input values."""

    def __init__(
        self, value: object, location: str, required: tuple[str, ...],
        optional: tuple[str, ...] = (),
    ) -> None:
        if not isinstance(value, dict):
            raise ConfigError(f"{location}: expected a table")
        if set(value) - set(required) - set(optional):
            raise ConfigError(f"{location}: unknown keys")
        missing = set(required) - set(value)
        if missing:
            raise ConfigError(f"{location}: missing required fields: {', '.join(sorted(missing))}")
        self.values: dict[str, object] = value
        self.location = location

    def text(self, key: str) -> str:
        value = self.values[key]
        if not isinstance(value, str) or not value.strip() or any(
            ord(char) < 32 or ord(char) == 127 for char in value
        ):
            raise ConfigError(f"{self.location}.{key}: expected a nonempty string without controls")
        return value

    def positive(self, key: str) -> int:
        value = self.values[key]
        if type(value) is not int or value <= 0:
            raise ConfigError(f"{self.location}.{key}: expected a positive integer")
        return value

    def boolean(self, key: str) -> bool:
        value = self.values[key]
        if not isinstance(value, bool):
            raise ConfigError(f"{self.location}.{key}: expected a boolean")
        return value

    def strings(self, key: str, *, simple_ids: bool = True) -> tuple[str, ...]:
        value = self.values[key]
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise ConfigError(f"{self.location}.{key}: expected an array of strings")
        for item in value:
            if not item or (simple_ids and not _is_identifier(item)):
                raise ConfigError(f"{self.location}.{key}: invalid identifier")
        if len(set(value)) != len(value):
            raise ConfigError(f"{self.location}.{key}: duplicate identifiers")
        return tuple(value)

    def identifier(self, key: str) -> str:
        value = self.text(key)
        if not _is_identifier(value):
            raise ConfigError(f"{self.location}.{key}: invalid identifier")
        return value

    def path(self, key: str, base_dir: Path) -> Path:
        path = Path(self.text(key))
        return path if path.is_absolute() else base_dir / path

    def url(self, key: str, *, https: bool, allow_private_http: bool = False) -> str:
        value = self.text(key)
        try:
            if any(char.isspace() or char in '\\<>"{}|^`' for char in value):
                raise ValueError
            if re.search(r"%(?![0-9a-fA-F]{2})", value):
                raise ValueError
            parts = urlsplit(value)
            host = parts.hostname
            schemes = ("https",) if https and not allow_private_http else ("http", "https")
            if parts.scheme not in schemes or not host or parts.fragment:
                raise ValueError
            if parts.username is not None or parts.password is not None:
                raise ValueError
            authority_pattern = (
                r"\[[^\[\]]+\](?::[0-9]+)?" if parts.netloc.startswith("[")
                else r"[^:]+(?::[0-9]+)?"
            )
            if re.fullmatch(authority_pattern, parts.netloc) is None:
                raise ValueError
            if parts.port == 0 or parts.netloc.endswith(":"):
                raise ValueError
            private_http = allow_private_http and parts.scheme == "http"
            if (https and parts.query) or (private_http and ("#" in value or "?" in value)):
                raise ValueError
            if not private_http:
                _validate_host(host)
        except (ValueError, UnicodeError):
            protocol = "HTTPS" if https and not allow_private_http else "HTTP(S)"
            raise ConfigError(f"{self.location}.{key}: expected a valid {protocol} URL without credentials") from None
        if private_http and not is_private_http_host(host):
            raise ConfigError(f"{self.location}.{key}: HTTP requires a private or loopback IP literal")
        return value


def _is_identifier(value: str) -> bool:
    return re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value) is not None


def _validate_host(host: str) -> None:
    try:
        ipaddress.ip_address(host)
        return
    except ValueError:
        pass
    ascii_host = host.encode("idna").decode("ascii").removesuffix(".")
    if len(ascii_host) > 253 or re.fullmatch(r"[0-9.]+", ascii_host):
        raise ValueError
    if not all(re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
               for label in ascii_host.split(".")):
        raise ValueError


def _records(value: object, location: str) -> list[object]:
    if not isinstance(value, list):
        raise ConfigError(f"{location}: expected an array of tables")
    return value


def _unique_ids(records: tuple[ServiceConfig | AlertConfig | BackupReportConfig, ...], location: str) -> None:
    if len({record.id for record in records}) != len(records):
        raise ConfigError(f"{location}: duplicate IDs")


def _http_endpoint(table: _Table, base_dir: Path) -> tuple[str, Path | None]:
    url = table.url("url", https=False)
    ca_file = table.path("ca_file", base_dir) if "ca_file" in table.values else None
    if ca_file is not None and urlsplit(url).scheme != "https":
        raise ConfigError(f"{table.location}.ca_file: requires an HTTPS URL")
    return url, ca_file


def _service(value: object, index: int, base_dir: Path) -> ServiceConfig:
    table = _Table(value, f"services[{index}]", ("id", "url", "expected_status"), ("ca_file",))
    status = table.positive("expected_status")
    if not 100 <= status <= 599:
        raise ConfigError(f"{table.location}.expected_status: expected an HTTP status from 100 to 599")
    url, ca_file = _http_endpoint(table, base_dir)
    return ServiceConfig(table.identifier("id"), url, status, ca_file)


def _backup_report(value: object, index: int, base_dir: Path) -> BackupReportConfig:
    table = _Table(value, f"backup_reports[{index}]", ("id", "url"), ("ca_file", "max_age_hours"))
    url, ca_file = _http_endpoint(table, base_dir)
    age = table.positive("max_age_hours") if "max_age_hours" in table.values else 192
    return BackupReportConfig(table.identifier("id"), url, age, ca_file)


def _heartbeat(value: object, base_dir: Path) -> HeartbeatConfig:
    table = _Table(value, "heartbeat", ("enabled",), ("url", "token_file", "allow_private_http"))
    enabled = table.boolean("enabled")
    allow_private_http = table.boolean("allow_private_http") if "allow_private_http" in table.values else False
    if "url" not in table.values and (enabled or "token_file" in table.values):
        raise ConfigError("heartbeat: missing required fields: url")
    return HeartbeatConfig(
        enabled=enabled,
        url=table.url("url", https=True, allow_private_http=allow_private_http) if "url" in table.values else None,
        token_file=SecretFile(table.path("token_file", base_dir)) if "token_file" in table.values else None,
        allow_private_http=allow_private_http,
    )


def _alert(value: object, index: int) -> AlertConfig:
    location = f"alerts[{index}]"
    if not isinstance(value, dict) or "kind" not in value:
        raise ConfigError(f"{location}: missing required field kind or invalid table")
    try:
        kind = AlertKind(value["kind"])
    except (ValueError, TypeError):
        raise ConfigError(f"{location}.kind: unknown alert kind") from None
    parameter = {
        AlertKind.POOL_USAGE: ("threshold_percent",),
        AlertKind.POOL_FULL_WITHIN: ("within_days",),
        AlertKind.BACKUP_MISSING: ("missing_days",),
        AlertKind.DATA_STALE: ("max_age_seconds",),
        AlertKind.COLLECTION_FAILED: ("consecutive_failures",),
        AlertKind.BACKUP_STOPPED_SHARE: ("threshold_percent",),
    }.get(kind, ())
    table = _Table(value, location, ("id", "kind", "entity", "cooldown_seconds") + parameter)
    threshold: float | None = None
    if kind in (AlertKind.POOL_USAGE, AlertKind.BACKUP_STOPPED_SHARE):
        number = table.values["threshold_percent"]
        if type(number) not in (int, float) or not 0 <= number <= 100 or not math.isfinite(number):
            raise ConfigError(f"{location}.threshold_percent: expected a finite percentage from 0 to 100")
        threshold = float(number)
    return AlertConfig(
        id=table.identifier("id"), kind=kind, entity=table.text("entity"),
        cooldown_seconds=table.positive("cooldown_seconds"), threshold_percent=threshold,
        within_days=table.positive("within_days") if kind == AlertKind.POOL_FULL_WITHIN else None,
        missing_days=table.positive("missing_days") if kind == AlertKind.BACKUP_MISSING else None,
        max_age_seconds=table.positive("max_age_seconds") if kind == AlertKind.DATA_STALE else None,
        consecutive_failures=table.positive("consecutive_failures") if kind == AlertKind.COLLECTION_FAILED else None,
    )


def _validate_references(config: Config) -> None:
    proxmox = config.proxmox
    for field, entities, kinds in (
        ("storage_pools", proxmox.storage_pools, ("storage",)),
        ("expected_running_guests", proxmox.expected_running_guests, ("qemu", "lxc")),
    ):
        for entity in entities:
            parts = entity.split("/")
            if (len(parts) != 3 or parts[0] not in proxmox.nodes
                    or parts[1] not in kinds or not _is_identifier(parts[2])):
                raise ConfigError(f"proxmox.{field}: expected configured-node/resource-kind/id")
    pools = set(proxmox.storage_pools) | {f"zfs/{pool}" for pool in config.zfs.pools}
    # Source IDs describe configured collectors, never dynamically discovered data.
    sources = {"source/proxmox"}
    report_ids = {report.id for report in config.backup_reports}
    monitored_entities = (
        set(proxmox.nodes) | set(proxmox.expected_running_guests)
        | set(proxmox.storage_pools) | set(proxmox.backup_jobs)
        | {service.id for service in config.services} | report_ids
    )
    if config.zfs.enabled:
        sources.add("source/zfs")
        monitored_entities.update(f"zfs/{pool}" for pool in config.zfs.pools)
    if config.gpu.enabled:
        sources.add("source/gpu")
    if config.services:
        sources.add("source/http")
    if report_ids:
        sources.add("source/reports")
    entities_by_kind = {
        AlertKind.POOL_USAGE: pools,
        AlertKind.POOL_FULL_WITHIN: pools,
        AlertKind.BACKUP_FAILED: set(proxmox.backup_jobs),
        AlertKind.BACKUP_MISSING: set(proxmox.backup_jobs),
        AlertKind.GUEST_STOPPED: set(proxmox.expected_running_guests),
        AlertKind.SERVICE_DOWN: {service.id for service in config.services},
        AlertKind.DATA_STALE: sources | monitored_entities,
        AlertKind.COLLECTION_FAILED: sources,
        AlertKind.BACKUP_STOPPED_SHARE: set(proxmox.backup_jobs),
        AlertKind.RESTORE_TEST_FAILED: report_ids,
        AlertKind.RESTORE_TEST_STALE: report_ids,
    }
    for index, alert in enumerate(config.alerts):
        if alert.entity not in entities_by_kind[alert.kind]:
            raise ConfigError(f"alerts[{index}].entity: no configured entity for this alert kind")


def load_config(path: str | Path) -> Config:
    """Read, validate and freeze TOML without touching secret files or the network."""
    path = Path(path).absolute()
    try:
        with path.open("rb") as stream:
            document = tomllib.load(stream)
    except (OSError, ValueError, RecursionError):
        # TOML and OS exception text can contain untrusted values or file contents.
        raise ConfigError(f"cannot read valid TOML configuration: {path}") from None
    root = _Table(document, "config", (
        "runtime", "proxmox", "zfs", "gpu", "services", "quality", "forecast", "ntfy", "alerts",
    ), ("heartbeat", "report", "backup_reports"))
    runtime = _Table(root.values["runtime"], "runtime", (
        "data_dir", "collection_interval_seconds", "http_timeout_seconds", "max_attempts",
    ))
    proxmox = _Table(root.values["proxmox"], "proxmox", (
        "base_url", "token_file", "nodes", "expected_running_guests", "storage_pools", "backup_jobs",
    ), ("ca_file", "timezone", "schedule_tolerance_minutes"))
    zfs = _Table(root.values["zfs"], "zfs", ("enabled", "pools"))
    gpu = _Table(root.values["gpu"], "gpu", ("enabled",))
    quality = _Table(root.values["quality"], "quality", ("max_age_seconds", "max_gap_seconds"))
    forecast = _Table(root.values["forecast"], "forecast", ("window_days", "minimum_days", "minimum_samples"))
    ntfy = _Table(root.values["ntfy"], "ntfy", ("base_url", "topic"), ("token_file", "allow_private_http"))
    ntfy_allow_private_http = ntfy.boolean("allow_private_http") if "allow_private_http" in ntfy.values else False
    report = _Table(root.values.get("report", {}), "report", (), ("backup_savings_max_rows",))
    config = Config(
        runtime=RuntimeConfig(
            runtime.path("data_dir", path.parent), runtime.positive("collection_interval_seconds"),
            runtime.positive("http_timeout_seconds"), runtime.positive("max_attempts"),
        ),
        proxmox=ProxmoxConfig(
            proxmox.url("base_url", https=True), SecretFile(proxmox.path("token_file", path.parent)),
            proxmox.strings("nodes"), proxmox.strings("expected_running_guests", simple_ids=False),
            proxmox.strings("storage_pools", simple_ids=False), proxmox.strings("backup_jobs"),
            proxmox.path("ca_file", path.parent) if "ca_file" in proxmox.values else None,
            proxmox.text("timezone") if "timezone" in proxmox.values else "UTC",
            proxmox.positive("schedule_tolerance_minutes") if "schedule_tolerance_minutes" in proxmox.values else 30,
        ),
        zfs=ZFSConfig(zfs.boolean("enabled"), zfs.strings("pools")),
        gpu=GPUConfig(gpu.boolean("enabled")),
        services=tuple(
            _service(value, index, path.parent)
            for index, value in enumerate(_records(root.values["services"], "services"))
        ),
        quality=QualityConfig(quality.positive("max_age_seconds"), quality.positive("max_gap_seconds")),
        forecast=ForecastConfig(
            forecast.positive("window_days"), forecast.positive("minimum_days"),
            forecast.positive("minimum_samples"),
        ),
        ntfy=NtfyConfig(
            ntfy.url("base_url", https=True, allow_private_http=ntfy_allow_private_http), ntfy.identifier("topic"),
            SecretFile(ntfy.path("token_file", path.parent)) if "token_file" in ntfy.values else None,
            allow_private_http=ntfy_allow_private_http,
        ),
        alerts=tuple(
            _alert(value, index)
            for index, value in enumerate(_records(root.values["alerts"], "alerts"))
        ),
        heartbeat=_heartbeat(root.values["heartbeat"], path.parent) if "heartbeat" in root.values else HeartbeatConfig(),
        report=ReportConfig(report.positive("backup_savings_max_rows"))
        if "backup_savings_max_rows" in report.values else ReportConfig(),
        backup_reports=tuple(
            _backup_report(value, index, path.parent)
            for index, value in enumerate(_records(root.values.get("backup_reports", []), "backup_reports"))
        ),
    )
    if config.forecast.minimum_days > config.forecast.window_days:
        raise ConfigError("forecast.minimum_days: must not exceed window_days")
    if config.forecast.minimum_samples > config.forecast.window_days:
        raise ConfigError("forecast.minimum_samples: must not exceed window_days (one point per day)")
    _unique_ids(config.services, "services")
    _unique_ids(config.backup_reports, "backup_reports")
    _unique_ids(config.alerts, "alerts")
    _validate_references(config)
    return config
