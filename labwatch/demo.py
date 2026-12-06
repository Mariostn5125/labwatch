"""Replay packaged synthetic collector exchanges without live I/O."""

from dataclasses import replace
from datetime import datetime
from itertools import count
import json
from pathlib import Path
from tempfile import gettempdir, mkdtemp
from uuid import NAMESPACE_URL, UUID, uuid5

from labwatch import report, schedule
from labwatch.collectors.base import (
    CollectionContext, FixedClock, FixtureRunner, FixtureTransport, HTTPRequest, HTTPResponse,
)
from labwatch.config import HeartbeatConfig, SecretFile, load_config
from labwatch.rebuild import MONITORING_EXPECTATIONS_FILE, _ReplayEvidence


_DATA = Path(__file__).with_name("demo_data")
_PRODUCTION_DATA = Path("/var/lib/labwatch")


class DemoOutputError(ValueError):
    """The output directory is unsuitable for a fresh demo replay."""


class _DemoAuthorization(SecretFile):
    def read(self) -> str:
        return "PVEAPIToken=demo-reader@demo-realm!demo-fixture=synthetic-demo"  # privacy-gate: allow


class _NtfyRecorder:
    def __init__(self, url: str, statuses: list[int]) -> None:
        self.url = url
        self.statuses = iter(statuses)
        self.messages: list[dict[str, str | int]] = []
        self.clock: FixedClock

    def request(self, request: HTTPRequest) -> HTTPResponse:
        headers = dict(request.headers)
        if (request.method != "POST" or request.url != self.url or request.body is None
                or set(headers) != {"content-type", "title", "priority"}):
            raise AssertionError("unexpected demo notification request")
        status = next(self.statuses, 200)
        self.messages.append({
            "attempted_at": self.clock.now().isoformat(),
            "title": headers["title"],
            "priority": int(headers["priority"]),
            "body": request.body.decode("utf-8"),
            "response_status": status,
        })
        return HTTPResponse(status, b"", elapsed_ms=1)


def _check_data_dir(directory: Path) -> None:
    if directory.is_relative_to(_PRODUCTION_DATA):
        raise DemoOutputError("demo output overlaps the production data directory")
    markers = (".write.lock", "analytics.duckdb", "state.duckdb", MONITORING_EXPECTATIONS_FILE)
    for ancestor in (directory, *directory.parents):
        if any((ancestor / marker).exists() or (ancestor / marker).is_symlink() for marker in markers):
            raise DemoOutputError("demo output is inside a labwatch data directory")


def _prepare_output(output_dir: Path | None) -> Path:
    if output_dir is None:
        parent = Path(gettempdir())
        _check_data_dir(parent.absolute())
        _check_data_dir(parent.resolve())
        return Path(mkdtemp(prefix="labwatch-demo-")).resolve()
    if output_dir.absolute().is_relative_to(_PRODUCTION_DATA):
        raise DemoOutputError("demo output overlaps the production data directory")
    directory = output_dir.resolve()
    _check_data_dir(directory)
    if directory.exists() and (not directory.is_dir() or any(directory.iterdir())):
        raise DemoOutputError("demo output must be a new or empty directory")
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def run(output_dir: Path | None = None) -> Path:
    """Run scheduled collections and publish the final report and fake deliveries."""
    manifest = json.loads((_DATA / "manifest.json").read_text(encoding="utf-8"))
    if manifest["schema_version"] != 1:
        raise ValueError("unsupported demo manifest")
    directory = _prepare_output(output_dir)
    config_path = directory / "demo.toml"
    with config_path.open("x", encoding="utf-8") as stream:
        stream.write((_DATA / "config.toml").read_text(encoding="utf-8"))
    config = load_config(config_path)
    config = replace(
        config, heartbeat=HeartbeatConfig(),
        proxmox=replace(config.proxmox, token_file=_DemoAuthorization(config.proxmox.token_file.path)),
    )
    if config.runtime.data_dir.resolve() != directory or config.ntfy.token_file is not None:
        raise ValueError("demo config must use isolated storage and unauthenticated delivery")
    if config.runtime.collection_interval_seconds != manifest["collection_interval_seconds"]:
        raise ValueError("demo cadence differs from the manifest")
    recorder = _NtfyRecorder(f"{config.ntfy.base_url}/{config.ntfy.topic}", manifest["ntfy_statuses"])
    deliveries = count()

    def delivery_id() -> UUID:
        return uuid5(NAMESPACE_URL, f"labwatch/demo/v1/delivery/{next(deliveries)}")

    common = manifest["recordings"]
    replay = _ReplayEvidence()
    for index, step in enumerate(manifest["steps"], start=1):
        if "skipped" in step:
            continue
        clock = FixedClock(datetime.fromisoformat(step["collected_at"]))
        http = FixtureTransport.from_entries(common[item] if isinstance(item, str) else item for item in step["http"])
        runner = FixtureRunner.from_entries(common[item] for item in step["commands"])
        recorder.clock = clock
        context = CollectionContext(f"demo-{index:02d}", config, clock, http, runner)
        failures = schedule.run(context, delivery_http=recorder, delivery_id_factory=delivery_id, _replay=replay)
        http.assert_exhausted()
        runner.assert_exhausted()
        if failures != tuple(step.get("stage_failures", ())):
            raise ValueError(f"demo step {index} had unexpected stage outcomes: {failures}")

    report.run(config, clock=FixedClock(datetime.fromisoformat(manifest["report_at"])), output=directory / "report.md")
    (directory / "fake-ntfy.json").write_text(json.dumps(recorder.messages, indent=2) + "\n", encoding="utf-8")
    return directory
