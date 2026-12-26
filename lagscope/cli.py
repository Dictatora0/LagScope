"""LagScope command interface shared with the upstream compatibility adapter."""
import json
import os
import re
import sys
from contextlib import contextmanager, redirect_stdout
from enum import Enum
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterator, Optional
from uuid import UUID

import requests
import typer
import uvicorn
from pydantic import ValidationError

from lagscope.events import Webhook
from holmes.utils.file_utils import write_json_file

if TYPE_CHECKING:
    from holmes.config import Config
    from holmes.plugins.sources.prometheus.plugin import AlertManagerSource
    from lagscope.store import Store


incident_app = typer.Typer(
    no_args_is_help=True,
    name="lagscope",
    help="LagScope · Trace Kafka consumer lag across HTTP, connection pools and SQL.",
)


class Policy(str, Enum):
    TREE = "tree"
    FIXED = "fixed"
    DYNAMIC = "dynamic"
    HYBRID = "hybrid"
    AGENT = "agent"
    RULES = "rules"


def output(data: object) -> None:
    typer.echo(json.dumps(data, ensure_ascii=False, default=str))


@contextmanager
def database() -> Iterator["Store"]:
    try:
        db = import_module("lagscope.store")
    except ModuleNotFoundError as exc:
        if exc.name not in ("psycopg", "psycopg_pool"):
            raise
        raise typer.BadParameter("LagScope requires psycopg and psycopg-pool. Reinstall the package.") from None
    try:
        yield db.Store()
    except db.Overloaded:
        typer.echo("Incident queue full. Retry the entire batch later.", err=True)
        raise typer.Exit(1) from None
    except db.Busy:
        typer.echo("An investigation is already active.", err=True)
        raise typer.Exit(1) from None
    except db.psycopg.Error:
        typer.echo("Incident database unavailable. Check the socket and run lagscope init.", err=True)
        raise typer.Exit(1) from None
    except KeyError:
        typer.echo("Incident or investigation not found.", err=True)
        raise typer.Exit(1) from None
    except (ValueError, OSError):
        raise typer.BadParameter("Invalid incident input or unavailable snapshot") from None


def enqueue_alertmanager(config: "Config", limit: Optional[int], output_file: Optional[str]) -> None:
    """Bridge for the vendored CLI. Both commands use the same ingestion path."""
    _receive(config.create_alertmanager_source, limit, output_file)


def _receive(source: Callable[[], "AlertManagerSource"], limit: Optional[int],
             output_file: Optional[str]) -> None:
    if limit is not None and not 1 <= limit <= 200:
        raise typer.BadParameter("Select 1 to 200 alerts with -n")
    with database() as db:
        try:
            # The upstream source can inherit Rich's stdout logger. Keep the
            # single-threaded command's stdout a single JSON document.
            with redirect_stdout(sys.stderr):
                alerts = source().fetch_alerts()
        except (ValueError, OSError, requests.RequestException, KeyError):
            raise typer.BadParameter("Could not load Alertmanager data. Check the source and filters.") from None
        if limit is not None:
            alerts = alerts[:limit]
        if len(alerts) > 200:
            raise typer.BadParameter("More than 200 alerts. Narrow the filters or specify -n.")
        try:
            receipts = db.receive(Webhook.from_alertmanager(alerts)) if alerts else []
        except ValidationError:
            raise typer.BadParameter(
                "Invalid alert batch. Require env, group and alertname labels and active/firing/resolved alerts."
            ) from None
    if output_file:
        write_json_file(output_file, receipts)
    output(receipts)


@incident_app.command("init")
def initialize() -> None:
    """Apply migrations to the running project database."""
    with database() as db:
        db.migrate()
        db.ready()
    typer.echo("Incident schema ready")


@incident_app.command()
def collect(config: Path = typer.Option(..., "--config", exists=True, dir_okay=False)) -> None:
    """Continuously sample one configured Kafka route into immutable snapshots."""
    with database() as db:
        import_module("lagscope.collector").collect(config, db)


@incident_app.command("import")
def import_snapshot(path: Path = typer.Argument(..., exists=True, dir_okay=False)) -> None:
    """Import scoped telemetry from JSON or JSONL."""
    with database() as db:
        import_module("lagscope.import_data").load(path, db)


@incident_app.command()
def submit(path: Path = typer.Argument(..., exists=True, dir_okay=False)) -> None:
    """Submit a firing/resolved Alertmanager webhook envelope."""
    with database() as db:
        if path.stat().st_size > 5_000_000:
            raise typer.BadParameter("Webhook file too large")
        output(db.receive(Webhook.model_validate_json(path.read_bytes())))


@incident_app.command("list")
def list_incidents(
    limit: int = typer.Option(20, min=1, max=100),
    offset: int = typer.Option(0, min=0),
) -> None:
    """List incident IDs, notification and investigation counts."""
    with database() as db:
        output(db.incidents(offset, limit))


@incident_app.command()
def show(job_id: UUID, summary: bool = typer.Option(False, "--summary")) -> None:
    """Read an investigation, its attempts, evidence and verified report."""
    with database() as db:
        job = db.job(job_id)
        if summary and job["report"]:
            import_module("lagscope.demo").render(job)
        else:
            output(job)


@incident_app.command()
def restart(incident_id: UUID, replay: bool = typer.Option(False, "--replay")) -> None:
    """Start a new generation using the latest or previously pinned snapshot."""
    with database() as db:
        output({"job_id": db.restart(incident_id, "replay" if replay else "latest")})


@incident_app.command()
def cancel(job_id: UUID) -> None:
    """Cancel an active investigation."""
    with database() as db:
        if not db.cancel(job_id):
            db.job(job_id)
            raise typer.BadParameter("Investigation is already terminal")
        output({"job_id": job_id, "state": "cancelled"})


@incident_app.command()
def worker(
    once: bool = typer.Option(False, "--once", help="Try to claim a single investigation and exit."),
    policy: Policy = typer.Option(Policy.TREE, "--policy"),
) -> None:
    """Run an isolated worker using the offline transport. No general tool discovery."""
    with database() as db:
        import_module("lagscope.worker").run_worker(once=once, policy=policy.value, store=db)


@incident_app.command()
def replay(missing: bool = typer.Option(False, "--missing")) -> None:
    """Run the bundled offline example without a database or model endpoint."""
    with database():
        import_module("lagscope.demo").demo(False, missing=missing)


@incident_app.command()
def pull(
    file: Optional[Path] = typer.Option(None, "--file", exists=True, dir_okay=False),
    url: Optional[str] = typer.Option(None, "--url"),
    alertname: Optional[str] = typer.Option(None, "--alertname", help="Regular expression for alert IDs."),
    labels: Optional[str] = typer.Option(None, "--filter", help="Alertmanager label matcher."),
    limit: Optional[int] = typer.Option(None, "--limit", "-n", min=1, max=200),
    output_file: Optional[str] = typer.Option(None, "--output"),
) -> None:
    """Enqueue active alerts from an Alertmanager API or a JSON array."""
    if (file is None) == (url is None):
        raise typer.BadParameter("Choose exactly one of --file and --url.")
    if file is not None and (labels or file.stat().st_size > 5_000_000):
        raise typer.BadParameter("File input is limited to 5 MB. --filter requires --url.")
    try:
        pattern = re.compile(alertname) if alertname else None
    except re.error:
        raise typer.BadParameter("Invalid --alertname pattern.") from None

    def source() -> "AlertManagerSource":
        plugin = import_module("holmes.plugins.sources.prometheus.plugin")
        return plugin.AlertManagerSource(
            url=url, filepath=file, alertname_filter=pattern, label_filter=labels,
            username=os.getenv("LAGSCOPE_ALERT_USER"), password=os.getenv("LAGSCOPE_ALERT_PASSWORD"),
        )

    _receive(source, limit, output_file)


@incident_app.command()
def serve(port: int = typer.Option(8741, min=1, max=65535)) -> None:
    """Serve the API and read-only dashboard on loopback."""
    uvicorn.run("lagscope.server:app", host="127.0.0.1", port=port)


def _version(show: bool) -> None:
    if show:
        typer.echo(f"LagScope {version('lagscope')}")
        raise typer.Exit()


@incident_app.callback()
def main(
    show_version: bool = typer.Option(False, "--version", callback=_version, is_eager=True),
) -> None:
    """LagScope · Trace Kafka consumer lag across HTTP, connection pools and SQL."""


def run() -> None:
    incident_app(prog_name="lagscope")
