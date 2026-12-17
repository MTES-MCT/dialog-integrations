import json
import sys
from pathlib import Path
from typing import Annotated
from urllib.parse import urlparse

import typer
from loguru import logger

import registry
from report.notifier import Notifier
from report.summary import render_summary
from report.tchap_bot import TchapBot
from run.organization import BaseIntegration
from settings import Organization

# Neither loguru nor Typer may print a failing frame's variables: a source's credentials
# would land in the CI log, public like the repository.
logger.remove()
logger.add(sys.stderr, diagnose=False)

app = typer.Typer(help="Dialog CLI", pretty_exceptions_show_locals=False)


def comma_list(raw: str) -> list[str]:
    return raw.split(",")


IdsOption = Annotated[
    list | None, typer.Option(parser=comma_list, help="List of ids to restrict to.")
]
UpdateOption = Annotated[bool | None, typer.Option(help="Update existing regulations")]
EnvOption = Annotated[str, typer.Option(help="Environment: dev or prod")]
DryRunOption = Annotated[
    bool,
    typer.Option("--dry-run", help="Compute everything, write nothing, print the report."),
]
ForceDeletionsOption = Annotated[
    bool,
    typer.Option(
        "--force-deletions",
        help="Release a deletion or closure batch held by its cap.",
    ),
]
ForceUpdatesOption = Annotated[
    bool,
    typer.Option(
        "--force-updates",
        help="Release an update batch held by its cap.",
    ),
]
JsonOption = Annotated[
    bool,
    typer.Option("--json", help="Print the run result as JSON on stdout (for CI)."),
]
SummaryOption = Annotated[
    str | None,
    typer.Option(
        "--summary",
        help="Append a markdown summary of the run to this file (CI: $GITHUB_STEP_SUMMARY).",
    ),
]


@app.command()
def integrate(
    organization: Organization,  # type: ignore[valid-type]
    identifiers: IdsOption = None,
    update_existing: UpdateOption = None,
    env: EnvOption = "dev",
    dry_run: DryRunOption = False,
    force_deletions: ForceDeletionsOption = False,
    force_updates: ForceUpdatesOption = False,
    json_output: JsonOption = False,
    summary: SummaryOption = None,
):
    """Sync data for a specific organization to Dialog API."""
    dialog_integration = BaseIntegration.from_organization(organization.name, env=env)
    entry = registry.entry(organization.name)
    if entry and entry.paused:
        dialog_integration.paused_sources = frozenset(entry.paused)
    label = getattr(dialog_integration.organization_settings, "env", env)
    logger.info(f"Integrating measures for organization: {organization.name} (env: {label})")
    # The host written to, so the Tchap report files the run under its target.
    base_url = dialog_integration.organization_settings.base_url or ""
    target = urlparse(base_url).hostname or base_url.strip("/")

    records: list = []
    sink = logger.add(lambda m: records.append(m.record), level="WARNING") if summary else None
    try:
        outcome = dialog_integration.integrate_regulations(
            limit_to=identifiers,
            update_existing=update_existing,
            dry_run=dry_run,
            force_deletions=force_deletions,
            force_updates=force_updates,
        )
    except Exception as error:
        if sink is not None:
            logger.remove(sink)
        if summary:
            _append_summary(
                summary, render_summary(organization.name, target, None, records, repr(error))
            )
        if not json_output:
            raise
        # A crashed run still reports its target: without it the Tchap report would
        # file a staging failure under production.
        logger.exception(f"Integration failed for {organization.name}")
        typer.echo(json.dumps({"success": False, "target": target}, ensure_ascii=False))
        raise typer.Exit(code=1)
    if sink is not None:
        logger.remove(sink)
    if summary:
        _append_summary(summary, render_summary(organization.name, target, outcome, records))

    # Logs go to stderr, so `dialog integrate ... --json > result.json` stays clean.
    if json_output:
        result = outcome.to_result()
        result["target"] = target
        typer.echo(json.dumps(result, ensure_ascii=False))
    elif dry_run:
        typer.echo(outcome.report)

    # Outages and refusals do not fail the run; a failed source or a refused key turns this
    # organization's job red, whatever the others did.
    if outcome.failed_sources or outcome.credentials_refused:
        logger.error(
            f"{organization.name}: failed sources {outcome.failed_sources}, "
            f"key refused {outcome.credentials_refused}"
        )
        raise typer.Exit(code=1)


def read_results(directory: Path, expected: list[str]) -> dict[str, str]:
    """The results the integration jobs left, keyed `result_{org}` as the notifier reads them.

    An expected organization without a file died before writing it: it is reported as
    a failure, never left out of the message.
    """
    found = {
        path.stem: path.read_text(encoding="utf-8").strip()
        for path in sorted(directory.glob("result_*.json"))
    }
    for organization in expected:
        found.setdefault(f"result_{organization}", "")
    return {key: value or '{"success": false}' for key, value in found.items()}


def _append_summary(path: str, markdown: str) -> None:
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(markdown)


@app.command()
def publish(
    organization: Organization,  # type: ignore[valid-type]
    env: EnvOption = "dev",
):
    """Publish all measures"""
    dialog_integration = BaseIntegration.from_organization(organization.name, env=env)
    logger.info(f"Publishing measures for organization: {organization.name} (env: {env})")
    dialog_integration.publish_regulations()


@app.command()
def notify(
    results: Annotated[
        str | None, typer.Option(help='JSON results, {"result_{org}": result}')
    ] = None,
    results_dir: Annotated[
        str | None, typer.Option(help="Folder of result_{org}.json files written by the jobs")
    ] = None,
    expected: Annotated[
        str | None,
        typer.Option(help="Comma-separated organizations that ran; a missing result is a failure"),
    ] = None,
    run_url: Annotated[
        str | None, typer.Option(help="The CI run page, linked at the end of the message")
    ] = None,
    dry_run: Annotated[bool, typer.Option(help="Render the message without posting it")] = False,
):
    """Notify Tchap with integration results."""
    try:
        results_data = json.loads(results) if results else {}
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON results: {e}")
        raise typer.Exit(code=1)
    if results_dir is not None:
        results_data |= read_results(Path(results_dir), comma_list(expected) if expected else [])

    logger.info(f"Processing integration results: {results_data}")
    body, formatted_body = Notifier().format_message(results_data, run_url)
    if dry_run:
        typer.echo(body)
        typer.echo("\n--- formatted_body (HTML) ---\n")
        typer.echo(formatted_body)
        return

    TchapBot().send(body, formatted_body)
