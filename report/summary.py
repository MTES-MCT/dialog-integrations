"""The run summary of one organization, in markdown, for the GitHub run page.

Counters come from the run's outcome and alerts from a loguru sink, never from parsing a log.
"""

from collections.abc import Iterable, Mapping

from report.notifier import DOWN, OK, REVIEW, Notifier
from sync.outcome import IntegrationOutcome

# Beyond this, a list of alerts says "something is very wrong" better than its content.
MAX_LINES_PER_LEVEL = 100


def render_summary(
    organization: str,
    target: str,
    outcome: IntegrationOutcome | None,
    records: Iterable[Mapping],
    failure: str | None = None,
) -> str:
    """Markdown for one run. `failure` is the exception that ended it, when it crashed."""
    lines = [f"## {organization} — {target}", ""]

    if failure is not None:
        lines += [f"❌ **Échec de l'intégration** : `{failure}`", ""]
    if outcome is not None:
        result = outcome.to_result()
        if outcome.dry_run:
            planned = ", ".join(
                f"{n} {Notifier.HELD_LABELS.get(op, op)}"
                for op, n in sorted(outcome.planned.items())
            )
            lines += [f"🧪 Simulation, rien n'a été écrit. Prévu : {planned or 'rien'}", ""]
        else:
            down, review = Notifier.down_lines(result), Notifier.review_lines(result)
            icon = DOWN if down else REVIEW if review else OK
            lines += [f"{icon} {Notifier.headline(result) or 'aucune écriture'}", ""]
            news = Notifier.news_lines(result)
            details = down + review + news
            lines += [f"- {line}" for line in details] + ([""] if details else [])
            lines += _expected(outcome)
        lines += _datasets_table(outcome.datasets)
        lines += [
            "<details><summary>Rapport de synchronisation</summary>",
            "",
            "```text",
            outcome.report.strip("\n"),
            "```",
            "",
            "</details>",
            "",
        ]

    by_level: dict[str, list[str]] = {"ERROR": [], "WARNING": []}
    for record in records:
        level = record["level"].name if hasattr(record["level"], "name") else str(record["level"])
        message = str(record["message"]).strip()
        by_level.setdefault("ERROR" if level in ("ERROR", "CRITICAL") else "WARNING", []).append(
            f"- `{record.get('name', '?')}` : {message}"
        )
    for level, title in (("ERROR", "Erreurs"), ("WARNING", "Alertes")):
        entries = by_level[level]
        if not entries:
            continue
        lines += [f"### {title} ({len(entries)})", ""]
        lines += entries[:MAX_LINES_PER_LEVEL]
        if len(entries) > MAX_LINES_PER_LEVEL:
            lines.append(f"- … et {len(entries) - MAX_LINES_PER_LEVEL} autres")
        lines.append("")
    return "\n".join(lines) + "\n"


def _datasets_table(datasets: list[dict]) -> list[str]:
    if not datasets:
        return []
    rows = [
        "| Jeu | Arrêtés | Mesures | Restrictions du jeu | Retenues | Part retenue |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for d in datasets:
        restrictions, retained = d.get("restrictions"), d.get("retained")
        share = (
            f"{100 * retained / restrictions:.1f} %".replace(".", ",")
            if isinstance(restrictions, int) and restrictions > 0 and isinstance(retained, int)
            else "—"
        )
        rows.append(
            f"| {d.get('label', '')} | {d.get('regulations', 0)} | {d.get('measures', 0)} "
            f"| {restrictions if restrictions is not None else '—'} "
            f"| {retained if retained is not None else '—'} | {share} |"
        )
    return rows + [""]


def _expected(outcome: IntegrationOutcome) -> list[str]:
    """What happens every night and stays out of Tchap: tonight's counts, the known ones."""
    parts = []
    if outcome.rejections:
        parts.append(f"{outcome.rejections} écritures refusées par DiaLog")
    if outcome.refused:
        parts.append(f"{outcome.refused} écartés par la pipeline")
    if outcome.rejected_locations:
        parts.append(
            f"{outcome.rejected_locations} emprises écartées par DiaLog dans "
            f"{outcome.regulations_with_rejected_locations} arrêtés écrits"
        )
    tonight = f"Cette nuit : {', '.join(parts)}" if parts else "Cette nuit : rien d'écarté"
    if not outcome.state_saved:
        # Nothing compared tonight (`--identifiers`, every source frozen): no count to give.
        return [tonight, ""]
    known = (
        f"Pas entièrement dans DiaLog : {outcome.left_out_known} connus, "
        f"{outcome.left_out_resolved} levés cette nuit"
    )
    return [tonight, "", known, ""]
