"""The daily Tchap report, formatted from the `--json` result of every organization's run
(keyed `result_{org}`); `report.tchap_bot` posts it.

One line per organization, with its regulations, measures and share of the dataset retained
(one line per dataset when it has several) and the night's writes: ✅ when it ran as it
should, ✅🟠 when the source works but something casts a doubt on it (minor manual review),
❌ with its reason when a source is down. A regulation not wholly in DiaLog is expected: it
is in the GitHub run summary only.
"""

import html
import json
from datetime import datetime

from dialog.failures import CREDENTIAL_CAUSES
from sync import left_out as reasons

# Runs against any other host (a staging) are filed under their own section.
PRODUCTION_HOST = "dialog.beta.gouv.fr"

OK, REVIEW, DOWN = "✅", "✅🟠", "❌"


class Notifier:
    """Turn the integration results into the message the team reads in Tchap."""

    def format_message(self, results_data: dict, run_url: str | None = None) -> tuple[str, str]:
        """The message as (plain text, HTML)."""
        now = datetime.now().strftime("%d/%m/%Y %H:%M")
        title = "Rapport d'intégration Open Data"

        text_lines = [title, f"Rapport généré le {now}."]
        html_parts: list[str] = []

        results = self._parse_results(results_data)
        if not results:
            # The integration job produced nothing: an anomaly to report.
            anomaly = "Aucun résultat d'intégration reçu."
            text_lines += ["", f"{DOWN} {anomaly}"]
            html_parts.append(f"<ul><li>{DOWN} <strong>{anomaly}</strong></li></ul>")

        # Production first: the team reads what is live before what is under review.
        production = [(org, r) for org, r in results if self._target(r) in (None, PRODUCTION_HOST)]
        staging = [(org, r) for org, r in results if self._target(r) not in (None, PRODUCTION_HOST)]
        hosts = sorted({self._target(r) or "" for _, r in staging})
        for heading, group, single_host in (
            ("Production", production, True),
            (f"Staging — {', '.join(hosts)}", staging, len(hosts) == 1),
        ):
            if not group:
                continue
            text_lines += ["", heading]
            html_items: list[str] = []
            for org, result in group:
                # With several staging hosts, each organization names its own.
                target = self._target(result)
                if not single_host and target:
                    org = f"{org} [{target}]"
                text, item = self._format_organization(org, result)
                text_lines += text
                html_items.append(item)
            html_parts.append(
                f"<p><strong>{html.escape(heading, quote=False)}</strong></p>"
                f"<ul>{''.join(html_items)}</ul>"
            )

        if run_url:
            text_lines += ["", f"Rapport détaillé : {run_url}"]
            html_parts.append(f'<p><a href="{html.escape(run_url)}">Rapport détaillé</a></p>')
        formatted_body = f"<h4>{title}</h4><p>Rapport généré le {now}.</p>{''.join(html_parts)}"
        return "\n".join(text_lines), formatted_body

    @staticmethod
    def _parse_results(results_data: dict) -> list[tuple[str, dict]]:
        """The (organization, result) pairs, sorted: a GitHub matrix does not guarantee its
        output order. An unreadable result counts as a failure."""
        results = []
        for key, raw in sorted(results_data.items()):
            if not key.startswith("result_"):
                continue
            try:
                result = json.loads(raw) if isinstance(raw, str) else raw
            except (json.JSONDecodeError, TypeError):
                result = {}
            if not isinstance(result, dict):
                result = {}
            results.append((key.removeprefix("result_"), result))
        return results

    @staticmethod
    def _target(result: dict) -> str | None:
        target = result.get("target")
        return target if isinstance(target, str) and target else None

    def _format_organization(self, org: str, result: dict) -> tuple[list[str], str]:
        """One organization: the text lines, and the HTML list item."""
        down = self.down_lines(result)
        review = self.review_lines(result)
        icon = DOWN if down else REVIEW if review else OK
        headline = self.headline(result)
        datasets = self.datasets(result)
        details = (datasets if len(datasets) > 1 else []) + down

        # Writes alone follow the name; a volume is set apart from it.
        separator = " " if headline.startswith("(") else " — "
        title = f"{org}{separator}{headline}" if headline else org
        text_lines = [f"{icon} {title}"] + [f"    {d}" for d in details]
        html_details = "".join(f"<li>{html.escape(d, quote=False)}</li>" for d in details)
        item = (
            f"<li>{icon} <strong>{html.escape(org, quote=False)}</strong>"
            + (f"{separator}{html.escape(headline, quote=False)}" if headline else "")
            + (f"<ul>{html_details}</ul>" if html_details else "")
            + "</li>"
        )
        return text_lines, item

    # `+` created, `-` deleted, `maj` updated, `clos` closed.
    WRITE_CODES = (
        ("created", "+{}"),
        ("deleted", "-{}"),
        ("updated", "maj {}"),
        ("closed", "clos {}"),
    )
    HELD_LABELS = {
        "create": "créations",
        "update": "mises à jour",
        "delete": "suppressions",
        "close": "clôtures",
    }

    @classmethod
    def headline(cls, result: dict) -> str:
        """`1515 arrêtés, 3085 mesures, 99,2 % du jeu retenu (+3, maj 2)`; only the writes
        when the organization has several datasets, each on its own line."""
        writes = cls.format_writes(result)
        datasets = cls.datasets(result)
        if len(datasets) > 1:
            return writes
        if datasets:
            volume = datasets[0]
        else:
            integrated = result.get("integrated")
            if not isinstance(integrated, dict) or "regulations" not in integrated:
                return writes or ("" if result.get("success") else "aucun résultat")
            volume = cls._format_volume(integrated)
        return f"{volume} {writes}" if writes else volume

    @classmethod
    def format_writes(cls, result: dict) -> str:
        """The night's writes as codes, `(+3, -1, maj 2, clos 3)`, zeros left out."""
        codes = [
            code.format(n) for key, code in cls.WRITE_CODES if (n := cls._count(result.get(key)))
        ]
        return f"({', '.join(codes)})" if codes else ""

    @classmethod
    def datasets(cls, result: dict) -> list[str]:
        """One line per dataset; its label only when the organization has several."""
        datasets = result.get("datasets")
        if not isinstance(datasets, list):
            return []
        datasets = [d for d in datasets if isinstance(d, dict)]
        return [
            cls._format_volume(d, d.get("label") if len(datasets) > 1 else None) for d in datasets
        ]

    @staticmethod
    def _format_volume(volume: dict, label: object = None) -> str:
        """Regulations, measures, and the share of the dataset's restrictions retained."""
        line = f"{volume.get('regulations', 0)} arrêtés, {volume.get('measures', 0)} mesures"
        if isinstance(label, str) and label:
            line = f"{label} : {line}"
        restrictions = volume.get("restrictions")
        retained = volume.get("retained")
        if isinstance(restrictions, int) and restrictions > 0 and isinstance(retained, int):
            rate = f"{100 * retained / restrictions:.1f}".replace(".", ",")
            line += f", {rate} % du jeu retenu"
        return line

    @staticmethod
    def _count(value) -> int:
        """A counter read from a result; anything but a positive integer counts as 0."""
        return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0

    @classmethod
    def down_lines(cls, result: dict) -> list[str]:
        """Why a source is down: failed to read, or collapsed. Empty when every source works."""
        frozen = result.get("frozen_sources")
        frozen = frozen if isinstance(frozen, dict) else {}
        drops = result.get("volume_drops")
        drops = drops if isinstance(drops, dict) else {}
        lines = []
        causes = result.get("error_causes")
        refused_key = {
            cause: n
            for cause, n in (causes.items() if isinstance(causes, dict) else ())
            if cause in CREDENTIAL_CAUSES
        }
        if refused_key:
            rendered = ", ".join(f"{cause} : {n}" for cause, n in refused_key.items())
            lines.append(f"clé DiaLog refusée ({rendered}) : rien ne peut s'écrire")
        for name, why in sorted(frozen.items()):
            if why == "failed":
                lines.append(f"source {name} en échec : rien n'y est touché")
            elif why == "volume":
                drop = drops.get(name)
                volume = (
                    f" ({drop[0]} → {drop[1]} arrêtés)"
                    if isinstance(drop, list) and len(drop) == 2
                    else ""
                )
                lines.append(
                    f"source {name} effondrée{volume} : rien n'y est clos ni supprimé "
                    "(à relâcher avec force_deletions si c'est voulu)"
                )
        if not lines and not result.get("success"):
            lines.append("intégration en échec, voir le rapport détaillé")
        return lines

    @classmethod
    def news_lines(cls, result: dict) -> list[str]:
        """Regulations not wholly in DiaLog for the first time: expected, so in the GitHub
        summary only, never orange."""
        lines = []
        left_out = result.get("left_out")
        new = left_out.get("new") if isinstance(left_out, dict) else None
        if isinstance(new, dict):
            for kind, phrase in (
                (reasons.REJECTED, "refusé{s} par DiaLog"),
                (reasons.PARTIAL, "intégré{s} sans certaines de {their} emprises"),
                (reasons.REFUSED, "écarté{s} par la pipeline"),
            ):
                if n := cls._count(new.get(kind)):
                    agreed = phrase.format(
                        s="s" if n > 1 else "", their="leurs" if n > 1 else "ses"
                    )
                    lines.append(f"{_plural(n, 'arrêté')} {agreed} pour la première fois")
        known = cls._count(left_out.get("known")) if isinstance(left_out, dict) else 0
        # Only when it absorbed something: tonight's refusals then went unreported.
        if result.get("left_out_reference") and known:
            lines.append(
                f"première comparaison : {_plural(known, 'arrêté')} pas entièrement dans "
                "DiaLog pris comme référence"
            )
        return lines

    @classmethod
    def review_lines(cls, result: dict) -> list[str]:
        """What turns the line orange: a doubt on whether the integration runs as it should
        (a held batch, an outage, DiaLog going back on what it had taken, a source alert, an
        unexplained total). Detailed in the GitHub summary; Tchap shows the icon only."""
        lines = []

        held = result.get("held")
        if isinstance(held, dict) and held:
            caps = result.get("held_caps")
            caps = caps if isinstance(caps, dict) else {}
            integrated = result.get("integrated")
            total = integrated.get("regulations") if isinstance(integrated, dict) else None
            over, behind = [], []
            for operation in ("create", "update", "delete", "close"):
                count = cls._count(held.get(operation))
                if not count:
                    continue
                label = f"{count} {cls.HELD_LABELS[operation]}"
                if operation in caps:
                    if operation == "update" and isinstance(total, int):
                        label += f" sur {total} arrêtés"
                    over.append(f"{label} retenues (plafond {caps[operation]})")
                else:
                    behind.append(label)
            if over:
                line = ", ".join(over)
                if behind:
                    line += f" ; {', '.join(behind)} attendent derrière"
            else:
                line = f"{', '.join(behind)} en attente"
            lines.append(line)

        if errors := cls._count(result.get("errors")):
            line = f"{_plural(errors, 'écriture')} en panne"
            causes = result.get("error_causes")
            if isinstance(causes, dict) and causes:
                line += " (" + ", ".join(f"{c} : {n}" for c, n in causes.items()) + ")"
            lines.append(line + ", à nouveau tenté demain")

        left_out = result.get("left_out")
        new = left_out.get("new") if isinstance(left_out, dict) else None
        if isinstance(new, dict):
            for kind, phrase in (
                (
                    reasons.REJECTED_UPDATE,
                    "{n} mise{s} à jour refusée{s} par DiaLog : l'ancienne version reste",
                ),
                (
                    reasons.REJECTED_REMOVAL,
                    "{n} clôture{s} ou suppression{s} refusée{s} par DiaLog : "
                    "{these} arrêté{s} reste{nt} en vigueur",
                ),
                (
                    reasons.PARTIAL_UPDATE,
                    "{n} arrêté{s} déjà dans DiaLog réécrit{s} sans certaines de {their} emprises",
                ),
            ):
                if n := cls._count(new.get(kind)):
                    lines.append(
                        phrase.format(
                            n=n,
                            s="s" if n > 1 else "",
                            nt="nt" if n > 1 else "",
                            these="ces" if n > 1 else "cet",
                            their="leurs" if n > 1 else "ses",
                        )
                    )

        shift = result.get("total_shift")
        if isinstance(shift, dict) and shift:
            dialog, produced = shift.get("dialog") or [], shift.get("produced") or []
            line = "changement important du nombre total d'arrêtés de l'organisation dans DiaLog"
            if len(dialog) == 2 and len(produced) == 2:
                line += (
                    f" : {dialog[0]} → {dialog[1]}"
                    f" (produits par la pipeline : {produced[0]} → {produced[1]})"
                )
            lines.append(line)

        alerts = result.get("source_alerts")
        if isinstance(alerts, list):
            lines += [alert for alert in alerts if isinstance(alert, str) and alert]

        return lines


def _plural(n: int, noun: str) -> str:
    return f"{n} {noun}{'s' if n > 1 else ''}"
