"""The integration report: how the results of every organization read in Tchap."""

import json

import pytest

from report.notifier import Notifier

STAGING = "dialog-staging-sandbox.osc-fr1.scalingo.io"


def result(**fields) -> str:
    return json.dumps({"success": True, **fields}, ensure_ascii=False)


def lines(results: dict, run_url: str | None = None) -> list[str]:
    """The message without its two header lines (title and generation time)."""
    body, _ = Notifier().format_message(results, run_url)
    return body.split("\n")[2:]


# --- Three nights -------------------------------------------------------------------


def test_a_quiet_night_says_what_is_integrated_and_nothing_else():
    assert lines(
        {
            "result_co_brest": result(
                created=3,
                updated=2,
                deleted=0,
                integrated={"regulations": 1515},
                # Refused every night, known: not news.
                rejected=2,
                left_out={"new": {}, "known": 2, "resolved": 0},
            ),
            "result_dp_aveyron": result(
                created=0, updated=0, deleted=0, integrated={"regulations": 261}, rejected=64
            ),
        },
        run_url="https://github.com/o/r/actions/runs/1",
    ) == [
        "",
        "Production",
        "✅ co_brest — 1515 arrêtés intégrés (3 créés, 2 mis à jour)",
        "✅ dp_aveyron — 261 arrêtés intégrés (aucun changement)",
        "",
        "Rapport détaillé : https://github.com/o/r/actions/runs/1",
    ]


def test_a_batch_held_over_its_cap_asks_for_a_review_with_what_waits_behind():
    assert lines(
        {
            "result_dp_sarthe": result(
                created=0,
                updated=0,
                deleted=0,
                integrated={"regulations": 888},
                held={"delete": 3, "update": 885},
                held_caps={"update": 20},
            )
        }
    ) == [
        "",
        "Production",
        "✅🟡 dp_sarthe — 888 arrêtés intégrés (aucun changement)"
        " — revue manuelle mineure nécessaire",
        "    885 mises à jour sur 888 arrêtés retenues (plafond 20) ;"
        " 3 suppressions attendent derrière",
    ]


def test_regulations_left_out_for_the_first_time_are_news_by_kind():
    assert lines(
        {
            "result_co_brest": result(
                created=1,
                integrated={"regulations": 1510},
                rejected=7,
                left_out={"new": {"rejected": 5, "partial": 1, "refused": 2}, "known": 3},
            )
        }
    )[2:] == [
        "✅🟡 co_brest — 1510 arrêtés intégrés (1 créé) — revue manuelle mineure nécessaire",
        "    5 arrêtés refusés par DiaLog pour la première fois",
        "    1 arrêté intégré sans certaines de ses emprises pour la première fois",
        "    2 arrêtés écartés par la pipeline pour la première fois",
    ]


# --- What turns a line yellow or red ------------------------------------------------


@pytest.mark.parametrize(
    ("fields", "detail"),
    [
        (
            {"errors": 3, "error_causes": {"HTTP 500": 2, "sans réponse": 1}},
            "3 écritures en panne (HTTP 500 : 2, sans réponse : 1), à nouveau tenté demain",
        ),
        (
            {"held": {"delete": 2}},
            "2 suppressions en attente",
        ),
        (
            {"left_out_reference": True, "left_out": {"new": {}, "known": 64}},
            "première comparaison : 64 arrêtés pas entièrement dans DiaLog pris comme référence",
        ),
        (
            {"total_shift": {"dialog": [1534, 2342], "produced": [774, 808]}},
            "changement important du nombre total d'arrêtés de l'organisation dans DiaLog : "
            "1534 → 2342 (produits par la pipeline : 774 → 808)",
        ),
        ({"source_alerts": ["texte libre non lu : 120 fois"]}, "texte libre non lu : 120 fois"),
    ],
)
def test_what_needs_a_minor_review_turns_the_line_yellow(fields, detail):
    assert lines({"result_co_paris": result(integrated={"regulations": 9}, **fields)})[2:] == [
        "✅🟡 co_paris — 9 arrêtés intégrés (aucun changement) — revue manuelle mineure nécessaire",
        f"    {detail}",
    ]


def test_a_source_down_turns_the_line_red_and_a_paused_one_says_nothing():
    assert lines(
        {
            "result_dp_aveyron": result(
                success=False,
                integrated={"regulations": 131},
                frozen_sources={
                    "limitation_vitesse": "volume",
                    "restrictions_gabarits": "failed",
                    "archives": "paused",
                },
                volume_drops={"limitation_vitesse": [190, 12]},
            )
        }
    )[2:] == [
        "❌ dp_aveyron — 131 arrêtés intégrés (aucun changement)",
        "    source limitation_vitesse effondrée (190 → 12 arrêtés) : rien n'y est clos ni"
        " supprimé (à relâcher avec force_deletions si c'est voulu)",
        "    source restrictions_gabarits en échec : rien n'y est touché",
    ]


def test_a_run_without_a_readable_result_is_red():
    assert lines({"result_co_rennes": "not json"})[2:] == [
        "❌ co_rennes — aucun résultat",
        "    intégration en échec, voir le rapport détaillé",
    ]


def test_an_empty_report_is_an_anomaly():
    body, formatted_body = Notifier().format_message({})

    assert "❌ Aucun résultat d'intégration reçu." in body
    assert "Aucun résultat d'intégration reçu." in formatted_body


# --- Layout -------------------------------------------------------------------------


def test_production_comes_first_in_a_stable_order_and_stagings_below():
    body, formatted_body = Notifier().format_message(
        {
            "result_co_lyon": result(target=STAGING),
            "result_dp_sarthe": result(),
            "result_co_brest": result(target="dialog.beta.gouv.fr"),
            "result_run_url": "ignored",
            "other": "ignored",
        }
    )

    assert body.index("Production") < body.index("co_brest") < body.index("dp_sarthe")
    assert body.index("dp_sarthe") < body.index(f"Staging — {STAGING}") < body.index("co_lyon")
    assert "other" not in body
    assert formatted_body.index("co_brest") < formatted_body.index("co_lyon")


def test_several_staging_hosts_are_named_per_organization():
    body, _ = Notifier().format_message(
        {
            "result_co_lyon": result(target="staging-a.example.org"),
            "result_co_rennes": result(target="staging-b.example.org"),
        }
    )

    assert "Production" not in body
    assert "co_lyon [staging-a.example.org]" in body


def test_the_html_is_escaped_and_links_the_run():
    _, formatted_body = Notifier().format_message(
        {"result_<script>": result(source_alerts=["a < b"])}, "https://h/runs/1"
    )

    assert "<script>" not in formatted_body
    assert "&lt;script&gt;" in formatted_body and "a &lt; b" in formatted_body
    assert '<a href="https://h/runs/1">Rapport détaillé</a>' in formatted_body
