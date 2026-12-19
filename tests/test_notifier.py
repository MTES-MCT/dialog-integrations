"""The integration report: how the results of every organization read in Tchap."""

import json

import pytest

from report.notifier import Notifier

STAGING = "dialog-staging-sandbox.osc-fr1.scalingo.io"


def result(**fields) -> str:
    return json.dumps({"success": True, **fields}, ensure_ascii=False)


def dataset(label, regulations, measures, restrictions=None, retained=None) -> dict:
    return {
        "label": label,
        "regulations": regulations,
        "measures": measures,
        "restrictions": restrictions,
        "retained": retained,
    }


def lines(results: dict, run_url: str | None = None) -> list[str]:
    """The message without its two header lines (title and generation time)."""
    body, _ = Notifier().format_message(results, run_url)
    return body.split("\n")[2:]


def test_a_night_reads_one_line_per_organization_and_one_per_dataset_when_several():
    assert lines(
        {
            "result_co_brest": result(
                created=3,
                updated=2,
                deleted=0,
                datasets=[dataset("permanent", 1515, 3085, 6982, 6926)],
                # Refused every night, known: not news.
                rejected=2,
                refused=2,
                left_out={"new": {}, "known": 4, "resolved": 0},
            ),
            "result_dp_aveyron": result(
                created=1,
                deleted=2,
                updated=1,
                closed=3,
                datasets=[
                    dataset("limitation_vitesse", 190, 303, 5814, 5296),
                    dataset("restrictions_gabarits", 71, 98),
                ],
            ),
            "result_co_issy-les-moulineaux": result(integrated={"regulations": 9, "measures": 9}),
        },
        run_url="https://github.com/o/r/actions/runs/1",
    ) == [
        "",
        "Production",
        "✅ co_brest — 1515 arrêtés, 3085 mesures, 99,2 % du jeu retenu (+3, maj 2)",
        "✅ co_issy-les-moulineaux — 9 arrêtés, 9 mesures",
        "✅ dp_aveyron (+1, -2, maj 1, clos 3)",
        "    limitation_vitesse : 190 arrêtés, 303 mesures, 91,1 % du jeu retenu",
        "    restrictions_gabarits : 71 arrêtés, 98 mesures",
        "",
        "Rapport détaillé : https://github.com/o/r/actions/runs/1",
    ]


@pytest.mark.parametrize(
    "fields",
    [
        {"held": {"delete": 3, "update": 885}, "held_caps": {"update": 20}},
        {"errors": 3, "error_causes": {"HTTP 500": 3}},
        # About one regulation: not the key.
        {"errors": 1, "error_causes": {"HTTP 403": 1}},
        {"total_shift": {"dialog": [1534, 2342], "produced": [774, 808]}},
        {"source_alerts": ["texte libre non lu : 120 fois"]},
        {"left_out": {"new": {"rejected_update": 1}}},
        {"left_out": {"new": {"rejected_removal": 2}}},
        {"left_out": {"new": {"partial_update": 1}}},
    ],
)
def test_a_doubt_on_the_integration_turns_the_line_orange_without_detail(fields):
    volume = {"integrated": {"regulations": 9, "measures": 9}}
    assert lines({"result_co_paris": result(**volume, **fields)})[2:] == [
        "✅🟠 co_paris — 9 arrêtés, 9 mesures"
    ]


@pytest.mark.parametrize(
    "fields",
    [
        {"left_out": {"new": {"rejected": 5, "partial": 1, "refused": 2}, "known": 3}},
        {"left_out_reference": True, "left_out": {"new": {}, "known": 64}},
    ],
)
def test_a_regulation_not_wholly_in_dialog_is_expected_and_stays_green(fields):
    volume = {"integrated": {"regulations": 9, "measures": 9}}
    assert lines({"result_co_paris": result(**volume, **fields)})[2:] == [
        "✅ co_paris — 9 arrêtés, 9 mesures"
    ]


def test_the_run_summary_says_what_is_held_and_what_is_new():
    held = {"held": {"delete": 3, "update": 885}, "held_caps": {"update": 20}}
    assert Notifier.review_lines({**held, "integrated": {"regulations": 888}}) == [
        "885 mises à jour sur 888 arrêtés retenues (plafond 20) ; 3 suppressions attendent derrière"
    ]
    # Held behind an outage, no cap reached.
    assert Notifier.review_lines({"held": {"close": 2, "create": 1}}) == [
        "1 créations, 2 clôtures en attente"
    ]
    assert Notifier.news_lines({"left_out_reference": True, "left_out": {"known": 64}}) == [
        "première comparaison : 64 arrêtés pas entièrement dans DiaLog pris comme référence"
    ]
    assert Notifier.news_lines(
        {"left_out": {"new": {"rejected": 5, "partial": 1, "refused": 2}}}
    ) == [
        "5 arrêtés refusés par DiaLog pour la première fois",
        "1 arrêté intégré sans certaines de ses emprises pour la première fois",
        "2 arrêtés écartés par la pipeline pour la première fois",
    ]


def test_a_source_down_turns_the_line_red_with_its_reason_and_a_paused_one_says_nothing():
    assert lines(
        {
            "result_dp_aveyron": result(
                success=False,
                datasets=[dataset("limitation_vitesse", 12, 12), dataset("gabarits", 71, 98)],
                frozen_sources={
                    "limitation_vitesse": "volume",
                    "restrictions_gabarits": "failed",
                    "archives": "paused",
                },
                volume_drops={"limitation_vitesse": [190, 12]},
            )
        }
    )[2:] == [
        "❌ dp_aveyron",
        "    limitation_vitesse : 12 arrêtés, 12 mesures",
        "    gabarits : 71 arrêtés, 98 mesures",
        "    source limitation_vitesse : changement majeur du nombre d'arrêtés (190 → 12 arrêtés) :"
        " rien n'y est clos ni supprimé (à relâcher avec force_deletions si c'est voulu)",
        "    source restrictions_gabarits en échec : rien n'y est touché",
    ]


def test_a_refused_key_turns_the_line_red():
    assert lines(
        {
            "result_co_brest": result(
                success=False,
                integrated={"regulations": 9, "measures": 9},
                errors=3,
                error_causes={"HTTP 401": 3},
            )
        }
    )[2:] == [
        "❌ co_brest — 9 arrêtés, 9 mesures",
        "    clé DiaLog refusée (HTTP 401 : 3) : rien ne peut s'écrire",
    ]


def test_the_doubts_on_what_dialog_had_taken_say_what_it_means():
    assert Notifier.review_lines(
        {"left_out": {"new": {"rejected_update": 1, "rejected_removal": 2, "partial_update": 2}}}
    ) == [
        "1 mise à jour refusée par DiaLog : l'ancienne version reste",
        "2 clôtures ou suppressions refusées par DiaLog : ces arrêtés restent en vigueur",
        "2 arrêtés déjà dans DiaLog réécrits sans certaines de leurs emprises",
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


def test_production_comes_first_in_a_stable_order_and_stagings_below():
    body, formatted_body = Notifier().format_message(
        {
            "result_co_lyon": result(target=STAGING),
            "result_dp_sarthe": result(),
            "result_co_brest": result(target="dialog.beta.gouv.fr"),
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
        {"result_<script>": result(created=1)}, "https://h/runs/1"
    )

    assert "<script>" not in formatted_body
    assert "<strong>&lt;script&gt;</strong> (+1)" in formatted_body
    assert '<a href="https://h/runs/1">Rapport détaillé</a>' in formatted_body
