import pytest
from loguru import logger

from report.unread_texts import (
    REPORTED_MODELS,
    RecurringText,
    UnreadTexts,
    code_alert,
    log_recurring,
    render_recurring,
    text_model,
)


@pytest.fixture
def captured_logs():
    collected: list[str] = []
    handle = logger.add(collected.append, level="INFO", format="{message}")
    yield collected
    logger.remove(handle)


def test_a_model_ignores_case_spacing_and_digits():
    assert text_model("  Sauf  LIVRAISONS de 8h à 10h ") == text_model("sauf livraisons de 7h à 9h")


def test_a_model_counts_once_per_object_whatever_its_repetitions():
    unread = UnreadTexts()
    unread.count("textes", [["de 8h à 9h", "de 10h à 11h", None, ""]] * 11)
    assert unread.recurring() == [RecurringText("textes", "de 8h à 9h", 11)]


def test_a_single_text_per_object_is_read_as_one_text_not_as_letters():
    unread = UnreadTexts()
    unread.count("CONDITION", ["sauf livraisons"] * 11 + [None] * 50)
    assert unread.recurring() == [RecurringText("CONDITION", "sauf livraisons", 11)]


def test_ten_objects_are_not_enough_and_labels_are_counted_apart():
    unread = UnreadTexts()
    unread.count("CONDITION", ["sauf livraisons"] * 10)
    unread.count("DESCR", ["sauf livraisons"] * 10)
    assert unread.recurring() == []


def test_only_models_beyond_a_hundred_reach_the_team_in_one_line():
    recurring = [
        RecurringText("textes des arrêtés", "a", 101),
        RecurringText("textes des arrêtés", "b", 500),
        RecurringText("textes des mesures", "c", 101),
        RecurringText("textes des mesures", "d", 100),
    ]
    assert code_alert(recurring) == (
        "texte libre présent à de très nombreuses reprises (textes des arrêtés : 2 modèles, "
        "textes des mesures : 1 modèle au-delà de 100) ; à prendre en compte dans le code"
    )
    assert code_alert(recurring[3:]) is None


def test_each_recurring_model_is_logged(captured_logs):
    unread = UnreadTexts()
    unread.count("CONDITION", ["sauf livraisons"] * 11)
    log_recurring("permanent_lineaire", unread)
    assert [line.strip() for line in captured_logs] == [
        "permanent_lineaire: 11 objects left out repeat a text not read (CONDITION), "
        "to arbitrate: 'sauf livraisons'"
    ]


def test_the_report_lists_the_costliest_models_only():
    recurring = [RecurringText("DESCR", f"modèle {i}", 50 - i) for i in range(8)]
    lines = render_recurring(recurring)
    assert len(lines) == REPORTED_MODELS + 1
    assert lines[0] == "    texte non lu (DESCR), 50 écartés : « modèle 0 »"
    assert lines[-1] == "    … et 3 autre(s) modèle(s) de texte non lu"
