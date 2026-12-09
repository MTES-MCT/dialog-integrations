"""Texts and cases a source does not read, counted by model over its run.

A model flattens case, spacing and digits: one wording repeated with other numbers counts
once. It counts once per object it costs (an act, a measure, a row left out). Past
`ALERT_THRESHOLD` objects, a model is logged and listed in the synchronization report; past
`CODE_THRESHOLD`, the team is alerted that the code must read it. Below, the objects are left
out without a word: quality first (team decision, 2026-12-07).

Only what the source could not read is counted: a text it reads and refuses on purpose (a
blocking formula, a value known to be out of scope) is not.
"""

import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field

from loguru import logger

ALERT_THRESHOLD = 10
CODE_THRESHOLD = 100
EXAMPLE_LENGTH = 150
# Lines of the synchronization report per source: the log holds the rest.
REPORTED_MODELS = 5


def text_model(text: str) -> str:
    return re.sub(r"\d+", "0", re.sub(r"\s+", " ", text.lower())).strip()


@dataclass(frozen=True)
class RecurringText:
    # What was not read, as the team names it ("textes des arrêtés", "CONDITION").
    label: str
    example: str
    objects: int


@dataclass
class UnreadTexts:
    _objects: Counter[tuple[str, str]] = field(default_factory=Counter)
    _examples: dict[tuple[str, str], str] = field(default_factory=dict)

    def count(self, label: str, texts_by_object: Iterable[Iterable[str | None] | str | None]):
        """One entry per object left out: its texts not read, or a single one. A model
        counts once per object; an object counted twice is counted twice."""
        for texts in texts_by_object:
            models: dict[str, str] = {}
            for text in [texts] if texts is None or isinstance(texts, str) else texts:
                if text and (model := text_model(text)):
                    models.setdefault(model, text)
            for model, text in models.items():
                self._objects[(label, model)] += 1
                self._examples.setdefault((label, model), text)

    def recurring(self, beyond: int = ALERT_THRESHOLD) -> list[RecurringText]:
        """The models costing more than `beyond` objects, the costliest first."""
        return [
            RecurringText(label, self._examples[(label, model)], objects)
            for (label, model), objects in sorted(
                self._objects.items(), key=lambda item: (-item[1], item[0])
            )
            if objects > beyond
        ]


def log_recurring(source: str, unread: UnreadTexts) -> list[RecurringText]:
    recurring = unread.recurring()
    for text in recurring:
        logger.warning(
            f"{source}: {text.objects} objects left out repeat a text not read ({text.label}), "
            f"to arbitrate: {text.example[:EXAMPLE_LENGTH]!r}"
        )
    return recurring


def code_alert(recurring: Iterable[RecurringText]) -> str | None:
    """One line for the whole organization, or None: the team message does not grow with
    the number of models."""
    beyond = Counter(text.label for text in recurring if text.objects > CODE_THRESHOLD)
    if not beyond:
        return None
    counted = ", ".join(
        f"{label} : {n} modèle{'s' if n > 1 else ''}" for label, n in sorted(beyond.items())
    )
    return (
        f"texte libre présent à de très nombreuses reprises ({counted} au-delà de "
        f"{CODE_THRESHOLD}) ; à prendre en compte dans le code"
    )


def render_recurring(recurring: Iterable[RecurringText]) -> list[str]:
    """The synchronization report's lines for one source."""
    texts = list(recurring)
    lines = [
        f"    texte non lu ({text.label}), {text.objects} écartés : « {_shorten(text.example)} »"
        for text in texts[:REPORTED_MODELS]
    ]
    if len(texts) > REPORTED_MODELS:
        lines.append(f"    … et {len(texts) - REPORTED_MODELS} autre(s) modèle(s) de texte non lu")
    return lines


def _shorten(text: str, length: int = 80) -> str:
    flat = re.sub(r"\s+", " ", text).strip()
    return flat if len(flat) <= length else flat[: length - 1] + "…"
