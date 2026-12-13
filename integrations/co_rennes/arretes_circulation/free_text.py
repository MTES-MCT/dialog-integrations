"""Reading the layer's free-text columns `limite_vitesse`, `vehicule_concerne` and
`jours_horaires` (added 2026-12-03).

Narrow on purpose: a text is read in full or not at all. Whatever is left once the known
wordings are taken out means the text says more than DiaLog would publish, and the row is
left out by the source's rules.
"""

import re

import polars as pl

from toolkit.transforms.time_slots import _CLOCK, _SLOT, _clock

# A way of travel between two cardinal points, after `sens` or `autorisé en`: `sens sud-nord`,
# `sens EST OUEST`, `dans le sens Ouest / Est`, `autorisé en ouest-est`.
_POINT = r"(nord|sud|est|ouest)"
CARDINAL_WAY = re.compile(
    r"(?i)(?:(?:\b(?:donc|seulement|dans|le)\s+)*\bsens\s+|\bautorisé\s+en\s+)"
    + _POINT
    + r"\s*(?:-|/|>|–|\s)\s*"
    + _POINT
    + r"\b(?:\s+autorisé)?"
)
_HEADINGS = {"nord": (0.0, 1.0), "sud": (0.0, -1.0), "est": (1.0, 0.0), "ouest": (-1.0, 0.0)}


def read_way(text: str | None) -> tuple[float, float] | None:
    """The way of travel a text names once, as an east and a north component: `sud-nord`
    is (0, 1). None when it names none, several, or two points that are not opposite."""
    ways = CARDINAL_WAY.findall(text or "")
    if len(ways) != 1:
        return None
    start, end = (_HEADINGS[point.lower()] for point in ways[0])
    if start[0] + end[0] or start[1] + end[1]:
        return None
    return end


def without_way(text: pl.Expr) -> pl.Expr:
    return text.str.replace_all(CARDINAL_WAY.pattern, "")


# "deux sens" changes nothing to a measure.
BOTH_WAYS = r"(?i)(?:dans les )?(?:deux|2) sens(?: de circulation)?|double sens"

_SPEED = r"(?i)^\s*(\d{2,3})\s*km\s*/\s*h\s*$"


def read_speed(text: pl.Expr) -> pl.Expr:
    """`50 km/h` as 50; any other wording as null."""
    return text.str.replace_all(BOTH_WAYS, "").str.extract(_SPEED, 1).cast(pl.Int64)


_WEIGHT = r"(\d+(?:[.,]\d+)?)\s*(?:t|tonnes?)\b\.?"
_HEAVY_GOODS = (
    re.compile(r"poids[ -]lourds?"),
    re.compile(r"(?:véhicules?\s+)?de plus de\s+" + _WEIGHT),
    re.compile(
        r"(?:véhicules?\s+)?dont le p\.?\s?t\.?\s?a\.?\s?c\.?\s+est supérieur à\s+" + _WEIGHT
    ),
)
_ARTICLE = re.compile(r"^(?:les|le|la|aux|au)\s+")

VEHICLES = pl.Struct({"read": pl.Boolean, "heavy_goods": pl.Boolean, "weight": pl.Float64})


def read_vehicles(text: str) -> dict:
    """Heavy goods vehicles, and the weight above which they are targeted, from parts
    joined by `;`: `poids lourds ; véhicules de plus de 3.5 tonnes`."""
    # "dans les deux sens", or "véhicules dans le sens Sud / Nord" whose way is read apart.
    if not re.sub(
        r"(?i)^(?:les\s+)?véhicules?\b", "", CARDINAL_WAY.sub("", re.sub(BOTH_WAYS, "", text))
    ).strip(" .,;"):
        return {"read": True, "heavy_goods": False, "weight": None}
    weights = set()
    for part in text.lower().split(";"):
        part = _ARTICLE.sub("", part.strip()).strip(" .,")
        match = next((m for p in _HEAVY_GOODS if (m := p.fullmatch(part))), None)
        if match is None:
            return {"read": False, "heavy_goods": False, "weight": None}
        if match.groups():
            weights.add(float(match.group(1).replace(",", ".")))
    if len(weights) > 1:
        return {"read": False, "heavy_goods": False, "weight": None}
    return {"read": True, "heavy_goods": True, "weight": next(iter(weights), None)}


# `de 09h00 le premier jour à 17h00 le dernier jour`: when the period opens and closes.
_BOUNDS = re.compile(rf"(?i)de\s+{_CLOCK}\s+le premier jour\s+à\s+{_CLOCK}\s+le dernier jour")
_SLOT_PHRASE = re.compile(r"(?i)(?:de|entre)?\s*" + _SLOT.pattern)
_JOINERS = re.compile(r"(?i)^(?:[\s,;.]|\bet\b)*$")

HOURS = pl.Struct(
    {
        "read": pl.Boolean,
        "opens": pl.String,
        "closes": pl.String,
        "slots": pl.List(pl.List(pl.String)),
    }
)


def read_hours(text: str) -> dict:
    """Daily slots (`de 08 h 00 à 18 h 00`), or the clock the first day opens at and the
    last one closes at. Days of the week or of school are not read."""
    text = " ".join(text.split())
    # A way of travel written here is read apart.
    if read_way(text) and not CARDINAL_WAY.sub("", text).strip(" .,;"):
        return {"read": True, "opens": None, "closes": None, "slots": None}
    # Says when, not more: `de 21h30 à 5h00 (travaux de nuit)`.
    text = re.sub(r"(?i)\s*\(travaux de nuit\)$", "", text)
    if bounds := _BOUNDS.fullmatch(text):
        opens, closes = _clock(*bounds.group(1, 2)), _clock(*bounds.group(3, 4))
        read = opens is not None and closes is not None
        return {"read": read, "opens": opens, "closes": closes, "slots": None}
    slots = []
    for match in _SLOT_PHRASE.finditer(text):
        start, end = _clock(*match.group(1, 2)), _clock(*match.group(3, 4))
        if start is None or end is None or start == end:
            return {"read": False, "opens": None, "closes": None, "slots": None}
        slots.append([start, end])
    read = (
        bool(slots) and bool(_JOINERS.fullmatch(_SLOT_PHRASE.sub("", text))) and not _overlap(slots)
    )
    return {"read": read, "opens": None, "closes": None, "slots": slots if read else None}


def _overlap(slots: list[list[str]]) -> bool:
    """Slots that overlap are a typing slip (`de 9 h à 16 h 30 et de 14 h 30 à 19 h`,
    2026-12-07): which one was meant is not ours to guess."""
    ordered = sorted(slots)
    return any(later[0] < earlier[1] for earlier, later in zip(ordered, ordered[1:]))
