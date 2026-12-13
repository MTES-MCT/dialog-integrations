"""The readers of Rennes' free-text columns, on wordings of the layer (2026-12-07)."""

import polars as pl
import pytest

from integrations.co_rennes.arretes_circulation.free_text import (
    read_hours,
    read_speed,
    read_vehicles,
    read_way,
)


@pytest.mark.parametrize(
    ("text", "speed"),
    [
        ("50 km/h", 50),
        ("50 km/H dans les deux sens de circulation", 50),
        ("50km/h dans le sens entrant vers l'agglomération", None),
        ("50km/h sur une ditance de 150 ml à partir de l'entrée d'agglomération,", None),
    ],
)
def test_a_speed_is_read_only_alone(text, speed):
    assert pl.select(read_speed(pl.lit(text))).item() == speed


@pytest.mark.parametrize(
    ("text", "read", "weight"),
    [
        ("véhicules de plus de 3.5 tonnes", True, 3.5),
        ("dont le PTAC est supérieur à 15 T. ; poids lourds", True, 15.0),
        ("les véhicules dont le P.T.A.C est supérieur à 10 Tonnes", True, 10.0),
        ("poids lourds", True, None),
        ("dans les deux sens de circulation", True, None),
        ("poids lourds ; véhicules de transport en commun", False, None),
        (
            "les Poids-lourds en transit pour le transport de marchandises dont le P.T.A.C "
            "est supérieur à 3,5 Tonnes",
            False,
            None,
        ),
        # The way is read apart.
        ("véhicules dans le sens Sud / Nord", True, None),
        ("depuis l'Ouest", False, None),
        ("taxis", False, None),
    ],
)
def test_vehicles_are_read_as_heavy_goods_or_not_at_all(text, read, weight):
    vehicles = read_vehicles(text)

    assert (vehicles["read"], vehicles["weight"]) == (read, weight)


def test_two_weights_for_one_measure_are_not_read():
    assert not read_vehicles("véhicules de plus de 3.5 tonnes ; dont le PTAC est supérieur à 6 T")[
        "read"
    ]


@pytest.mark.parametrize(
    ("text", "slots"),
    [
        ("de 08 h 00 à 18 h 00", [["08:00", "18:00"]]),
        ("10h à 17h00", [["10:00", "17:00"]]),
        ("de 9 h à 11 h 30 et de 14 h 30 à 19 h", [["09:00", "11:30"], ["14:30", "19:00"]]),
        ("de 21h30 à 5h00 (travaux de nuit)", [["21:30", "05:00"]]),
    ],
)
def test_daily_slots_are_read(text, slots):
    assert read_hours(text) == {"read": True, "opens": None, "closes": None, "slots": slots}


def test_the_first_and_last_days_clocks_are_read():
    assert read_hours("de 8H le premier jour à 8H le dernier jour") == {
        "read": True,
        "opens": "08:00",
        "closes": "08:00",
        "slots": None,
    }


@pytest.mark.parametrize(
    "text",
    [
        "tous les samedis de 00h à 14h30",
        "de 9h00 à 11h30 et de 14h30 à 19h00 tous les jours sauf dimanche et jours fériés",
        "la journée",
        # Overlapping: a typing slip.
        "de 09 h 00 à 16 h 30 et de 14 h 30 à 19 h",
    ],
)
def test_anything_more_than_slots_is_not_read(text):
    assert not read_hours(text)["read"]


def test_a_way_written_alone_is_read_apart_from_the_hours():
    assert read_hours("autorisé en ouest-est") == {
        "read": True,
        "opens": None,
        "closes": None,
        "slots": None,
    }


@pytest.mark.parametrize(
    ("text", "way"),
    [
        (
            "Rue de Redon, de la Rue Surcouf jusqu'à la Rue Malakoff donc dans le sens Est-Ouest",
            (-1.0, 0.0),
        ),
        (
            "Rue de Saint-Malo, jusqu'à la Rue Saint-Martin sens SUD NORD",
            (0.0, 1.0),
        ),
        ("dans le sens Ouest / Est", (1.0, 0.0)),
        ("un sens unique est instauré dans le sens Ouest> Est", (1.0, 0.0)),
        ("autorisé en ouest-est", (1.0, 0.0)),
        # Not opposite, not introduced, or written twice.
        ("dans le sens nord-est", None),
        ("Avenue Nord Sud", None),
        ("dans le sens nord-sud puis dans le sens sud-nord", None),
        ("seulement dans le sens entrant de l'agglomération", None),
    ],
)
def test_a_way_is_two_opposite_cardinal_points_after_sens(text, way):
    assert read_way(text) == way
