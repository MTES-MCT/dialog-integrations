"""On real rows of the layer, extracted on 2026-11-29 and 2026-12-07."""

import json
from datetime import date

import polars as pl
import pytest
from shapely.geometry import box

from integrations.co_rennes.arretes_circulation import data_source_integration
from integrations.co_rennes.arretes_circulation.data_source_integration import (
    DATE_UNREAD,
    VEHICLES_UNREAD,
    WAY_UNREAD,
    DataSourceIntegration,
)
from integrations.co_rennes.integration import Integration
from toolkit.rules import period
from toolkit.transforms.perimeter import Perimeter

FIXTURE = "tests/co_rennes/arretes_circulation.csv"


@pytest.fixture(autouse=True)
def on_the_day_of_the_extract(monkeypatch):
    monkeypatch.setattr(period, "today_in_paris", lambda: date(2026, 11, 29))


@pytest.fixture
def source() -> DataSourceIntegration:
    source = DataSourceIntegration(None, None)  # type: ignore[arg-type]
    source.perimeter = Perimeter.build("epci", "243500139", [box(-2.0, 47.9, -1.4, 48.4)])
    raw = pl.read_csv(FIXTURE)
    source.fetch_raw_data = lambda: raw  # type: ignore[method-assign]
    return source


@pytest.fixture
def clean(source: DataSourceIntegration) -> pl.DataFrame:
    return source.compute_data_regulations()


def regulations(clean: pl.DataFrame):
    integration = Integration.__new__(Integration)
    return {
        str(r.identifier): r for r in integration.create_regulations(clean, DataSourceIntegration)
    }


def test_one_regulation_per_order_and_one_measure_per_label(clean):
    measures = {
        identifier: sorted((str(m.type_), len(m.locations)) for m in r.measures)  # type: ignore[union-attr, arg-type]
        for identifier, r in regulations(clean).items()
    }

    assert measures == {
        "RM-AC-2810": [("speedLimitation", 1)],
        "RM-AC-3635": [("noEntry", 1)],
        "RM-AC-3672": [("oneWay", 1)],
        "RM-AC-7753": [("noEntry", 1)],
        "RM-AC-13791": [("noEntry", 1), ("speedLimitation", 1)],
        "RM-AC-23569": [("speedLimitation", 1)],
        "RM-AC-28701": [("noEntry", 1)],
        "RM-AC-34001": [("oneWay", 1)],
        "RM-AC-37120": [("speedLimitation", 1)],
        "RM-AC-45735": [("parkingProhibited", 1)],
        "RM-AC-47396": [("noEntry", 1)],
        "RM-AC-47652": [("noEntry", 1)],
        "RM-AC-47654": [("noEntry", 1)],
        "RM-AC-47868": [("alternateRoad", 1)],
        # Its ban holds "voie Sud sens Ouest Est", one way; its parking ban, written the same
        # way, names a side of the road: left out.
        "RM-AC-48849": [("noEntry", 1)],
        "RM-AC-49195": [("noEntry", 1)],
    }


def test_each_left_out_row_is_counted_under_its_rule(source, clean):
    counts = {key.split(" (")[0]: n for key, n in source.rule_counts.items()}

    assert counts == {
        "mesure hors des types DiaLog": 2,
        "arrêté temporaire terminé": 1,
        "arrêté temporaire de plus d'un an": 2,
        "limitation sans vitesse": 1,
        "gabarit ou poids lourds sans seuil": 1,
        "piétons ou cycles visés, ou voie qui leur est réservée": 1,
        "jours ou horaires non lus": 2,
        "sens, exception ou horaire écrit dans la localisation": 3,
        "restriction d'un seul sens sur un tracé en plusieurs morceaux": 2,
        # Flagged, still published: "voie Sud".
        "côté de la voie ou vitesse écrits dans la localisation": 1,
    }
    # A copy of a stretch under the same measure of the same order is not a restriction.
    assert (source.dataset_restrictions, source.retained_restrictions) == (29, 16)


def test_a_speed_comes_from_the_label_or_its_column_never_by_default(clean):
    speeds = dict(
        clean.filter(pl.col("measure_type_") == "speedLimitation")
        .select("regulation_identifier", "measure_max_speed")
        .iter_rows()
    )

    assert speeds == {"RM-AC-2810": 30, "RM-AC-37120": 20, "RM-AC-13791": 5, "RM-AC-23569": 50}
    # "50km/h dans le sens entrant vers l'agglomération" holds one way: not read. Nor
    # "dans le sens entrant" written in the location.
    assert not {"RM-AC-13376", "RM-AC-32265"} & set(clean["regulation_identifier"])


def test_a_speed_written_with_a_cardinal_way_holds_that_way_along_the_drawing(source):
    raw = source.fetch_raw_data()
    # Drawn from north to south.
    speed = raw.filter(pl.col("id_arrete") == 32265)
    ways = pl.concat(
        speed.with_columns(
            id_arrete=pl.lit(n, speed["id_arrete"].dtype),
            localisation=pl.lit(f"Route départementale 27, dans le sens {way}"),
        )
        for n, way in ((1, "nord-sud"), (2, "sud-nord"))
    )
    source.fetch_raw_data = lambda: ways  # type: ignore[method-assign]

    clean = source.compute_data_regulations()

    assert clean.select("regulation_identifier", "location_direction").sort(
        "regulation_identifier"
    ).rows() == [
        ("RM-AC-1", "A_TO_B"),
        ("RM-AC-2", "B_TO_A"),
    ]


def test_a_pedestrian_area_bans_entry_except_local_access(clean):
    area = clean.filter(pl.col("regulation_identifier") == "RM-AC-13791").sort("measure_type_")

    assert area["measure_type_"].to_list() == ["noEntry", "speedLimitation"]
    assert area["vehicle_exempted_types"].to_list() == [["desserteLocale"], None]


def test_days_run_from_midnight_to_the_last_second_paris_time(clean):
    periods = {
        row["regulation_identifier"]: row
        for row in clean.select(
            "regulation_identifier",
            "regulation_category",
            "period_start_date",
            "period_end_date",
            "period_is_permanent",
        ).iter_rows(named=True)
    }

    assert periods["RM-AC-48849"] == {
        "regulation_identifier": "RM-AC-48849",
        "regulation_category": "temporaryRegulation",
        "period_start_date": "2026-11-10T00:00:00+01:00",
        "period_end_date": "2026-12-04T23:59:59+01:00",
        "period_is_permanent": False,
    }
    assert periods["RM-AC-28701"] == {
        "regulation_identifier": "RM-AC-28701",
        "regulation_category": "permanentRegulation",
        "period_start_date": "2025-03-01T00:00:00+01:00",
        "period_end_date": None,
        "period_is_permanent": True,
    }


def test_the_subject_follows_the_category_of_the_order(clean):
    subjects = {
        identifier: (str(r.subject), r.title) for identifier, r in regulations(clean).items()
    }

    assert subjects["RM-AC-48849"] == (
        "roadMaintenance",
        "Travaux – Circulation interdite – Rennes",
    )
    assert subjects["RM-AC-45735"][0] == "roadMaintenance"
    assert subjects["RM-AC-28701"] == (
        "other",
        "Réglementation permanente – Limitation catégorielle – Brécé",
    )


def test_hours_are_daily_slots_or_the_clock_of_the_first_and_last_days(clean):
    def period_of(identifier):
        row = clean.filter(pl.col("regulation_identifier") == identifier).row(0, named=True)
        return row["period_start_date"], row["period_end_date"], row["period_time_slots"]

    # "de 08 h 00 à 18 h 00", anchored on the first day.
    assert period_of("RM-AC-49195") == (
        "2026-11-23T00:00:00+01:00",
        "2026-12-11T23:59:59+01:00",
        [{"start_time": "2026-11-23T08:00:00+01:00", "end_time": "2026-11-23T18:00:00+01:00"}],
    )
    # "de 09h00 le premier jour à 17h00 le dernier jour".
    assert period_of("RM-AC-47396") == (
        "2026-09-28T09:00:00+02:00",
        "2029-01-02T17:00:00+01:00",
        None,
    )
    # "tous les samedis de 00h à 14h30": days of the week are not read.
    assert "RM-AC-5530" not in set(clean["regulation_identifier"])


def test_vehicles_named_are_heavy_goods_above_a_weight_or_the_row_is_left_out(clean):
    brece = clean.filter(pl.col("regulation_identifier") == "RM-AC-28701").row(0, named=True)

    # "au véhicule dont le P.T.A.C est supérieur à 6 Tonnes".
    assert (
        brece["vehicle_all_vehicles"],
        brece["vehicle_restricted_types"],
        brece["vehicle_heavyweight_max_weight"],
    ) == (False, ["heavyGoodsVehicle"], 6.0)
    # "poids lourds" without a weight, pedestrians and cycles.
    left_out = {"RM-AC-14276", "RM-AC-20050"}
    assert not left_out & set(clean["regulation_identifier"])


def test_a_sens_interdit_or_unique_goes_out_as_named_the_way_it_is_drawn(clean):
    one_way = {
        identifier: (kind, direction, json.loads(geometry)["type"])
        for identifier, kind, direction, geometry in clean.filter(
            pl.col("regulation_identifier").is_in(["RM-AC-3635", "RM-AC-3672", "RM-AC-34001"])
        )
        .select("regulation_identifier", "measure_type_", "location_direction", "location_geometry")
        .iter_rows()
    }

    # 3635 is a "sens interdit", the others "sens unique"; "autorisé en ouest-est" agrees
    # with the drawing of 34001.
    assert one_way == {
        "RM-AC-3635": ("noEntry", "A_TO_B", "LineString"),
        "RM-AC-3672": ("oneWay", "A_TO_B", "LineString"),
        "RM-AC-34001": ("oneWay", "A_TO_B", "LineString"),
    }
    assert "RM-AC-12932" not in set(clean["regulation_identifier"])


def test_a_ban_written_one_way_holds_that_way_along_the_drawing(clean):
    one_way_bans = dict(
        clean.filter(
            (pl.col("measure_type_") == "noEntry") & (pl.col("location_direction") != "BOTH")
        )
        .select("regulation_identifier", "location_direction")
        .iter_rows()
    )

    # "véhicules dans le sens Sud / Nord" and "voie Sud sens Ouest Est", both drawn the other
    # way; "sens EST OUEST" on three pieces cannot be oriented. 3635 is a "sens interdit".
    assert one_way_bans == {
        "RM-AC-7753": "B_TO_A",
        "RM-AC-48849": "B_TO_A",
        "RM-AC-3635": "A_TO_B",
    }
    assert "RM-AC-47156" not in set(clean["regulation_identifier"])


def test_rows_differing_in_speed_or_hours_are_measures_of_their_own(source):
    raw = source.fetch_raw_data()
    speed = raw.filter(pl.col("id_arrete") == 23569)
    elsewhere = raw.filter(pl.col("id_arrete") == 2810)["geometry"].item()
    other = speed.with_columns(
        id_ligne=pl.lit(1, speed["id_ligne"].dtype),
        limite_vitesse=pl.lit("70 km/h"),
        geometry=pl.lit(elsewhere),
    )
    daytime = speed.with_columns(
        id_ligne=pl.lit(2, speed["id_ligne"].dtype),
        jours_horaires=pl.lit("de 08 h 00 à 18 h 00"),
        geometry=raw.filter(pl.col("id_arrete") == 3672)["geometry"],
    )
    source.fetch_raw_data = lambda: pl.concat([speed, other, daytime])  # type: ignore[method-assign]

    (regulation,) = regulations(source.compute_data_regulations()).values()

    assert sorted(m.max_speed for m in regulation.measures) == [50, 50, 70]  # type: ignore[union-attr]


def test_a_sens_unique_and_a_sens_interdit_of_one_order_are_measures_of_their_own(source):
    raw = source.fetch_raw_data()
    one_order = raw.filter(pl.col("id_arrete").is_in([3635, 3672])).with_columns(
        id_arrete=pl.lit(3635, raw["id_arrete"].dtype)
    )
    source.fetch_raw_data = lambda: one_order  # type: ignore[method-assign]

    (regulation,) = regulations(source.compute_data_regulations()).values()

    assert sorted(str(m.type_) for m in regulation.measures) == ["noEntry", "oneWay"]  # type: ignore[union-attr]


@pytest.mark.parametrize(
    ("order", "column", "text", "rule"),
    [
        # "autorisé" names the way traffic goes, not the way a ban holds.
        (47654, "jours_horaires", "autorisé en ouest-est", WAY_UNREAD),
        # A parking ban or an alternation holds on no single way.
        (45735, "jours_horaires", "dans le sens Ouest / Est", WAY_UNREAD),
        (47654, "vehicule_concerne", "cyclomoteurs", VEHICLES_UNREAD),
        (28701, "date_debut", "01/03/2025", DATE_UNREAD),
    ],
)
def test_a_text_that_cannot_hold_leaves_its_row_out(source, order, column, text, rule):
    raw = source.fetch_raw_data()
    row = raw.filter(pl.col("id_arrete") == order).with_columns(pl.lit(text).alias(column))
    source.fetch_raw_data = lambda: row  # type: ignore[method-assign]

    assert source.compute_data_regulations().is_empty()
    assert {key.rsplit(" (", 1)[0]: n for key, n in source.rule_counts.items()} == {rule.label: 1}


def test_a_narrowing_is_published_as_the_speed_it_sets(source):
    raw = source.fetch_raw_data()
    narrowing = raw.filter(pl.col("id_arrete") == 2483)
    with_speed = narrowing.with_columns(
        id_arrete=pl.lit(1, narrowing["id_arrete"].dtype), limite_vitesse=pl.lit("30 km/h")
    )
    source.fetch_raw_data = lambda: pl.concat([narrowing, with_speed])  # type: ignore[method-assign]

    clean = source.compute_data_regulations()

    assert clean.select("regulation_identifier", "measure_type_", "measure_max_speed").rows() == [
        ("RM-AC-1", "speedLimitation", 30)
    ]


def test_two_values_on_one_stretch_leave_both_rows_out(source):
    raw = source.fetch_raw_data()
    speed = raw.filter(pl.col("id_arrete") == 23569)
    other = speed.with_columns(
        id_ligne=pl.lit(1, speed["id_ligne"].dtype), limite_vitesse=pl.lit("70 km/h")
    )
    source.fetch_raw_data = lambda: pl.concat([speed, other])  # type: ignore[method-assign]

    assert source.compute_data_regulations().is_empty()
    assert (
        source.rule_counts[
            "même tronçon, même mesure, valeurs contradictoires (défaut de la donnée, écarté)"
        ]
        == 2
    )


def test_the_texts_not_read_are_counted_by_column(source, clean):
    unread = {(text.label, text.example) for text in source.unread_texts.recurring(beyond=0)}

    assert ("jours_horaires", "tous les samedis de 00h à 14h30") in unread
    assert ("limite_vitesse", "50km/h dans le sens entrant vers l'agglomération") in unread


def test_the_order_the_layer_comes_in_changes_nothing(source, clean):
    raw = source.fetch_raw_data()
    source.fetch_raw_data = lambda: raw.reverse()  # type: ignore[method-assign]

    assert source.compute_data_regulations().equals(clean)


def test_a_layer_shorter_than_the_server_counts_fails_the_run(monkeypatch):
    class Answer:
        def json(self):
            return {"numberMatched": 920, "features": []}

    monkeypatch.setattr(data_source_integration.external_query, "get", lambda *a, **k: Answer())

    with pytest.raises(ValueError, match="0 features of 920"):
        data_source_integration.fetch_layer()
