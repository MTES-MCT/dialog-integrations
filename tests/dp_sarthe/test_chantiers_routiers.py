"""Tests for Sarthe chantiers_routiers."""

from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import polars as pl

from api.dia_log_client.models import MeasureTypeEnum
from integrations.dp_sarthe.chantiers_routiers.data_source_integration import (
    DataSourceIntegration,
    compute_measure_fields,
)


def _df(*mode_exp: str | None) -> pl.DataFrame:
    return pl.DataFrame(
        {"objectid": list(range(len(mode_exp))), "mode_exp": list(mode_exp)},
        schema={"objectid": pl.Int64, "mode_exp": pl.Utf8},
    )


def test_alternat_variants_map_to_alternate_road():
    df = compute_measure_fields(_df("Alternat", "alternat", "Alternat feux", "Alternat manuel"))

    assert df.height == 4
    assert df["measure_type_"].unique().to_list() == [MeasureTypeEnum.ALTERNATEROAD.value]


def test_road_closures_map_to_no_entry():
    df = compute_measure_fields(_df("Route barrée avec déviation", "Déviation 2 sens"))

    assert df.height == 2
    assert df["measure_type_"].unique().to_list() == [MeasureTypeEnum.NOENTRY.value]


def test_unknown_values_are_dropped_not_forced_to_no_entry():
    """A speed limitation must never be published as a road closure."""
    df = compute_measure_fields(
        _df("Limitation de vitesse", "Neutralisation d'une voie", "Chaussée rétrécie", None)
    )

    assert df.height == 0


def test_known_and_unknown_values_mixed():
    df = compute_measure_fields(
        _df("Alternat", "Limitation de vitesse", "Route barrée avec déviation")
    )

    assert df["objectid"].to_list() == [0, 2]
    assert df["measure_type_"].to_list() == [
        MeasureTypeEnum.ALTERNATEROAD.value,
        MeasureTypeEnum.NOENTRY.value,
    ]


def test_a_work_site_is_a_temporary_regulation_on_its_milestones_and_unread_ones_are_dropped():
    day = datetime(2026, 1, 12, tzinfo=ZoneInfo("Europe/Berlin"))
    raw = pl.DataFrame(
        {
            "objectid": [340, 341],
            "loc_txt": ["RD 0074 : Du 3+150 au 4+0", "Rue de la Gare"],
            "mode_exp": ["Alternat", "Alternat"],
            "nature_trvx": ["Réfection de chaussée", "Réseaux"],
            "date_debut": [day, day],
            "date_fin": [day, day],
        }
    )
    source = DataSourceIntegration(SimpleNamespace(organization="dp_sarthe"), client=None)  # type: ignore[arg-type]

    df = source.compute_clean_data(raw)

    assert df["regulation_identifier"].to_list() == ["SA-CR-340"]
    assert df.select(
        "location_road_number",
        "location_from_point_number",
        "location_from_abscissa",
        "location_to_point_number",
        "location_to_abscissa",
    ).row(0) == ("D74", "3", 150, "4", 0)
    assert df["period_is_permanent"].to_list() == [False]
    assert df["period_end_date"].to_list() == ["2026-01-12T23:59:59+01:00"]
    assert (source.dataset_restrictions, source.retained_restrictions) == (2, 1)
