"""Sarthe gauge restrictions: one regulation per stretch, one measure per limit."""

from types import SimpleNamespace

import polars as pl
import pytest

from integrations.dp_sarthe.restrictions_gabarits.data_source_integration import (
    DataSourceIntegration,
    read_limits,
)
from integrations.dp_sarthe.restrictions_gabarits.schema import (
    SartheRestrictionGabaritsRawDataSchema,
)

LINE = '{"type": "LineString", "coordinates": [[0.2, 47.9], [0.3, 47.9]]}'
OTHER_LINE = '{"type": "LineString", "coordinates": [[0.2, 47.8], [0.3, 47.8]]}'
COLUMNS = ["objectid", "localisation_curviligne", "tonnage", "hauteur", "largeur", "geo_shape"]


@pytest.fixture
def data_source():
    return DataSourceIntegration(SimpleNamespace(organization="dp_sarthe"), client=None)  # type: ignore[arg-type]


def raw(*rows: tuple) -> pl.DataFrame:
    df = pl.DataFrame(rows, schema=COLUMNS, orient="row").cast(pl.String)
    return df.with_columns(
        pl.col("objectid").cast(pl.Int64),
        nature=pl.lit("Interdiction 7,5t"),
        site=pl.lit("La Flèche"),
    )


def test_the_fixture_validates(data_source):
    fixture = pl.read_csv("tests/dp_sarthe/restrictions_gabarits.csv")

    validated = data_source.validate_raw_data(fixture)

    assert set(validated.columns) == set(SartheRestrictionGabaritsRawDataSchema.to_schema().columns)
    assert validated.height > 0


def test_a_limit_of_zero_or_unreadable_is_no_limit():
    df = read_limits(
        pl.DataFrame(
            {"tonnage": ["7.5", "7,5", "0.0", "x"], "hauteur": [None] * 4, "largeur": ["0"] * 4}
        )
    )

    assert df["vehicle_heavyweight_max_weight"].to_list() == [7.5, 7.5, None, None]
    assert df["vehicle_max_width"].to_list() == [None] * 4


def test_each_limit_of_a_stretch_is_a_measure_of_its_regulation(data_source):
    df = data_source.compute_clean_data(
        raw((1, "72_D0010 : Du 1+521 au 4+977 côté : Non latéralisé", "7.5", "3.9", "0.0", LINE))
    )

    assert df["regulation_identifier"].to_list() == ["SA-GB-1", "SA-GB-1"]
    assert df["vehicle_heavyweight_max_weight"].to_list() == [7.5, None]
    assert df["vehicle_max_height"].to_list() == [None, 3.9]
    assert df["vehicle_restricted_types"].to_list() == [["heavyGoodsVehicle"], ["dimensions"]]
    assert df["measure_type_"].unique().to_list() == ["noEntry"]
    assert df["regulation_title"].to_list() == ["1 - Interdiction 7,5t - La Flèche"] * 2


@pytest.mark.parametrize(
    "side, direction",
    [("Droite", "A_TO_B"), ("Gauche", "B_TO_A"), ("Non latéralisé", "BOTH")],
)
def test_a_restriction_signposted_on_one_side_holds_that_way_only(data_source, side, direction):
    df = data_source.compute_clean_data(
        raw((459, f"72_D0029 : Du 25+19 au 25+611 côté : {side}", "7.5", "0.0", "0.0", LINE))
    )

    assert df["location_direction"].to_list() == [direction]
    assert df["period_start_date"].to_list() == [None]
    assert df["period_is_permanent"].to_list() == [True]


def test_rows_without_a_limit_or_sharing_an_objectid_are_dropped(data_source):
    df = data_source.compute_clean_data(
        raw(
            (1, "D1", "7.5", "0.0", "0.0", LINE),
            (1, "D1", "7.5", "0.0", "0.0", LINE),
            (2, "D2", "7.5", "0.0", "0.0", LINE),
            (2, "D2", "3.5", "0.0", "0.0", OTHER_LINE),
            (3, "D3", None, None, None, LINE),
            (4, "D4", "3.5", "0.0", "0.0", None),
        )
    )

    assert df["regulation_identifier"].to_list() == ["SA-GB-1"]
    assert (data_source.dataset_restrictions, data_source.retained_restrictions) == (3, 1)
