"""Sarthe speed limits: one regulation per stretch, oriented by its side."""

import hashlib
from types import SimpleNamespace

import polars as pl
import pytest

from integrations.dp_sarthe.limitations_vitesse.data_source_integration import (
    DataSourceIntegration,
    compute_location_fields,
    compute_measure_fields,
    compute_regulation_fields,
)
from integrations.dp_sarthe.limitations_vitesse.schema import SartheRawDataSchema

LINE = '{"type": "LineString", "coordinates": [[0.2, 47.9], [0.3, 47.9]]}'
OTHER_LINE = '{"type": "LineString", "coordinates": [[0.2, 47.8], [0.3, 47.8]]}'


@pytest.fixture
def data_source():
    return DataSourceIntegration(SimpleNamespace(organization="dp_sarthe"), client=None)  # type: ignore[arg-type]


def raw(*rows: tuple) -> pl.DataFrame:
    """(VITESSE, loc_txt, longueur, geo_shape) rows, as the export gives them: text."""
    return pl.DataFrame(
        rows, schema=["VITESSE", "loc_txt", "longueur", "geo_shape"], orient="row"
    ).cast(pl.String)


def test_the_fixture_validates(data_source):
    fixture = pl.read_csv("tests/dp_sarthe/limitations_vitesse.csv")

    validated = data_source.validate_raw_data(fixture)

    assert set(validated.columns) == set(SartheRawDataSchema.to_schema().columns)
    assert validated.height > 0


def test_only_a_speed_in_its_range_is_kept():
    df = compute_measure_fields(
        pl.DataFrame({"VITESSE": ["50", " 130 ", "90.0", "70 PL", "7.5", "0", None, "-10", "150"]})
    )

    assert df["measure_max_speed"].dtype == pl.Int64
    assert df["measure_max_speed"].to_list() == [50, 130, 90]
    assert df["measure_type_"].unique().to_list() == ["speedLimitation"]


@pytest.mark.parametrize(
    "loc_txt, direction",
    [
        ("72_D0304 : Du 45+633 au 45+850 côté : Droite", "A_TO_B"),
        ("72_D0304 : Du 45+633 au 45+850 côté : Gauche", "B_TO_A"),
        ("72_D0304 : Du 45+633 au 45+850 côté : Non", "BOTH"),
        ("72_D0297 : Du 0+102 au 0+310 côté : Non latéralisé", "BOTH"),
        (None, "BOTH"),
    ],
)
def test_the_side_of_the_road_is_the_direction_along_the_line(loc_txt, direction):
    df = compute_location_fields(raw(("50", loc_txt, "100", LINE)))

    assert df["location_direction"].to_list() == [direction]
    assert df["location_road_type"].to_list() == ["rawGeoJSON"]
    assert df["location_geometry"].to_list() == [LINE]


def test_the_identifier_hashes_the_stretch_as_the_regulations_already_published():
    loc_txt = "72_D0248 : Du 2+88 au 2+387 côté : Droite"
    df = compute_location_fields(compute_measure_fields(raw(("50", loc_txt, "299", LINE))))

    identifier = compute_regulation_fields(df)["regulation_identifier"].to_list()

    expected = hashlib.md5(f"{loc_txt}|50|299.0".encode()).hexdigest()
    assert identifier == [f"SA-LV-{expected}"]


def test_a_copy_is_dropped_and_two_stretches_sharing_an_identifier_are_both_dropped():
    df = compute_location_fields(
        compute_measure_fields(
            raw(
                ("50", "72_D0001 : Du 1+0 au 2+0 côté : Non", "100", LINE),
                ("50", "72_D0001 : Du 1+0 au 2+0 côté : Non", "100", LINE),
                ("70", "72_D0002 : Du 1+0 au 2+0 côté : Non", "100", LINE),
                ("70", "72_D0002 : Du 1+0 au 2+0 côté : Non", "100", OTHER_LINE),
            )
        )
    )

    result = compute_regulation_fields(df)

    assert result["location_label"].to_list() == ["72_D0001 : Du 1+0 au 2+0 côté : Non"]


def test_a_stretch_signposted_on_one_side_is_published_that_way_with_no_start_date(
    data_source,
):
    loc_txt = "72_D0302 : Du 23+245 au 23+585 côté : Gauche"

    df = data_source.compute_clean_data(raw(("70", loc_txt, "340", LINE), ("90", None, "5", None)))

    assert df["location_direction"].to_list() == ["B_TO_A"]
    assert df["regulation_title"].to_list() == [f"Limitation de vitesse à 70 km/h – {loc_txt}"]
    assert df["period_start_date"].to_list() == [None]
    assert df["period_is_permanent"].to_list() == [True]
    assert (data_source.dataset_restrictions, data_source.retained_restrictions) == (2, 1)
