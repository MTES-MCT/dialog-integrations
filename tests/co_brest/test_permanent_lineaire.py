"""Tests for Brest preprocessing."""

from datetime import datetime

import polars as pl
import pytest

from integrations.co_brest.integration import Integration
from integrations.co_brest.permanent_lineaire.data_source_integration import (
    ONE_WAY_MULTILINE,
    PEDESTRIANS_OR_CYCLES,
    DataSourceIntegration,
    compute_direction,
    compute_period_fields,
    compute_regulation_fields,
)
from integrations.co_brest.permanent_lineaire.schema import Schema
from report.unread_texts import UnreadTexts
from toolkit.rules.apply import apply_rules
from toolkit.rules.vehicles import THRESHOLD_MISSING


@pytest.fixture
def raw_data():
    return pl.read_csv("tests/co_brest/permanent_lineaire.csv")


@pytest.fixture
def integration():
    return Integration.from_organization("co_brest")


@pytest.fixture
def data_source(integration):
    return DataSourceIntegration(integration.organization_settings, integration.client)


def test_validate_raw_data(data_source, raw_data):
    validated = data_source.validate_raw_data(raw_data)

    expected_columns = set(Schema.to_schema().columns.keys())
    assert set(validated.columns) == expected_columns
    assert validated.height > 0


def test_preprocess_casts_booleans(data_source, raw_data):
    """Also drops rows with an empty NOARR."""
    schema_columns = list(Schema.to_schema().columns.keys())
    df = raw_data.select(schema_columns)

    preprocessed = data_source.preprocess_raw_data(df)

    assert preprocessed["VELO"].dtype == pl.Boolean
    assert preprocessed["CYCLO"].dtype == pl.Boolean
    assert all(v in [True, False] for v in preprocessed["VELO"].to_list())
    assert all(noarr != "" for noarr in preprocessed["NOARR"].to_list())


def test_cast_boolean_column_oui_to_true(data_source):
    df = pl.DataFrame({"test_col": ["OUI", "oui", "Oui"], "NOARR": ["A", "B", "C"]})

    result = df.with_columns(data_source.cast_boolean_column("test_col"))

    assert result["test_col"].dtype == pl.Boolean
    assert result["test_col"].to_list() == [True, True, True]


def test_cast_boolean_column_non_to_false(data_source):
    df = pl.DataFrame({"test_col": ["NON", "non", "Non"], "NOARR": ["A", "B", "C"]})

    result = df.with_columns(data_source.cast_boolean_column("test_col"))

    assert result["test_col"].dtype == pl.Boolean
    assert result["test_col"].to_list() == [False, False, False]


def test_cast_boolean_column_null_to_false(data_source):
    df = pl.DataFrame({"test_col": ["OUI", None, "NON"], "NOARR": ["A", "B", "C"]})

    result = df.with_columns(data_source.cast_boolean_column("test_col"))

    assert result["test_col"].dtype == pl.Boolean
    assert result["test_col"].to_list() == [True, False, False]


def test_compute_period_fields():

    df = pl.DataFrame(
        {
            "DT_MAT": [datetime(2023, 6, 15, 10, 30, 45), datetime(2024, 1, 1)],
            "NOARR": ["A", "B"],
            "CONDITION": [None, "interdit de 22H à 7H"],
            "DESCR": [None, None],
        }
    )

    result = compute_period_fields(df)

    assert "period_start_date" in result.columns
    assert "period_end_date" in result.columns
    # start_time / end_time are derived in payloads.build_period, not carried by the rows.
    assert "period_start_time" not in result.columns
    assert "period_end_time" not in result.columns
    assert "period_recurrence_type" in result.columns
    assert "period_is_permanent" in result.columns

    assert result["period_start_date"][0] == "2023-06-15T00:00:00+02:00"
    assert result["period_start_date"][1] == "2024-01-01T00:00:00+01:00"
    assert result["period_recurrence_type"][0] == "everyDay"
    assert result["period_is_permanent"][0] is True
    assert result["period_time_slots"].to_list() == [
        None,
        [{"start_time": "2024-01-01T22:00:00+01:00", "end_time": "2024-01-01T07:00:00+01:00"}],
    ]


def test_compute_period_fields_filters_null_dt_mat():
    from datetime import datetime

    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_period_fields,
    )

    df = pl.DataFrame(
        {
            "DT_MAT": [datetime(2023, 6, 15), None, datetime(2024, 1, 1)],
            "NOARR": ["A", "B", "C"],
            "CONDITION": [None, None, None],
            "DESCR": [None, None, None],
        },
        schema_overrides={"CONDITION": pl.Utf8, "DESCR": pl.Utf8},
    )

    result = compute_period_fields(df)

    assert result.height == 2
    assert result["NOARR"].to_list() == ["A", "C"]


def test_compute_location_fields():
    from api.dia_log_client.models import RoadTypeEnum
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_location_fields,
    )

    df = pl.DataFrame(
        {
            "LIBCO": ["Commune A", "Commune B"],
            "LIBRU": ["Rue 1", "Rue 2"],
            "DESCRIPTIF": ["Limitation Vitesse"] * 2,
            "SENS": [0, 0],
            "geometry": [
                "POINT (150000 6850000)",  # Lambert 93, Brest area
                "LINESTRING (150000 6850000, 150100 6850100)",
            ],
        }
    )

    result = compute_location_fields(df)

    assert "location_road_type" in result.columns
    assert "location_label" in result.columns
    assert "location_geometry" in result.columns

    assert result["location_road_type"][0] == RoadTypeEnum.RAWGEOJSON.value
    assert result["location_road_type"][1] == RoadTypeEnum.RAWGEOJSON.value

    assert result["location_label"][0] == "Commune A – Rue 1"
    assert result["location_label"][1] == "Commune B – Rue 2"

    import json

    geom0 = json.loads(result["location_geometry"][0])
    assert "type" in geom0
    assert "coordinates" in geom0


def test_compute_location_fields_filters_null_geometry():
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_location_fields,
    )

    df = pl.DataFrame(
        {
            "LIBCO": ["Commune A", "Commune B", "Commune C"],
            "LIBRU": ["Rue 1", "Rue 2", "Rue 3"],
            "DESCRIPTIF": ["Limitation Vitesse"] * 3,
            "SENS": [0, 0, 0],
            "geometry": [
                "POINT (150000 6850000)",  # Lambert 93
                None,
                "LINESTRING (150000 6850000, 150100 6850100)",
            ],
        }
    )

    result = compute_location_fields(df)

    assert result.height == 2
    assert result["location_label"].to_list() == ["Commune A – Rue 1", "Commune C – Rue 3"]


def test_compute_regulation_fields(data_source):
    """One regulation per NOARR, titled from its first row."""
    df = pl.DataFrame(
        {
            "NOARR": ["REG001", "REG001", "REG002"],
            "DESCRIPTIF": ["Limitation Vitesse", "Limitation Vitesse", "Stationnement interdit"],
            "LIBRU": ["Rue A", "Rue B", "Rue C"],
            "LIEN_URL": [None, None, None],
        }
    )

    result = compute_regulation_fields(df)

    assert "regulation_identifier" in result.columns
    assert "regulation_category" in result.columns
    assert "regulation_subject" in result.columns
    assert "regulation_title" in result.columns
    assert "regulation_other_category_text" in result.columns
    assert "regulation_document_url" in result.columns

    assert result["regulation_identifier"].to_list() == [
        "BR-PL-REG001",
        "BR-PL-REG001",
        "BR-PL-REG002",
    ]
    assert result["regulation_title"][0] == "Limitation Vitesse – Rue A"
    assert result["regulation_title"][1] == "Limitation Vitesse – Rue A"
    assert result["regulation_title"][2] == "Stationnement interdit – Rue C"
    assert result["regulation_other_category_text"][0] == "Circulation"
    assert result["regulation_document_url"][0] is None


def test_compute_regulation_fields_with_url(data_source):
    df = pl.DataFrame(
        {
            "NOARR": ["REG001", "REG001", "REG002"],
            "DESCRIPTIF": ["Limitation Vitesse", "Limitation Vitesse", "Stationnement interdit"],
            "LIBRU": ["Rue A", "Rue B", "Rue C"],
            "LIEN_URL": [
                "https://example.com/arrete1.pdf",
                "https://example.com/arrete1.pdf",
                None,
            ],
        }
    )

    result = compute_regulation_fields(df)

    assert result["regulation_document_url"][0] == "https://example.com/arrete1.pdf"
    assert result["regulation_document_url"][1] == "https://example.com/arrete1.pdf"
    assert result["regulation_document_url"][2] is None
    assert result["regulation_other_category_text"][0] == "Circulation"
    assert result["regulation_other_category_text"][2] == "Circulation"


def test_compute_measure_fields():
    from api.dia_log_client.models import MeasureTypeEnum
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_measure_fields,
    )

    df = pl.DataFrame(
        {
            "DESCRIPTIF": [
                "Limitation Vitesse",
                "Stationnement interdit",
                "Limitation Poids",
                "Sens interdit / Sens unique",
            ],
            "SENS": [1, 1, 1, 0],
            "VITEMAX": [50, 0, 0, 0],
        }
    )

    result = compute_measure_fields(df)

    assert "measure_type_" in result.columns
    assert "measure_max_speed" in result.columns
    assert result.height == 4
    assert result["measure_type_"][0] == MeasureTypeEnum.SPEEDLIMITATION.value
    assert result["measure_type_"][1] == MeasureTypeEnum.PARKINGPROHIBITED.value
    assert result["measure_type_"][2] == MeasureTypeEnum.NOENTRY.value
    assert result["measure_type_"][3] == MeasureTypeEnum.ONEWAY.value
    assert result["measure_max_speed"][0] == 50
    assert result["measure_max_speed"][1] is None
    assert result["measure_max_speed"][2] is None


def test_compute_measure_fields_filters_invalid_descriptif():
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_measure_fields,
    )

    df = pl.DataFrame(
        {
            "DESCRIPTIF": ["Limitation Vitesse", "Invalid Description", "Stationnement interdit"],
            "SENS": [1, 1, 1],
            "VITEMAX": [50, 30, 0],
        }
    )

    result = compute_measure_fields(df)

    assert result.height == 2
    assert result["DESCRIPTIF"].to_list() == ["Limitation Vitesse", "Stationnement interdit"]


def test_discard_misleading_rows():
    """Drops what DiaLog would publish wrong, and only that."""
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        discard_misleading_rows,
    )

    columns = ["NOARR", "DESCRIPTIF", "SENS", "CONDITION", "DESCR", "POIDS", "HAUTEUR"]
    rows = [
        ("undirected", "Limitation Vitesse", None, None, None, 0.0, 0.0),
        ("unknown-sens", "Limitation Vitesse", 2, None, None, 0.0, 0.0),
        ("unread-note", "Stationnement interdit", 0, None, "en épis", 0.0, 0.0),
        (
            "local-access-and-more",
            "Limitation Poids",
            0,
            "sauf desserte locale, sens V.C. 6 -> rue Danton",
            None,
            3.5,
            0.0,
        ),
        (
            "more-in-other-field",
            "Limitation Poids",
            0,
            "sauf desserte locale",
            "transport de marchandises",
            3.5,
            0.0,
        ),
        ("short-number", "Limitation Vitesse", 0, None, "30", 0.0, 0.0),
        ("truncated-exemption", "Interdit dans les 2 sens", 0, "sauf", None, 0.0, 0.0),
        ("invalid-clock", "Limitation Poids", 0, "interdit de 25H à 7H", None, 3.5, 0.0),
        ("number-after-slot", "Limitation Poids", 0, "interdit de 22h à 6h 35", None, 3.5, 0.0),
        ("height", "Limitation Hauteur", 0, None, None, 0.0, 2.1),
        ("blank-text", "Stationnement interdit", 0, " ", None, 0.0, 0.0),
        ("local-access", "Limitation Poids", 0, " Sauf  desserte locale ", None, 3.5, 0.0),
        ("time-slot", "Limitation Poids", 0, "interdit de 22H à 7H", None, 3.5, 0.0),
        (
            "neutral-note",
            "Stationnement interdit aux poids-lourds",
            0,
            "interdit sur chaussée",
            None,
            3.5,
            0.0,
        ),
    ]
    df = pl.DataFrame(rows, schema=columns, orient="row").with_columns(pl.lit(0.0).alias("LARGEUR"))

    result = discard_misleading_rows(df)

    assert result["NOARR"].to_list() == [
        "height",
        "blank-text",
        "local-access",
        "time-slot",
        "neutral-note",
    ]


def test_the_texts_not_read_are_counted_by_model_the_read_ones_left_out():
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        discard_misleading_rows,
    )

    rows = [
        (f"slot-{i}", 0, f"les lundis de {i}h à 9h, livraisons", "sauf desserte locale")
        for i in range(1, 12)
    ] + [("read", 0, "interdit de 22H à 7H", None)]
    df = pl.DataFrame(rows, schema=["NOARR", "SENS", "CONDITION", "DESCR"], orient="row")
    unread = UnreadTexts()

    assert discard_misleading_rows(df, unread)["NOARR"].to_list() == ["read"]

    [text] = unread.recurring()
    assert (text.label, text.objects) == ("CONDITION et DESCR", 11)
    assert text.example == "les lundis de 1h à 9h, livraisons"


def test_a_limit_without_its_own_threshold_reaches_the_rules_without_any():
    """A height limit carrying only a weight, a goods ban without tonnage: no threshold, so
    the common rule leaves them out rather than a ban on every vehicle."""
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_vehicle_fields,
    )

    df = pl.DataFrame(
        {
            "NOARR": ["height-given-as-weight", "no-tonnage", "height"],
            "DESCRIPTIF": [
                "Limitation Hauteur",
                "Interdit aux transports de marchandises",
                "Limitation Hauteur",
            ],
            "POIDS": [3.5, None, 0.0],
            "HAUTEUR": [0.0, None, 2.1],
            "LARGEUR": [0.0, None, 0.0],
            "CYCLO": [False, False, False],
            "VELO": [False, False, False],
            "CONDITION": ["", "", ""],
            "DESCR": ["", "", ""],
        }
    )

    result = apply_rules(compute_vehicle_fields(df), [THRESHOLD_MISSING], canonical=True)

    assert result.frame["NOARR"].to_list() == ["height"]


def test_read_free_text():
    """The free text is read in full, or reported as not read."""
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        read_free_text,
    )

    assert read_free_text("interdit entre 22H et 6H", "sauf desserte locale") == {
        "fully_read": True,
        "local_access": True,
        "time_slots": [["22:00", "06:00"]],
    }
    assert read_free_text("de 20h00 à 6h00", None)["time_slots"] == [["20:00", "06:00"]]
    assert read_free_text(None, "Voie verte")["fully_read"] is True
    # Days of the week are not read: the hours alone would publish every day.
    assert (
        read_free_text("les lundis , mardis de 8h15 à 9h15, de 11h30 à 12h15", None)["fully_read"]
        is False
    )
    assert read_free_text("excepté la desserte riveraine", None)["local_access"] is True
    assert read_free_text("excepté la desserte riveraine", None)["fully_read"] is True
    # Another exemption next to it is not read; nor is the producer's typo corrected.
    assert (
        read_free_text(
            "excepté la desserte riveraine et les véhicules d'entretien des ouvrages publics", None
        )["fully_read"]
        is False
    )
    assert read_free_text("sauf desserte rivearaine", None)["fully_read"] is False


def test_compute_vehicle_fields_restricts_to_the_threshold():
    """A gauge limit targets the vehicles over it, never every vehicle."""
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_vehicle_fields,
    )

    df = pl.DataFrame(
        {
            "DESCRIPTIF": [
                "Limitation Hauteur",
                "Limitation Largeur",
                "Limitation Poids",
                "Interdit dans les 2 sens",
                "Limitation Hauteur",
            ],
            "POIDS": [0.0, 0.0, 12.0, 0.0, 3.5],
            "HAUTEUR": [1.89999998, 0.0, 0.0, 0.0, 2.5],
            "LARGEUR": [0.0, 2.20000005, 0.0, 0.0, 0.0],
            "CYCLO": [False, False, False, False, False],
            "VELO": [False, False, False, False, False],
            "CONDITION": ["", "", "", "", ""],
            "DESCR": ["", "", "", "", ""],
        }
    )

    result = compute_vehicle_fields(df)

    assert result["vehicle_restricted_types"].to_list() == [
        ["dimensions"],
        ["dimensions"],
        ["heavyGoodsVehicle"],
        None,
        ["heavyGoodsVehicle", "dimensions"],
    ]
    assert result["vehicle_all_vehicles"].to_list() == [False, False, False, True, False]
    assert result["vehicle_max_height"].to_list() == [1.9, None, None, None, 2.5]
    assert result["vehicle_max_width"].to_list() == [None, 2.2, None, None, None]
    assert result["vehicle_heavyweight_max_weight"].to_list() == [None, None, 12.0, None, 3.5]


def test_compute_vehicle_fields_reads_local_access():
    """ "sauf desserte locale" adds desserteLocale to the exemptions the row already had."""
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_vehicle_fields,
    )

    df = pl.DataFrame(
        {
            "DESCRIPTIF": [
                "Limitation Poids",
                "Interdit à  tous véhicules à moteur",
                "Interdit dans les 2 sens",
                "Interdit dans les 2 sens",
            ],
            "POIDS": [3.5, 0.0, 0.0, 0.0],
            "HAUTEUR": [0.0, 0.0, 0.0, 0.0],
            "LARGEUR": [0.0, 0.0, 0.0, 0.0],
            "CYCLO": [False, False, False, True],
            "VELO": [False, False, False, True],
            "CONDITION": ["sauf desserte locale", None, None, None],
            "DESCR": [None, "Sauf desserte locale", None, None],
        }
    )

    result = compute_vehicle_fields(df)

    assert result["vehicle_exempted_types"].to_list() == [
        ["desserteLocale"],
        ["bicycle", "pedestrians", "desserteLocale"],
        None,
        ["other", "bicycle"],
    ]
    assert result["vehicle_other_exempted_type_text"].to_list() == [None, None, None, "cyclomoteur"]
    assert "_local_access" not in result.columns


def test_compute_measure_fields_filters_invalid_speed():
    from integrations.co_brest.permanent_lineaire.data_source_integration import (
        compute_measure_fields,
    )

    df = pl.DataFrame(
        {
            "DESCRIPTIF": ["Limitation Vitesse", "Limitation Vitesse", "Limitation Vitesse"],
            "SENS": [1, 1, 1],
            "VITEMAX": [50, 0, None],  # Second and third are invalid
        }
    )

    result = compute_measure_fields(df)

    assert result.height == 1
    assert result["measure_max_speed"][0] == 50


def test_bans_on_pedestrians_or_cycles_are_left_out():
    df = pl.DataFrame(
        {
            "DESCRIPTIF": [
                "Interdit aux cycles",
                "Interdit aux piétons",
                "Piste / Bande / Trottoir cyclable",
                "Interdit aux cyclomoteurs",
            ]
        }
    )
    result = apply_rules(df, [PEDESTRIANS_OR_CYCLES])
    assert result.frame["DESCRIPTIF"].to_list() == ["Interdit aux cyclomoteurs"]


def test_sens_one_and_a_one_way_street_hold_along_the_line():
    """A one-way street is drawn the way traffic may go, whatever SENS says."""
    df = pl.DataFrame(
        {
            "DESCRIPTIF": ["Limitation Vitesse", "Limitation Vitesse"]
            + ["Sens interdit / Sens unique"] * 2,
            "SENS": [0, 1, 0, 1],
        }
    )
    assert df.select(compute_direction().alias("d"))["d"].to_list() == [
        "BOTH",
        "A_TO_B",
        "A_TO_B",
        "A_TO_B",
    ]


def test_a_one_way_line_in_several_pieces_is_left_out():
    multi = '{"type": "MultiLineString", "coordinates": []}'
    line = '{"type": "LineString", "coordinates": []}'
    df = pl.DataFrame(
        {
            "NOARR": ["one-way-multi", "both-ways-multi", "one-way-line"],
            "location_direction": ["A_TO_B", "BOTH", "B_TO_A"],
            "location_geometry": [multi, multi, line],
        }
    )
    result = apply_rules(df, [ONE_WAY_MULTILINE])
    assert result.frame["NOARR"].to_list() == ["both-ways-multi", "one-way-line"]
