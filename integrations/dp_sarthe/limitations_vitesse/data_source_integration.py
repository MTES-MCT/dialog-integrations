"""Sarthe: speed limits on the departmental roads, one regulation per stretch."""

import hashlib

import polars as pl
from loguru import logger

from api.dia_log_client.models import (
    MeasureTypeEnum,
    PostApiRegulationsAddBodyCategory,
    PostApiRegulationsAddBodySubject,
    RoadTypeEnum,
)
from canonical.source import BaseDataSourceIntegration
from integrations.dp_sarthe import side
from integrations.dp_sarthe.limitations_vitesse.schema import SartheRawDataSchema
from toolkit.connectors import opendatasoft
from toolkit.rules.location import GEOMETRY_MISSING
from toolkit.transforms.copies import drop_copies
from toolkit.transforms.periods import permanent_period
from toolkit.transforms.titles import truncate

URL = (
    "https://data.sarthe.fr"
    "/api/explore/v2.1/catalog/datasets/227200029_limitations-vitesse/exports/csv"
    "?lang=fr&timezone=Europe%2FBerlin&use_labels=true&delimiter=%3B"
)
IDENTIFIER_PREFIX = "SA-LV-"
# What the stretch's own fields identify it by. The layer has no stable id: an edited
# stretch is deleted and created again under its new hash.
IDENTITY = ["loc_txt", "measure_max_speed", "longueur"]


class DataSourceIntegration(BaseDataSourceIntegration):
    raw_data_schema = SartheRawDataSchema
    name = "limitations_vitesse"
    identifier_prefix = IDENTIFIER_PREFIX
    disabled_rules = side.ONE_DIRECTION_READ

    def fetch_raw_data(self) -> pl.DataFrame:
        # As text: an inferred integer column would silently empty `70 PL`.
        return opendatasoft.read_export(URL, separator=";", encoding="utf8", infer_schema=False)

    def compute_clean_data(self, raw_data: pl.DataFrame) -> pl.DataFrame:
        return (
            raw_data.pipe(self.count_dataset_restrictions)
            .pipe(compute_measure_fields)
            .pipe(compute_location_fields)
            .with_columns(
                *permanent_period(),
                vehicle_all_vehicles=pl.lit(True),
            )
            .pipe(compute_regulation_fields)
            .pipe(self.apply_rules, GEOMETRY_MISSING)
            .pipe(self.count_retained_restrictions)
        )


def compute_measure_fields(df: pl.DataFrame) -> pl.DataFrame:
    """Speed limitation from VITESSE; a value that is not a speed in ]0, 130] is dropped."""
    raw = pl.col("VITESSE").cast(pl.String).str.strip_chars()
    whole = raw.str.extract(r"^(\d+)(?:\.0+)?$", 1)
    speed = whole.cast(pl.Int64, strict=False)
    invalid = speed.is_null() | (speed <= 0) | (speed > 130)

    dropped = df.filter(invalid)
    if dropped.height:
        logger.warning(
            f"Dropping {dropped.height}/{df.height} rows whose VITESSE is not a speed: "
            f"{dropped['VITESSE'].value_counts(sort=True).rows()}"
        )
    return df.filter(~invalid).with_columns(
        measure_max_speed=speed,
        measure_type_=pl.lit(MeasureTypeEnum.SPEEDLIMITATION.value),
    )


def compute_location_fields(df: pl.DataFrame) -> pl.DataFrame:
    """The trace as given (GeoJSON), labelled and oriented by `loc_txt`."""
    return df.with_columns(
        location_road_type=pl.lit(RoadTypeEnum.RAWGEOJSON.value),
        location_label=pl.col("loc_txt").fill_null("Département de la Sarthe"),
        location_geometry=pl.col("geo_shape"),
        location_direction=side.direction(pl.col("loc_txt")),
    )


def compute_regulation_fields(df: pl.DataFrame) -> pl.DataFrame:
    """`SA-LV-{md5(loc_txt|speed|length)}`, one regulation per stretch.

    An exact copy of a row is dropped; two different stretches sharing an identifier are
    both dropped, neither being the one DiaLog holds.
    """
    # The length written as a decimal (`299.0`), as in the identifiers DiaLog already holds.
    length = pl.col("longueur").cast(pl.Float64, strict=False).cast(pl.String)
    df = drop_copies(df, [*IDENTITY, "geo_shape"]).with_columns(
        _hash=pl.concat_str(
            [pl.col("loc_txt"), pl.col("measure_max_speed").cast(pl.String), length],
            separator="|",
        ).map_elements(lambda s: hashlib.md5(s.encode()).hexdigest(), return_dtype=pl.String)
    )
    shared = df.filter(pl.col("_hash").is_duplicated())
    if shared.height:
        logger.warning(
            f"Dropping {shared.height} stretches whose identifier another stretch shares: "
            f"{shared['loc_txt'].unique().to_list()[:10]}"
        )
    speed = pl.col("measure_max_speed").cast(pl.String)
    return df.filter(~pl.col("_hash").is_duplicated()).with_columns(
        regulation_identifier=pl.lit(IDENTIFIER_PREFIX) + pl.col("_hash"),
        regulation_category=pl.lit(PostApiRegulationsAddBodyCategory.PERMANENTREGULATION.value),
        regulation_subject=pl.lit(PostApiRegulationsAddBodySubject.OTHER.value),
        regulation_other_category_text=pl.lit("Limitation de vitesse"),
        regulation_title=truncate(
            pl.format("Limitation de vitesse à {} km/h – {}", speed, pl.col("location_label"))
        ),
    )
