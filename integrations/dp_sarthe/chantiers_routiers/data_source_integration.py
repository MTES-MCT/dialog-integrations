"""Sarthe: road works on the departmental roads, one regulation per work site."""

import polars as pl
from loguru import logger

from api.dia_log_client.models import (
    DirectionEnum,
    MeasureTypeEnum,
    PostApiRegulationsAddBodyCategory,
    PostApiRegulationsAddBodySubject,
    RoadTypeEnum,
)
from canonical.source import BaseDataSourceIntegration
from integrations.dp_sarthe.chantiers_routiers.schema import SartheChantiersRoutiersSchema
from toolkit.connectors import opendatasoft
from toolkit.transforms.local_time import end_of_local_day, start_of_local_day
from toolkit.transforms.titles import truncate

URL = "https://data.sarthe.fr/api/explore/v2.1/catalog/datasets/227200029_chantiers_routiers/exports/parquet"
IDENTIFIER_PREFIX = "SA-CR-"
# "RD 0074 : Du 3+150 au 4+0": road, then start and end milestones with their abscissas.
LOCATION_PATTERN = r"RD (\d+) : Du (\d+)\+(\d+) au (\d+)\+(\d+)"


class DataSourceIntegration(BaseDataSourceIntegration):
    raw_data_schema = SartheChantiersRoutiersSchema
    name = "chantiers_routiers"
    identifier_prefix = IDENTIFIER_PREFIX

    def fetch_raw_data(self) -> pl.DataFrame:
        return opendatasoft.read_export(URL)

    def compute_clean_data(self, raw_data):
        return (
            raw_data.pipe(self.count_dataset_restrictions)
            .pipe(compute_measure_fields)
            .pipe(compute_location_fields)
            .pipe(compute_period_fields)
            .pipe(compute_regulation_fields)
            .with_columns(vehicle_all_vehicles=pl.lit(True))
            .pipe(self.count_retained_restrictions)
        )


def compute_measure_fields(df: pl.DataFrame) -> pl.DataFrame:
    """Measure type from `mode_exp`, the traffic arrangement during the works.

    Unknown values are dropped and counted, never defaulted to NOENTRY: a wrong road closure
    is broadcast to GPS apps. "Limitation de vitesse" is dropped too, with no speed column.
    """
    mode_exp = pl.col("mode_exp").str.to_lowercase().str.strip_chars()

    df = df.with_columns(
        [
            pl.when(mode_exp.str.contains("alternat"))
            .then(pl.lit(MeasureTypeEnum.ALTERNATEROAD.value))
            .when(mode_exp.str.starts_with("route barrée"))
            .then(pl.lit(MeasureTypeEnum.NOENTRY.value))
            # Traffic diverted both ways: the section is closed.
            .when(mode_exp == "déviation 2 sens")
            .then(pl.lit(MeasureTypeEnum.NOENTRY.value))
            .otherwise(pl.lit(None))
            .alias("measure_type_"),
        ]
    )

    unmapped = df.filter(pl.col("measure_type_").is_null())
    if unmapped.height > 0:
        values = unmapped["mode_exp"].value_counts().sort("count", descending=True)
        logger.warning(
            f"Dropping {unmapped.height} rows due to unable to infer restriction type "
            f"from mode_exp: {values.rows()}"
        )
    df = df.filter(pl.col("measure_type_").is_not_null())

    return df


def compute_period_fields(df: pl.DataFrame):
    return df.with_columns(
        [
            start_of_local_day(df, "date_debut").alias("period_start_date"),
            end_of_local_day(df, "date_fin").alias("period_end_date"),
            pl.lit("everyDay").alias("period_recurrence_type"),
            pl.lit(False).alias("period_is_permanent"),
        ]
    )


def compute_location_fields(df: pl.DataFrame):
    """Departmental road and milestones read from `loc_txt`; a row it does not give them
    is dropped, the API refusing a numbered road without its number."""
    location = pl.col("loc_txt").str.strip_chars()
    unread = df.filter(~location.str.contains(LOCATION_PATTERN).fill_null(False))
    if unread.height:
        logger.warning(
            f"Dropping {unread.height}/{df.height} rows whose loc_txt names no road and "
            f"milestones: {unread['loc_txt'].to_list()[:10]}"
        )
    df = df.filter(location.str.contains(LOCATION_PATTERN).fill_null(False))

    def part(group: int) -> pl.Expr:
        return location.str.extract(LOCATION_PATTERN, group)

    return df.with_columns(
        location_administrator=pl.lit("Sarthe"),
        location_road_type=pl.lit(RoadTypeEnum.DEPARTMENTALROAD.value),
        location_road_number=pl.lit("D") + part(1).str.strip_chars_start("0"),
        location_from_department_code=pl.lit("72"),
        location_from_point_number=part(2),
        location_from_abscissa=part(3).cast(pl.Int64),
        location_from_side=pl.lit("U"),
        location_to_department_code=pl.lit("72"),
        location_to_point_number=part(4),
        location_to_abscissa=part(5).cast(pl.Int64),
        location_to_side=pl.lit("U"),
        location_direction=pl.lit(DirectionEnum.BOTH.value),
    )


def compute_regulation_fields(df: pl.DataFrame):
    return df.with_columns(
        regulation_identifier=pl.lit(IDENTIFIER_PREFIX) + pl.col("objectid").cast(pl.String),
        regulation_category=pl.lit(PostApiRegulationsAddBodyCategory.TEMPORARYREGULATION.value),
        regulation_subject=pl.lit(PostApiRegulationsAddBodySubject.ROADMAINTENANCE.value),
        regulation_title=truncate(pl.lit("Travaux : ") + pl.col("nature_trvx").fill_null("")),
    )
