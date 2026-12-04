"""Sarthe: weight, height and width restrictions, one regulation per stretch."""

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
from integrations.dp_sarthe.restrictions_gabarits.schema import (
    SartheRestrictionGabaritsRawDataSchema,
)
from toolkit.connectors import opendatasoft
from toolkit.rules.location import GEOMETRY_MISSING
from toolkit.transforms.copies import drop_copies
from toolkit.transforms.periods import permanent_period
from toolkit.transforms.titles import truncate
from toolkit.transforms.vehicle_types import one_measure_per_limit

URL = "https://data.sarthe.fr/api/explore/v2.1/catalog/datasets/227200029_restrictions_gabarits/exports/csv?lang=fr&timezone=Europe%2FLondon&use_labels=true&delimiter=%3B"
IDENTIFIER_PREFIX = "SA-GB-"
LIMITS = {
    "tonnage": "vehicle_heavyweight_max_weight",
    "hauteur": "vehicle_max_height",
    "largeur": "vehicle_max_width",
}


class DataSourceIntegration(BaseDataSourceIntegration):
    raw_data_schema = SartheRestrictionGabaritsRawDataSchema
    name = "restrictions_gabarits"
    identifier_prefix = IDENTIFIER_PREFIX
    disabled_rules = side.ONE_DIRECTION_READ

    def fetch_raw_data(self) -> pl.DataFrame:
        # As text: an unreadable limit becomes none and the threshold rule counts it.
        df = opendatasoft.read_export(URL, separator=";", encoding="utf8", infer_schema=False)
        return df.rename(
            {
                "localisation curviligne": "localisation_curviligne",
                "Type de restriction": "type_de_restriction",
            }
        )

    def compute_clean_data(self, raw_data: pl.DataFrame) -> pl.DataFrame:
        return (
            drop_shared_identifiers(raw_data)
            .pipe(read_limits)
            .pipe(one_measure_per_limit)
            .pipe(self.count_dataset_restrictions)
            .pipe(compute_location_fields)
            .with_columns(
                *permanent_period(),
                measure_type_=pl.lit(MeasureTypeEnum.NOENTRY.value),
                vehicle_all_vehicles=pl.lit(False),
            )
            .pipe(compute_regulation_fields)
            .pipe(self.apply_rules, GEOMETRY_MISSING)
            .pipe(self.count_retained_restrictions)
        )


def drop_shared_identifiers(df: pl.DataFrame) -> pl.DataFrame:
    """An exact copy of a row is dropped; two different rows sharing an `objectid` are both
    dropped, neither being the one DiaLog holds."""
    df = drop_copies(df, df.columns)
    shared = df.filter(pl.col("objectid").is_duplicated())
    if shared.height:
        logger.warning(
            f"Dropping {shared.height} rows whose objectid another row shares: "
            f"{shared['objectid'].unique().to_list()}"
        )
    return df.filter(~pl.col("objectid").is_duplicated())


def read_limits(df: pl.DataFrame) -> pl.DataFrame:
    """Each limit as a number of tonnes or metres; 0 or an unreadable value is no limit."""
    return df.with_columns(
        pl.when(value > 0).then(value).alias(canonical)
        for column, canonical in LIMITS.items()
        for value in [
            pl.col(column).cast(pl.String).str.replace(",", ".").cast(pl.Float64, strict=False)
        ]
    )


def compute_location_fields(df: pl.DataFrame) -> pl.DataFrame:
    """The trace as given (GeoJSON), labelled and oriented by its linear reference."""
    return df.with_columns(
        location_road_type=pl.lit(RoadTypeEnum.RAWGEOJSON.value),
        location_label=pl.col("localisation_curviligne").fill_null("Département de la Sarthe"),
        location_geometry=pl.col("geo_shape"),
        location_direction=side.direction(pl.col("localisation_curviligne")),
    )


def compute_regulation_fields(df: pl.DataFrame) -> pl.DataFrame:
    objectid = pl.col("objectid").cast(pl.String)
    return df.with_columns(
        regulation_identifier=pl.lit(IDENTIFIER_PREFIX) + objectid,
        regulation_category=pl.lit(PostApiRegulationsAddBodyCategory.PERMANENTREGULATION.value),
        regulation_subject=pl.lit(PostApiRegulationsAddBodySubject.OTHER.value),
        regulation_other_category_text=pl.lit("Circulation"),
        regulation_title=truncate(
            pl.format(
                "{} - {} - {}",
                objectid,
                pl.col("nature").fill_null(""),
                pl.col("site").fill_null(""),
            )
        ),
    )
