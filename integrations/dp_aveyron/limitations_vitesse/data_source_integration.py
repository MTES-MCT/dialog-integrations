"""Aveyron: limitations-de-vitesse-du-departement."""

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
from integrations.dp_aveyron.limitations_vitesse.schema import (
    AveyronLimitationsVitesseRawDataSchema,
)
from toolkit.connectors import opendatasoft
from toolkit.transforms.periods import permanent_period
from toolkit.transforms.vehicle_types import HEAVY_GOODS_VEHICLE

URL = "https://opendata.aveyron.fr/api/explore/v2.1/catalog/datasets/limitations-de-vitesse-du-departement-aveyron/exports/parquet"


# DiaLog geocodes each milestone stretch (kilometres long) and the router cuts at 60 s:
# 100 locations per POST timed out on the staging, 50 stays well under.
MAX_LOCATIONS_PER_REGULATION = 50


class DataSourceIntegration(BaseDataSourceIntegration):
    raw_data_schema = AveyronLimitationsVitesseRawDataSchema
    name = "limitation_vitesse"
    identifier_prefix = "AV-LV-"

    # One measure per signature, carrying every stretch. The grouped fallbacks of the
    # default limits carry thousands, hence the ceiling.
    group_locations_by_measure = True
    max_locations_per_regulation = MAX_LOCATIONS_PER_REGULATION

    # DiaLog orients a numbered road from its start milestone since 2026-11-04: a limit
    # signposted on one side only is published that way (`compute_direction`).
    disabled_rules = {
        "ONE_DIRECTION": "direction read from the signposted side by compute_direction"
    }

    def fetch_raw_data(self) -> pl.DataFrame:
        return opendatasoft.read_export(URL)

    def preprocess_raw_data(self, raw_data):
        """Drop rows whose milestones are not numeric.

        The export carries a stray header line ("Début" in prd) that would fail the schema
        coercion, and with it the whole integration.
        """
        numeric = pl.all_horizontal(
            [
                pl.col(c).cast(pl.Float64, strict=False).is_not_null()
                for c in ("prd", "prf", "abd", "abf")
            ]
        )
        n_dropped = raw_data.select((~numeric).sum()).item()
        if n_dropped > 0:
            logger.warning(f"Dropping {n_dropped}/{raw_data.height} rows with a non-numeric PR")
        return raw_data.filter(numeric)

    def compute_clean_data(self, raw_data):
        # A `30 PL` row states two restrictions: the general limit and the lorries' own.
        heavy_goods = (
            pl.col("limit_spec").fill_null("").str.strip_chars().str.contains(HEAVY_GOODS_LIMIT)
        )
        self.dataset_restrictions = raw_data.height + raw_data.select(heavy_goods.sum()).item()
        return (
            raw_data.pipe(compute_measure_fields)
            .pipe(compute_period_fields)
            # Before the direction is read: a heavy goods limit reads its own.
            .pipe(add_heavy_goods_limits)
            .pipe(compute_location_fields)
            # After the locations: the blocklist names stretches by their milestones.
            .pipe(discard_refused_segments)
            # Before the rows are grouped into regulations.
            .pipe(self.apply_rules)
            # Before duplicates are merged: the rows fetched count them too.
            .pipe(self.count_retained_restrictions)
            .pipe(compute_regulation_fields)
            .pipe(compute_vehicle_fields)
            .pipe(compute_split_order)
        )


# Stretches the API refuses to geolocate, found by probing. One refused stretch sank its
# whole regulation until DiaLog accepted partial writes (2026-12); it now leaves them out
# itself. Keyed on milestones since the source has no line identifier.
# Not a rule: PR 999 is accepted on 17 other stretches, and D888/D911 refuse 2 of 71 and 44.
REFUSED_SEGMENTS: frozenset[str] = frozenset(
    {
        # 2026-09-07
        "D1088B1-de-0+0-a-999+0",
        "D888-de-84+468-a-85+945",
        "D888-de-85+945-a-86+286",
        "D911-de-15+52-a-16+242",
        "D911-de-6+636-a-15+52",
        "D920AB1-de-0+0-a-999+0",
        "D920AB2-de-0+0-a-999+0",
        # 2026-09-18
        "D259-de-1+235-a-2+0",
        "D259-de-2+0-a-999+0",
        "D33-de-18+878-a-18+1017",
        "D568-de-1+924-a-2+239",
    }
)


# Another vehicle-class limit makes "every vehicle at 90" false, so the stretch is dropped.
# A condition (`70 chaussee mouillee`, 11 rows) leaves the general limit true: kept (decided
# 2026-09-22). Deliberately wider than the values observed.
VEHICLE_CLASS_PATTERN = r"(?i)\bPL\b|poids.lourd|camion|autocar|\bbus\b|\bcar\b|>\s*\d+\s*t\b"

# `30 PL` is 30 km/h for lorries over 3.5 t, `50 PL>12T` for those over 12 t: how this
# producer writes it (decided 2026-11-29, 62 of 5 814 rows), not a rule for other sources.
HEAVY_GOODS_LIMIT = r"(?i)^(\d+)\s*PL(?:\s*>\s*(\d+)\s*t)?$"
HEAVY_GOODS_DEFAULT_WEIGHT = 3.5


def add_heavy_goods_limits(df: pl.DataFrame) -> pl.DataFrame:
    """Add each heavy goods limit of `limit_spec` as a row of its own, next to the general
    limit; drop the stretches whose `limit_spec` sets a limit for another vehicle class."""
    spec = pl.col("limit_spec").fill_null("").str.strip_chars()
    specified = spec != ""
    heavy_goods = spec.str.contains(HEAVY_GOODS_LIMIT)
    conflicting = specified & spec.str.contains(VEHICLE_CLASS_PATTERN) & ~heavy_goods

    lorries = (
        df.filter(heavy_goods)
        .with_columns(
            spec.str.extract(HEAVY_GOODS_LIMIT, 1).cast(pl.Int64).alias("measure_max_speed"),
            spec.str.extract(HEAVY_GOODS_LIMIT, 2)
            .cast(pl.Float64)
            .fill_null(HEAVY_GOODS_DEFAULT_WEIGHT)
            .alias("vehicle_heavyweight_max_weight"),
        )
        .with_columns(measure_group_key().alias("measure_group_key"))
    )
    if lorries.height:
        logger.info(f"Adding {lorries.height} heavy goods limits next to their general limit")

    n_conflicting = df.select(conflicting.sum()).item()
    if n_conflicting:
        values = sorted(df.filter(conflicting)["limit_spec"].unique().to_list())
        logger.warning(
            f"Discarding {n_conflicting}/{df.height} stretches whose limit differs for a "
            f"vehicle class we cannot publish: {values}"
        )
    conditional = specified & ~conflicting & ~heavy_goods
    n_conditional = df.select(conditional.sum()).item()
    if n_conditional:
        values = sorted(df.filter(conditional)["limit_spec"].unique().to_list())
        logger.info(
            f"Keeping {n_conditional} stretches under a condition DiaLog cannot express; "
            f"their general limit is published alone: {values}"
        )
    return pl.concat([df.filter(~conflicting), lorries])


def compute_split_order(df: pl.DataFrame) -> pl.DataFrame:
    """Rank the rows by road and milestone, so each slice of a split regulation covers
    consecutive roads rather than a random sample of the department."""
    return (
        df.sort(
            [
                "location_road_number",
                pl.col("location_from_point_number").cast(pl.Int64, strict=False),
                "location_from_abscissa",
            ],
            nulls_last=True,
        )
        .with_row_index("regulation_split_order")
        .with_columns(pl.col("regulation_split_order").cast(pl.Int64))
    )


def segment_key() -> pl.Expr:
    """`D920-de-39+719-a-39+880`: the only key of a row, the source ships none."""
    return (
        pl.col("location_road_number")
        + pl.lit("-de-")
        + pl.col("location_from_point_number")
        + pl.lit("+")
        + pl.col("location_from_abscissa").cast(pl.Utf8)
        + pl.lit("-a-")
        + pl.col("location_to_point_number")
        + pl.lit("+")
        + pl.col("location_to_abscissa").cast(pl.Utf8)
    )


def discard_refused_segments(df: pl.DataFrame):
    """Drop the stretches the API cannot geolocate, before they sink their regulation."""
    refused = segment_key().is_in(list(REFUSED_SEGMENTS))
    n_refused = df.select(refused.sum()).item()
    if n_refused:
        logger.info(
            f"Discarding {n_refused} stretches the API cannot geolocate "
            f"(blocklist of {len(REFUSED_SEGMENTS)} entries, measured on the preprod)"
        )
    return df.filter(~refused)


def measure_group_key() -> pl.Expr:
    """`V70`, `V30-PL3-5` for lorries over 3.5 t: rows sharing it in one regulation collapse
    into one measure. The direction travels on each location.

    The decimal point becomes a hyphen: the key ends up in fallback identifiers, in URL paths.
    """
    weight = (
        pl.col("vehicle_heavyweight_max_weight")
        .cast(pl.String)
        .str.replace(r"\.0$", "")
        .str.replace(r"\.", "-")
    )
    return (
        pl.when(weight.is_null())
        .then(pl.format("V{}", pl.col("measure_max_speed")))
        .otherwise(pl.format("V{}-PL{}", pl.col("measure_max_speed"), weight))
    )


def compute_measure_fields(df: pl.DataFrame):
    """Measure type, speed and group key; a row with no readable speed is dropped.

    The column has always been full: the guard turns an upstream change into a count rather
    than a null identifier.
    """
    df = df.with_columns(
        [
            pl.lit(MeasureTypeEnum.SPEEDLIMITATION.value).alias("measure_type_"),
            pl.col("limit").alias("measure_max_speed"),
            # Every vehicle: `add_heavy_goods_limits` sets it on the lorry rows it adds.
            pl.lit(None, dtype=pl.Float64).alias("vehicle_heavyweight_max_weight"),
        ]
    )

    speechless = pl.col("measure_max_speed").is_null()
    n_speechless = df.select(speechless.sum()).item()
    if n_speechless > 0:
        logger.warning(f"Dropping {n_speechless}/{df.height} rows with no readable speed")
    df = df.filter(~speechless)

    return df.with_columns(measure_group_key().alias("measure_group_key"))


def compute_period_fields(df: pl.DataFrame):
    """Permanent and undated: the source has no date."""
    return df.with_columns(permanent_period())


# `cote` is left out: it becomes `location_direction`, so a stretch limited alike both ways
# is one measure, not two.
SEGMENT_KEY = [
    "location_road_number",
    "location_from_point_number",
    "location_from_abscissa",
    "location_to_point_number",
    "location_to_abscissa",
    "measure_max_speed",
    "vehicle_heavyweight_max_weight",
]


def compute_direction() -> pl.Expr:
    """Read the direction from the sides the limit is signposted on.

    `droite` faces traffic towards increasing PR, our A_TO_B (checked 2026-08-31 on the
    D920, PR 39+719). `centre` or no side gives BOTH: overstated rather than misdirected.
    """
    signposted_right = (pl.col("cote") == "droite").any().over(SEGMENT_KEY)
    signposted_left = (pl.col("cote") == "gauche").any().over(SEGMENT_KEY)
    return (
        pl.when(signposted_right & signposted_left)
        .then(pl.lit(DirectionEnum.BOTH.value))
        .when(signposted_right)
        .then(pl.lit(DirectionEnum.A_TO_B.value))
        .when(signposted_left)
        .then(pl.lit(DirectionEnum.B_TO_A.value))
        .otherwise(pl.lit(DirectionEnum.BOTH.value))
    )


def compute_location_fields(df: pl.DataFrame):
    """Departmental-road location; `geo_shape` is not sent, DiaLog geocodes the milestones."""

    return df.with_columns(
        [
            pl.lit("Aveyron").alias("location_administrator"),
            pl.lit(RoadTypeEnum.DEPARTMENTALROAD.value).alias("location_road_type"),
            pl.col("route").str.split("_").list.last().alias("location_road_number"),
            pl.lit("12").alias("location_from_department_code"),
            pl.col("prd").cast(pl.Utf8).alias("location_from_point_number"),
            pl.col("abd").round().cast(pl.Int64).alias("location_from_abscissa"),
            pl.lit("U").alias("location_from_side"),
            pl.lit("12").alias("location_to_department_code"),
            pl.col("prf").cast(pl.Utf8).alias("location_to_point_number"),
            pl.col("abf").round().cast(pl.Int64).alias("location_to_abscissa"),
            pl.lit("U").alias("location_to_side"),
        ]
    ).with_columns(compute_direction().alias("location_direction"))


MAX_IDENTIFIER_LENGTH = 60  # API contract

# Prefixed so our batch stays recognisable and removable in one go.
IDENTIFIER_PREFIX = "AV-LV"


def normalize_reference(reference: pl.Expr) -> pl.Expr:
    """Reduce a producer reference ("143/2025 Conques") to what survives a URL path.

    Identifiers travel in the path of the DELETE and publish endpoints.
    """
    return reference.str.replace_all(r"[^A-Za-z0-9]+", "-").str.strip_chars("-")


def compute_regulation_fields(df: pl.DataFrame):
    """Identifier, title and category of the permanent regulation.

    `AV-LV-{num_arrete}`, or `AV-LV-{V70}`: one grouped arrete per speed for the rows citing
    none. Identifying by stretch would invent one legal act per section and move with
    every redrawn trace. Rows are deduplicated on SEGMENT_KEY.
    """
    df = df.with_columns(normalize_reference(pl.col("num_arrete")).alias("num_arrete"))

    has_arrete = pl.col("num_arrete").is_not_null() & (pl.col("num_arrete") != "")
    n_no_arrete = df.select((~has_arrete).sum()).item()
    if n_no_arrete > 0:
        logger.info(
            f"{n_no_arrete}/{df.height} rows cite no num_arrete: gathered into one grouped "
            "fallback per speed"
        )

    # Keep the row carrying an arrete number when the same measure appears with and without,
    # and order the rest so the survivor does not depend on the order of the export.
    n_duplicates = df.height - df.unique(subset=SEGMENT_KEY).height
    if n_duplicates > 0:
        logger.warning(f"Merging {n_duplicates} rows describing an already covered measure")
    df = (
        df.with_columns((~has_arrete).alias("_no_arrete"))
        .sort(["_no_arrete", "num_arrete"], nulls_last=True)
        .unique(subset=SEGMENT_KEY, keep="first", maintain_order=True)
        .drop("_no_arrete")
    )

    df = df.with_columns(
        (
            pl.lit(f"{IDENTIFIER_PREFIX}-")
            + pl.when(has_arrete).then(pl.col("num_arrete")).otherwise(pl.col("measure_group_key"))
        ).alias("regulation_identifier")
    )

    n_too_long = df.select(
        (pl.col("regulation_identifier").str.len_chars() > MAX_IDENTIFIER_LENGTH).sum()
    ).item()
    if n_too_long > 0:
        logger.error(f"{n_too_long} identifiers exceed {MAX_IDENTIFIER_LENGTH} characters")

    # The API keeps the title of the first row only, so titles are computed per regulation.
    roads = pl.col("location_road_number").unique().sort().str.join(", ")
    speeds = pl.col("measure_max_speed").unique().sort().cast(pl.Utf8).str.join(", ")
    # The count tells a reader how wide the arrete is: a fallback can hold 160 sections.
    sections = pl.format(
        "{} section{}", pl.len(), pl.when(pl.len() > 1).then(pl.lit("s")).otherwise(pl.lit(""))
    )
    # A fallback groups one measure_group_key: one vehicle class.
    weight = pl.col("vehicle_heavyweight_max_weight").cast(pl.String).str.replace(r"\.0$", "")
    lorries = (
        pl.when(weight.is_null())
        .then(pl.lit(""))
        .otherwise(pl.format(" poids lourds de plus de {} t", weight.str.replace(r"\.", ",")))
    )

    return df.with_columns(
        [
            pl.lit(PostApiRegulationsAddBodyCategory.PERMANENTREGULATION.value).alias(
                "regulation_category"
            ),
            pl.lit(PostApiRegulationsAddBodySubject.OTHER.value).alias("regulation_subject"),
            pl.when(has_arrete)
            .then(
                pl.col("num_arrete")
                + pl.lit(" - Limitation de vitesse - ")
                + roads.over("regulation_identifier")
                + pl.lit(" (")
                + sections.over("regulation_identifier")
                + pl.lit(")")
            )
            .otherwise(
                # Naming one stretch would misdescribe the N others of the fallback.
                pl.lit("Limitation de vitesse ")
                + speeds.over("regulation_identifier")
                + pl.lit(" km/h")
                + lorries
                + pl.lit(" - Département de l'Aveyron (")
                + sections.over("regulation_identifier")
                + pl.lit(")")
            )
            .alias("regulation_title"),
            pl.lit("Limitation de vitesse").alias("regulation_other_category_text"),
        ]
    )


def compute_vehicle_fields(df: pl.DataFrame):
    lorries = pl.col("vehicle_heavyweight_max_weight").is_not_null()
    return df.with_columns(
        (~lorries).alias("vehicle_all_vehicles"),
        pl.when(lorries).then(pl.lit([HEAVY_GOODS_VEHICLE])).alias("vehicle_restricted_types"),
    )
