"""Rennes Métropole traffic orders (WFS layer `trp_rout:arretes_circulation`), one row per
measure of an order on one stretch.

`id_arrete` is the order: its category, nature and dates were the same on all its rows
(2026-11-23, 2026-11-29), and it did not change from 2026-12-04 to 2026-12-13.
"""

import math

import polars as pl
import shapely
from loguru import logger

import external_query
from api.dia_log_client.models import (
    DirectionEnum,
    MeasureTypeEnum,
    PeriodRecurrenceTypeEnum,
    PostApiRegulationsAddBodyCategory,
    PostApiRegulationsAddBodySubject,
    RoadTypeEnum,
)
from api.dia_log_client.models import (
    PostApiRegulationsAddBodyMeasuresItemVehicleSetType0ExemptedTypesType0Item as VehicleExemptedTypeEnum,  # noqa: E501
)
from canonical.source import BaseDataSourceIntegration
from integrations.co_rennes.arretes_circulation.free_text import (
    BOTH_WAYS,
    CARDINAL_WAY,
    HOURS,
    VEHICLES,
    read_hours,
    read_speed,
    read_vehicles,
    read_way,
    without_way,
)
from integrations.co_rennes.arretes_circulation.schema import (
    RennesArretesCirculationRawDataSchema,
)
from report.unread_texts import UnreadTexts
from toolkit.connectors.wfs import assert_lon_lat_bbox, features_to_dataframe
from toolkit.rules.location import (
    GEOMETRY_MISSING,
    OUTSIDE_PERIMETER,
    extends_outside_perimeter,
)
from toolkit.rules.measure import SPEED_MISSING
from toolkit.rules.rule import Nature, Outcome, Rule
from toolkit.rules.vehicles import (
    HEAVYWEIGHT_BELOW_HEAVY_GOODS,
    NAMES_PEDESTRIANS_OR_CYCLES,
    pedestrians_or_cycles_named,
)
from toolkit.transforms.copies import drop_copies
from toolkit.transforms.geometry import to_geojson
from toolkit.transforms.local_time import (
    ISO_WITH_OFFSET,
    PARIS,
    end_of_local_day,
    start_of_local_day,
)
from toolkit.transforms.pedestrian_area import add_pedestrian_area_speed
from toolkit.transforms.perimeter import Perimeter, extends_outside, refused
from toolkit.transforms.time_slots import to_iso_slots
from toolkit.transforms.titles import OTHER_CATEGORY_TEXT_MAX_LENGTH, truncate
from toolkit.transforms.vehicle_types import HEAVY_GOODS_VEHICLE

URL = "https://public.sig.rennesmetropole.fr/geoserver/ows"
LAYER = "trp_rout:arretes_circulation"
IDENTIFIER_PREFIX = "RM-AC-"
PERIMETER = ("epci", "243500139")
# Checks the axis order only: Ille-et-Vilaine, generously.
LON_LAT_BBOX = (-2.6, 47.5, -1.0, 48.8)

PERMANENT = "Arrêté permanent"
TEMPORARY = "Arrêté temporaire"
SUBJECTS = {
    "Travaux": PostApiRegulationsAddBodySubject.ROADMAINTENANCE.value,
    "Evenements": PostApiRegulationsAddBodySubject.EVENT.value,
}

NO_ENTRY = MeasureTypeEnum.NOENTRY.value
ONE_WAY = MeasureTypeEnum.ONEWAY.value
SPEED_LIMITATION = MeasureTypeEnum.SPEEDLIMITATION.value
SPEED_LIMIT = "Limitation de vitesse"
PEDESTRIAN_AREA = "Aire piétonne"
ONE_WAY_LABEL = "Sens interdit (ou sens unique)"
# DiaLog has no narrowed lane, but the speed `limite_vitesse` sets on it is a speed limit
# (37 rows on 2026-12-13, 30 km/h mostly).
SPEED_ONLY = (
    "Rétrécissement temporaire de largeur de voie",
    "Rétrécissement de largeur de voie",
    "Chaussée à voie centrale banalisée",
)
# A category or a gauge: `vehicule_concerne` names it, or `THRESHOLD_MISSING` drops it.
VEHICLE_LIMITS = ("Limitation catégorielle", "Limitation dimensionnelle")
MEASURES: dict[str, tuple[str, int | None]] = {
    "Circulation interdite": (NO_ENTRY, None),
    "Interruption de circulation événements": (NO_ENTRY, None),
    "Circulation alternée": (MeasureTypeEnum.ALTERNATEROAD.value, None),
    "Interdiction de stationnement": (MeasureTypeEnum.PARKINGPROHIBITED.value, None),
    "Zone 30": (SPEED_LIMITATION, 30),
    # Code de la route, R. 110-2.
    "Zone de rencontre": (SPEED_LIMITATION, 20),
    SPEED_LIMIT: (SPEED_LIMITATION, None),
    PEDESTRIAN_AREA: (NO_ENTRY, None),
    **{label: (NO_ENTRY, None) for label in VEHICLE_LIMITS},
}

# Kept as the producer names it, both held the way the line is drawn: checked against
# OpenStreetMap on 2026-11-30, 20 of 22 and 13 of 14 matched lines agree.
ONE_WAY_TYPES = {"sens unique": ONE_WAY, "sens interdit": NO_ENTRY}

# `localisation` describes the stretch; a direction, an exception or hours there change the
# measure, which DiaLog would publish whole.
NAMES_A_DIRECTION = r"(?i)\bsens\b"
NAMES_AN_EXCEPTION_OR_HOURS = r"(?i)\bsauf\b|\b\d{1,2} ?h\b|\bde \d{1,2}h"
# Only a cardinal way is read here: "dans le sens entrant" (15 speed limits on 2026-12-14) is
# drawn in up to 89 pieces, both-way stretches mixed in.
WAY_IN_LOCATION = (NO_ENTRY, ONE_WAY, SPEED_LIMITATION)
# Any way at all leaves these out: an alternation has no single way, and a parking ban written
# for one way (4 rows on 2026-12-14) names a side of the road we do not read.
NO_WAY_READ = (MeasureTypeEnum.ALTERNATEROAD.value, MeasureTypeEnum.PARKINGPROHIBITED.value)

MEASURE_VALUES = ("direction", "limite_vitesse", "vehicule_concerne", "jours_horaires")

# Published, but worth a look: a parking ban on one side of the road goes out on the whole
# stretch, and a speed or a lane in `localisation` may hold on part of it (10 rows of 8
# orders on 2026-12-14).
NAMES_A_SIDE_OR_A_SPEED = (
    r"(?i)\b(?:c[oô]té|rive|chaussée|voie)\s+(?:nord|sud|est|ouest|pair|impair)\b"
    r"|\d+\s*km\s*/\s*h"
)

ORDER_MISSING = Rule(
    code="ORDER_MISSING",
    label="ligne sans arrêté",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=pl.col("id_arrete").is_not_null(),
)

NATURE_UNKNOWN = Rule(
    code="NATURE_UNKNOWN",
    label="arrêté ni permanent ni temporaire, ou permanent avec une fin",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=pl.col("type").is_in([PERMANENT, TEMPORARY]).fill_null(False)
    & ((pl.col("type") == TEMPORARY) | pl.col("date_fin").is_null()),
)

# A date the layer serves in another format would date a permanent order when first written.
DATE_UNREAD = Rule(
    code="DATE_UNREAD",
    label="date de début ou de fin illisible",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=(pl.col("date_debut").is_null() | pl.col("_start").is_not_null())
    & (pl.col("date_fin").is_null() | pl.col("_end").is_not_null()),
)

# 2026-12-13: speeds of 50 and 70 on one stretch (2 orders), a "sens interdit" and a "sens
# unique" on one drawing (1): which one holds is not ours to guess.
SAME_STRETCH_CONTRADICTS = Rule(
    code="SAME_STRETCH_CONTRADICTS",
    label="même tronçon, même mesure, valeurs contradictoires",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=~pl.col("_contradicted"),
)

MEASURE_OUT_OF_MODEL = Rule(
    code="MEASURE_OUT_OF_MODEL",
    label="mesure hors des types DiaLog",
    nature=Nature.DIALOG_LIMIT,
    outcome=Outcome.DROP,
    valid=pl.col("measure_type_").is_not_null(),
)

LOCATION_TEXT_QUALIFIES = Rule(
    code="LOCATION_TEXT_QUALIFIES",
    label="sens, exception ou horaire écrit dans la localisation",
    nature=Nature.DIALOG_LIMIT,
    outcome=Outcome.DROP,
    valid=~(
        (
            pl.col("measure_type_").is_in([*WAY_IN_LOCATION, *NO_WAY_READ])
            & pl.when(pl.col("measure_type_").is_in(WAY_IN_LOCATION))
            .then(without_way(pl.col("localisation")))
            .otherwise(pl.col("localisation"))
            .str.replace_all(BOTH_WAYS, "")
            .str.contains(NAMES_A_DIRECTION)
        )
        | pl.col("localisation").str.contains(NAMES_AN_EXCEPTION_OR_HOURS)
    ).fill_null(False),
)

# An unreadable speed on a speed limit is `SPEED_MISSING`'s.
SPEED_TEXT_UNREAD = Rule(
    code="SPEED_TEXT_UNREAD",
    label="vitesse non lue, ou sur une mesure qui n'en porte pas",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=pl.col("limite_vitesse").is_null()
    | ((pl.col("mesure") == SPEED_LIMIT) & read_speed(pl.col("limite_vitesse")).is_null())
    | (
        (pl.col("measure_type_") == SPEED_LIMITATION)
        & (read_speed(pl.col("limite_vitesse")) == pl.col("measure_max_speed"))
    ).fill_null(False),
)

# Pedestrians and cycles have their own rule.
VEHICLES_UNREAD = Rule(
    code="VEHICLES_UNREAD",
    label="véhicules concernés non lus (autres que poids lourds)",
    nature=Nature.DIALOG_LIMIT,
    outcome=Outcome.DROP,
    valid=pl.col("vehicule_concerne").is_null()
    | pl.col("_vehicles").struct.field("read").fill_null(False)
    | pl.col("vehicule_concerne").str.contains(NAMES_PEDESTRIANS_OR_CYCLES),
)

HOURS_UNREAD = Rule(
    code="HOURS_UNREAD",
    label="jours ou horaires non lus",
    nature=Nature.DIALOG_LIMIT,
    outcome=Outcome.DROP,
    valid=pl.col("jours_horaires").is_null()
    | pl.col("_hours").struct.field("read").fill_null(False),
)

WAY_UNREAD = Rule(
    code="WAY_UNREAD",
    label="sens de circulation non lu, contraire au tracé ou au sens déclaré, ou sans objet",
    nature=Nature.DATA_DEFECT,
    outcome=Outcome.DROP,
    valid=pl.col("location_direction").is_not_null(),
)

# A line in several pieces has no first and last point to orient it.
ONE_WAY_MULTILINE = Rule(
    code="ONE_WAY_MULTILINE",
    label="restriction d'un seul sens sur un tracé en plusieurs morceaux",
    nature=Nature.DIALOG_LIMIT,
    outcome=Outcome.DROP,
    valid=(pl.col("location_direction") == DirectionEnum.BOTH.value).fill_null(True)
    | ~pl.col("location_geometry").str.contains('"MultiLineString"').fill_null(False),
)

LOCATION_TO_CHECK = Rule(
    code="LOCATION_TO_CHECK",
    label="côté de la voie ou vitesse écrits dans la localisation",
    nature=Nature.SUSPICIOUS,
    outcome=Outcome.FLAG,
    valid=~pl.col("localisation").str.contains(NAMES_A_SIDE_OR_A_SPEED).fill_null(False),
)

ROW_RULES = (
    ORDER_MISSING,
    NATURE_UNKNOWN,
    DATE_UNREAD,
    MEASURE_OUT_OF_MODEL,
    SAME_STRETCH_CONTRADICTS,
    SPEED_MISSING,
    SPEED_TEXT_UNREAD,
    pedestrians_or_cycles_named(pl.col("vehicule_concerne")),
    VEHICLES_UNREAD,
    HEAVYWEIGHT_BELOW_HEAVY_GOODS,
    HOURS_UNREAD,
    LOCATION_TEXT_QUALIFIES,
    GEOMETRY_MISSING,
    WAY_UNREAD,
    ONE_WAY_MULTILINE,
    OUTSIDE_PERIMETER,
    extends_outside_perimeter(pl.col("_extends_outside")),
)


class DataSourceIntegration(BaseDataSourceIntegration):
    raw_data_schema = RennesArretesCirculationRawDataSchema
    name = "arretes_circulation"
    identifier_prefix = IDENTIFIER_PREFIX
    disabled_rules = {"ONE_DIRECTION": "one-way rows held the way they are drawn (ONE_WAY_TYPES)"}

    group_locations_by_measure = True

    perimeter: Perimeter | None = None

    def fetch_raw_data(self) -> pl.DataFrame:
        self.perimeter = Perimeter.fetch(*PERIMETER)
        return fetch_layer()

    def preprocess_raw_data(self, raw_data: pl.DataFrame) -> pl.DataFrame:
        # A column all null, or read from CSV, is not typed as the layer types it.
        text = [
            "code_insee",
            "date_debut",
            "date_fin",
            "direction",
            "jours_horaires",
            "limite_vitesse",
            "vehicule_concerne",
            "geometry",
        ]
        return raw_data.with_columns(pl.col(text).cast(pl.String))

    def compute_clean_data(self, raw_data: pl.DataFrame) -> pl.DataFrame:
        if self.perimeter is None:
            self.perimeter = Perimeter.fetch(*PERIMETER)
        return (
            # The same stretch twice under one measure of one order adds nothing
            # (37 rows on 2026-11-29).
            drop_copies(
                raw_data.sort("id_arrete", "id_ligne", nulls_last=True),
                ["id_arrete", "mesure", "geometry", *MEASURE_VALUES],
            )
            .pipe(self.count_dataset_restrictions)
            .pipe(compute_measure_fields)
            .pipe(compute_vehicle_fields)
            .pipe(compute_period_fields)
            .pipe(compute_location_fields)
            .pipe(flag_perimeter, self.perimeter)
            .pipe(compute_regulation_fields)
            .pipe(count_unread_texts, self.unread_texts)
            .pipe(self.apply_rules, *ROW_RULES)
            .pipe(self.count_retained_restrictions)
            .pipe(self.flag, LOCATION_TO_CHECK)
            # On the rows published: an order's title names what goes out.
            .with_columns(regulation_title(), measure_group_key())
            .pipe(
                add_pedestrian_area_speed,
                is_ban=pl.col("mesure") == PEDESTRIAN_AREA,
                twin_group_key=pl.lit(f"{PEDESTRIAN_AREA} 5 km/h"),
            )
        )

    def flag(self, df: pl.DataFrame, rule: Rule) -> pl.DataFrame:
        """Counted on the rows that go out only."""
        self.rule_fails(df, [rule], among=pl.Series([True] * df.height))
        return df


def fetch_layer() -> pl.DataFrame:
    """The whole layer, in one call; fewer features than the server counts fails the run."""
    params = {
        "SERVICE": "WFS",
        "VERSION": "2.0.0",
        "REQUEST": "GetFeature",
        "typeNames": LAYER,
        "outputFormat": "application/json",
        "SRSNAME": "EPSG:4326",
    }
    logger.info(f"Downloading WFS layer {LAYER} from {URL}")
    payload = external_query.get(URL, params=params).json()
    features = payload.get("features", [])
    matched = payload.get("numberMatched")
    # A server cap would read as orders gone, and close them.
    if isinstance(matched, int) and len(features) < matched:
        raise ValueError(f"WFS layer {LAYER}: {len(features)} features of {matched}")
    logger.info(f"WFS layer {LAYER}: {len(features)} feature(s)")
    df = features_to_dataframe(features)
    assert_lon_lat_bbox(df, LON_LAT_BBOX)
    return df


def compute_measure_fields(df: pl.DataFrame) -> pl.DataFrame:
    written_speed = read_speed(pl.col("limite_vitesse"))
    speed_only = pl.col("mesure").is_in(SPEED_ONLY)
    df = df.with_columns(
        measure_type_=pl.when(pl.col("mesure") == ONE_WAY_LABEL)
        # An unknown `direction` stays a one-way row, left out as such (`WAY_UNREAD`).
        .then(pl.col("direction").replace_strict(ONE_WAY_TYPES, default=ONE_WAY))
        .when(speed_only)
        .then(pl.when(written_speed.is_not_null()).then(pl.lit(SPEED_LIMITATION)))
        .otherwise(
            pl.col("mesure").replace_strict(
                {label: kind for label, (kind, _) in MEASURES.items()},
                default=None,
                return_dtype=pl.String,
            )
        ),
        measure_max_speed=pl.when((pl.col("mesure") == SPEED_LIMIT) | speed_only)
        .then(written_speed)
        .otherwise(
            pl.col("mesure").replace_strict(
                {label: speed for label, (_, speed) in MEASURES.items()},
                default=None,
                return_dtype=pl.Int64,
            )
        ),
    )
    unmapped = df.filter(pl.col("measure_type_").is_null())
    if unmapped.height:
        counts = unmapped["mesure"].value_counts(sort=True).iter_rows()
        logger.info(
            f"{unmapped.height} rows outside DiaLog's types: "
            + ", ".join(f"{label} ({n})" for label, n in counts)
        )
    # A narrowing without its speed does not contradict the same narrowing with one.
    values = pl.when(pl.col("measure_type_").is_not_null()).then(pl.struct(*MEASURE_VALUES))
    return df.with_columns(
        _contradicted=values.drop_nulls().n_unique().over("id_arrete", "mesure", "geometry") > 1
    )


def compute_vehicle_fields(df: pl.DataFrame) -> pl.DataFrame:
    """Every vehicle unless `vehicule_concerne` names heavy goods vehicles; a pedestrian
    area lets local access in."""
    df = df.with_columns(
        _vehicles=pl.col("vehicule_concerne").map_elements(read_vehicles, return_dtype=VEHICLES)
    )
    heavy_goods = pl.col("_vehicles").struct.field("heavy_goods").fill_null(False)
    return df.with_columns(
        # A text not read is `VEHICLES_UNREAD`'s, not a missing threshold.
        vehicle_all_vehicles=~heavy_goods
        & ~pl.col("mesure").is_in(VEHICLE_LIMITS).fill_null(False),
        vehicle_restricted_types=pl.when(heavy_goods)
        .then(pl.lit([HEAVY_GOODS_VEHICLE]))
        .otherwise(pl.lit(None, dtype=pl.List(pl.String))),
        vehicle_heavyweight_max_weight=pl.col("_vehicles").struct.field("weight"),
        vehicle_exempted_types=pl.when(pl.col("mesure") == PEDESTRIAN_AREA)
        .then(pl.lit([VehicleExemptedTypeEnum.DESSERTELOCALE.value]))
        .otherwise(pl.lit(None, dtype=pl.List(pl.String))),
        vehicle_other_exempted_type_text=pl.lit(None, dtype=pl.String),
        **{
            limit: pl.lit(None, dtype=pl.Float64)
            for limit in ("vehicle_max_height", "vehicle_max_width", "vehicle_max_length")
        },
    )


def compute_period_fields(df: pl.DataFrame) -> pl.DataFrame:
    """Days from 00:00 of the first to 23:59:59 of the last, Paris time, or at the clocks
    `jours_horaires` gives for the first and last days; daily slots from `jours_horaires`.
    An unreadable start is left null, dated when first written."""
    days = df.with_columns(
        _start=pl.col("date_debut").str.strip_suffix("Z").str.to_date("%Y-%m-%d", strict=False),
        _end=pl.col("date_fin").str.strip_suffix("Z").str.to_date("%Y-%m-%d", strict=False),
        _hours=pl.col("jours_horaires").map_elements(read_hours, return_dtype=HOURS),
    )
    temporary = pl.col("type") == TEMPORARY
    opens = pl.col("_hours").struct.field("opens")
    closes = pl.col("_hours").struct.field("closes")
    return days.with_columns(
        period_start_date=pl.when(opens.is_not_null())
        .then(_at_clock("_start", opens))
        .otherwise(start_of_local_day(days, "_start")),
        period_end_date=pl.when(temporary).then(
            pl.when(closes.is_not_null())
            .then(_at_clock("_end", closes))
            .otherwise(end_of_local_day(days, "_end"))
        ),
        period_recurrence_type=pl.lit(PeriodRecurrenceTypeEnum.EVERYDAY.value),
        period_is_permanent=~temporary.fill_null(False),
        period_time_slots=pl.struct("_start", "_hours").map_elements(
            _time_slots,
            return_dtype=pl.List(pl.Struct({"start_time": pl.String, "end_time": pl.String})),
        ),
    )


def _at_clock(day: str, clock: pl.Expr) -> pl.Expr:
    return (
        pl.col(day)
        .cast(pl.Datetime("us"))
        .add(pl.duration(hours=clock.str.slice(0, 2).cast(pl.Int64)))
        .add(pl.duration(minutes=clock.str.slice(3, 2).cast(pl.Int64)))
        .dt.replace_time_zone(PARIS, ambiguous="earliest", non_existent="null")
        .dt.strftime(ISO_WITH_OFFSET)
    )


def _time_slots(row: dict) -> list[dict[str, str]] | None:
    slots = (row["_hours"] or {}).get("slots")
    if not slots or row["_start"] is None:
        return None
    return to_iso_slots(row["_start"], slots)


def compute_location_fields(df: pl.DataFrame) -> pl.DataFrame:
    text = pl.col("localisation").str.replace_all(r"\s+", " ").str.strip_chars()
    geojson = to_geojson(df["geometry"], "geojson")
    direction = compute_direction(df, line_headings(geojson))
    return df.with_columns(
        location_road_type=pl.lit(RoadTypeEnum.RAWGEOJSON.value),
        location_geometry=single_pieces_as_lines(
            geojson, (direction != DirectionEnum.BOTH.value).fill_null(False)
        ),
        location_direction=direction,
        location_label=truncate(
            pl.concat_str([text, pl.col("nom_commune")], separator=" – ", ignore_nulls=True)
        ),
    )


# Within 45° of the way a text names.
SAME_WAY = 0.7


def compute_direction(df: pl.DataFrame, headings: list[tuple[float, float] | None]) -> pl.Series:
    """`BOTH`, or the way a restriction holds along the drawing: a "sens interdit" or "sens
    unique" the way it is drawn, a ban or speed limit the way its texts write it. Null when
    a written way cannot be read against the drawing or disagrees with a one-way row."""
    directions = []
    for row, heading in zip(
        df.select(
            "mesure",
            "measure_type_",
            "direction",
            "localisation",
            "vehicule_concerne",
            "jours_horaires",
        ).iter_rows(named=True),
        headings,
        strict=True,
    ):
        one_way = row["mesure"] == ONE_WAY_LABEL
        drawn = DirectionEnum.A_TO_B.value if row["direction"] in ONE_WAY_TYPES else None
        texts = [row["vehicule_concerne"], row["jours_horaires"]]
        if row["measure_type_"] in WAY_IN_LOCATION:
            texts.append(row["localisation"])
        written = [text for text in texts if text and CARDINAL_WAY.search(text)]
        if not written:
            directions.append(drawn if one_way else DirectionEnum.BOTH.value)
            continue
        # "autorisé" names the way traffic goes: on a ban, the way it does not hold.
        if row["measure_type_"] in NO_WAY_READ or (
            row["measure_type_"] != ONE_WAY and any(_allowed(text) for text in written)
        ):
            directions.append(None)
            continue
        ways = {read_way(text) for text in written}
        way = ways.pop() if len(ways) == 1 else None
        along = _along(way, heading)
        if one_way and along != drawn:
            along = None
        directions.append(along)
    return pl.Series("location_direction", directions, dtype=pl.String)


def _allowed(text: str) -> bool:
    return any("autoris" in way.group(0).lower() for way in CARDINAL_WAY.finditer(text))


def _along(way: tuple[float, float] | None, heading: tuple[float, float] | None) -> str | None:
    if way is None or heading is None:
        return None
    cos = way[0] * heading[0] + way[1] * heading[1]
    if cos >= SAME_WAY:
        return DirectionEnum.A_TO_B.value
    if cos <= -SAME_WAY:
        return DirectionEnum.B_TO_A.value
    return None


def line_headings(geojson: pl.Series) -> list[tuple[float, float] | None]:
    """From the first point drawn to the last, as a unit east and north vector (longitude
    scaled to the latitude)."""
    headings = []
    for geometry in shapely.from_geojson(geojson.to_numpy(), on_invalid="ignore"):
        if geometry is None or geometry.is_empty:
            headings.append(None)
            continue
        points = shapely.get_coordinates(geometry)
        (x0, y0), (x1, y1) = points[0], points[-1]
        east, north = (x1 - x0) * math.cos(math.radians((y0 + y1) / 2)), y1 - y0
        length = math.hypot(east, north)
        headings.append((east / length, north / length) if length else None)
    return headings


def single_pieces_as_lines(geojson: pl.Series, where: pl.Series) -> pl.Series:
    """Every geometry of the layer is a MultiLineString: one in a single piece becomes its
    LineString where asked, so that a line held one way has a first and a last point."""
    geometries = shapely.from_geojson(geojson.to_numpy(), on_invalid="ignore")
    single = where.to_numpy() & (shapely.get_num_geometries(geometries) == 1)
    single &= shapely.get_type_id(geometries) == shapely.GeometryType.MULTILINESTRING
    if not single.any():
        return geojson
    lines = shapely.to_geojson(shapely.get_geometry(geometries[single], 0)).tolist()
    values = geojson.to_list()
    for i, line in zip(single.nonzero()[0], lines, strict=True):
        values[i] = line
    return pl.Series(geojson.name, values, dtype=pl.String)


def count_unread_texts(df: pl.DataFrame, unread: UnreadTexts) -> pl.DataFrame:
    """The texts of the rows DiaLog could take that a text not read leaves out."""
    speed_unread = pl.col("limite_vitesse").is_not_null() & (
        ~SPEED_TEXT_UNREAD.expression() | read_speed(pl.col("limite_vitesse")).is_null()
    )
    unread_by_column = {
        "limite_vitesse": speed_unread,
        "vehicule_concerne": ~VEHICLES_UNREAD.expression(),
        "jours_horaires": ~HOURS_UNREAD.expression(),
        "localisation": ~LOCATION_TEXT_QUALIFIES.expression(),
    }
    candidates = df.filter(pl.col("measure_type_").is_not_null())
    for column, not_read in unread_by_column.items():
        unread.count(column, candidates.filter(not_read)[column])
    return df


def flag_perimeter(df: pl.DataFrame, perimeter: Perimeter) -> pl.DataFrame:
    geometry = df["location_geometry"]
    outside = refused(geometry, perimeter)
    return df.with_columns(
        _outside_perimeter=outside,
        _extends_outside=extends_outside(geometry, perimeter) & ~outside,
    )


def compute_regulation_fields(df: pl.DataFrame) -> pl.DataFrame:
    temporary = pl.col("type") == TEMPORARY
    return df.with_columns(
        regulation_identifier=pl.format(f"{IDENTIFIER_PREFIX}{{}}", pl.col("id_arrete")),
        regulation_category=pl.when(temporary)
        .then(pl.lit(PostApiRegulationsAddBodyCategory.TEMPORARYREGULATION.value))
        .when(pl.col("type") == PERMANENT)
        .then(pl.lit(PostApiRegulationsAddBodyCategory.PERMANENTREGULATION.value)),
        regulation_subject=pl.when(temporary)
        .then(
            pl.col("categorie").replace_strict(
                SUBJECTS,
                default=PostApiRegulationsAddBodySubject.OTHER.value,
                return_dtype=pl.String,
            )
        )
        .otherwise(pl.lit(PostApiRegulationsAddBodySubject.OTHER.value)),
        regulation_other_category_text=truncate(
            pl.col("categorie").fill_null("Circulation"), OTHER_CATEGORY_TEXT_MAX_LENGTH
        ),
    )


def measure_group_key() -> pl.Expr:
    """`Limitation de vitesse | 50`: a measure takes its values from its first row, so rows
    of one label that differ in speed, vehicles or hours are measures of their own."""
    slots = pl.col("period_time_slots").list.eval(
        pl.element().struct.field("start_time") + "/" + pl.element().struct.field("end_time")
    )
    return pl.concat_str(
        [
            pl.col("mesure"),
            # "Sens interdit (ou sens unique)" is either type.
            pl.col("measure_type_"),
            pl.col("measure_max_speed").cast(pl.String),
            pl.col("vehicle_heavyweight_max_weight").cast(pl.String),
            pl.col("period_start_date"),
            pl.col("period_end_date"),
            slots.list.join(" "),
        ],
        separator=" | ",
        ignore_nulls=True,
    ).alias("measure_group_key")


def regulation_title() -> pl.Expr:
    """`Travaux – Circulation interdite, Interdiction de stationnement – Rennes`."""
    order = "regulation_identifier"
    labels = pl.col("mesure").unique().sort().str.join(", ").over(order)
    communes = pl.col("nom_commune").drop_nulls().unique().sort().str.join(", ").over(order)
    return truncate(
        pl.concat_str([pl.col("categorie"), labels, communes], separator=" – ", ignore_nulls=True)
    ).alias("regulation_title")
