"""Tests for the Issy-les-Moulineaux integration (travaux de voirie).

The fixture keeps the types the Opendatasoft API returns (multivalued measures, string
dates, lon/lat struct): regressions came from them.
"""

import importlib.util
import json
import sys

import polars as pl
import pytest

from api.dia_log_client.models import MeasureTypeEnum, PostApiRegulationsAddBodyStatus
from run.organization import BaseIntegration
from toolkit.transforms.titles import ELLIPSIS, TITLE_MAX_LENGTH

MODULE = "integrations.co_issy-les-moulineaux.travaux_voirie.data_source_integration"


def _load_module():
    """The package name holds a hyphen: a plain import is impossible."""
    spec = importlib.util.find_spec(MODULE)
    module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    sys.modules[spec.name] = module  # type: ignore[union-attr]
    spec.loader.exec_module(module)  # type: ignore[union-attr]
    return module


RAW_RECORDS = [
    # One arrete over two streets. Each street carries several measures: one publishable
    # (parking), one understood but reserved to segments, one with no equivalent.
    {
        "reference": "ACP/2026/001",
        "type_travaux": "Arrêté provisoire de restriction de la circulation",
        "mesure_titre": ["Limitation vitesse", "Stationnement gênant"],
        "mesures": [
            "Un rappel de la limitation de vitesse à 30 km/h devra être matérialisé.",
            "Un stationnement gênant sur toute la voie.",
        ],
        "rue_principal": "RUE ERNEST RENAN",
        "commune": "Issy-les-Moulineaux",
        "description": "travaux de réfection",
        "date_debut": "2026-04-27",
        "date_fin": "2026-10-02",
        "geolocalisation": {"lon": 2.249717, "lat": 48.81946},
        "url": None,
    },
    {
        "reference": "ACP/2026/001",
        "type_travaux": "Arrêté provisoire de restriction de la circulation",
        "mesure_titre": ["Barrage de voie", "Stationnement gênant", "Rétrecissement de chaussée"],
        "mesures": [
            "Un barrage de voie, de 09h00 à 16h30.",
            "Un stationnement gênant au droit du numéro 2.",
            "Un rétrécissement de la chaussée.",
        ],
        "rue_principal": "RUE SEVERINE",
        "commune": "Issy-les-Moulineaux",
        "description": "travaux de réfection",
        "date_debut": "2026-04-27",
        "date_fin": "2026-10-02",
        "geolocalisation": {"lon": 2.25, "lat": 48.82},
        "url": None,
    },
    {
        "reference": "ACP/2026/002",
        "type_travaux": "Arrêté provisoire de restriction de la circulation",
        "mesure_titre": ["Stationnement gênant"],
        "mesures": ["Un stationnement gênant."],
        "rue_principal": "BOULEVARD VOLTAIRE",
        "commune": "Issy-les-Moulineaux",
        "description": "travaux divers",
        "date_debut": "2026-05-01",
        "date_fin": "2026-05-10",
        "geolocalisation": {"lon": None, "lat": None},
        "url": None,
    },
    # Publishable but for its missing end date.
    {
        "reference": "ACP/2026/004",
        "type_travaux": "Arrêté provisoire de restriction de la circulation",
        "mesure_titre": ["Stationnement gênant"],
        "mesures": ["Un stationnement gênant jusqu'à nouvel ordre."],
        "rue_principal": "RUE DU GENERAL LECLERC",
        "commune": "Issy-les-Moulineaux",
        "description": "travaux sans terme",
        "date_debut": "2026-06-01",
        "date_fin": None,
        "geolocalisation": {"lon": 2.27, "lat": 48.84},
        "url": None,
    },
    {
        "reference": "ACP/2026/003",
        "type_travaux": "Arrêté provisoire de restriction de la circulation",
        "mesure_titre": None,
        "mesures": None,
        "rue_principal": "RUE MICHELET",
        "commune": "Issy-les-Moulineaux",
        "description": "travaux divers",
        "date_debut": "2026-05-01",
        "date_fin": "2026-05-10",
        "geolocalisation": {"lon": 2.26, "lat": 48.83},
        "url": None,
    },
]


@pytest.fixture
def clean_data():
    module = _load_module()
    data_source = module.DataSourceIntegration(None, None)
    data_source.fetch_raw_data = lambda: pl.DataFrame(RAW_RECORDS)
    return data_source.compute_data_regulations()


def test_une_ligne_par_mesure_publiable(clean_data):
    """Multivalued labels are exploded: one row per measure actually published."""
    assert clean_data.shape[0] == 2
    assert clean_data["measure_type_"].to_list() == [
        MeasureTypeEnum.PARKINGPROHIBITED.value,
        MeasureTypeEnum.PARKINGPROHIBITED.value,
    ]


def test_types_reserves_aux_troncons_ecartes(clean_data):
    """The source gives a point only: a speed limit or a closure needs a segment."""
    publies = set(clean_data["measure_type_"])
    assert MeasureTypeEnum.SPEEDLIMITATION.value not in publies
    assert MeasureTypeEnum.NOENTRY.value not in publies


def test_mesure_sans_date_de_fin_ecartee(clean_data):
    """A measure with no end would stay active forever: nothing closes it afterwards."""
    assert "ISSY-TV-ACP-2026-004" not in set(clean_data["regulation_identifier"])
    assert None not in set(clean_data["period_end_date"])


def test_measure_type_survit_au_modele_canonique(clean_data):
    """Guard: RegulationMeasure silently drops any column it does not declare."""
    assert "measure_type_" in clean_data.columns
    assert "measure_max_speed" in clean_data.columns


def test_aucune_vitesse_portee_par_une_mesure_de_stationnement(clean_data):
    """A speed read from the text must not follow a measure of another type."""
    assert clean_data["measure_max_speed"].to_list() == [None, None]


def test_geometrie_point_en_lon_lat(clean_data):
    ligne = clean_data.filter(pl.col("location_label") == "RUE ERNEST RENAN - Issy-les-Moulineaux")
    geometry = json.loads(ligne["location_geometry"][0])
    assert geometry["type"] == "Point"
    assert geometry["coordinates"] == [2.249717, 48.81946]


@pytest.mark.parametrize(
    "longueur, doit_etre_tronquee",
    [(20, False), (255, False), (256, True), (323, True)],
)
def test_titre_tronque_a_la_limite_de_l_api(longueur, doit_etre_tronquee):
    """The API caps `title` at 255 characters and the client does not check it."""
    module = _load_module()
    description = "a" * longueur

    titre = module.compute_regulation_fields(
        pl.DataFrame(
            {
                "reference": ["ACP/2026/009"],
                "description": [description],
                "type_travaux": ["Arrêté provisoire"],
                "url": [None],
            },
            schema_overrides={"url": pl.Utf8},
        )
    )["regulation_title"][0]

    assert len(titre) <= TITLE_MAX_LENGTH
    if doit_etre_tronquee:
        assert len(titre) == TITLE_MAX_LENGTH
        assert titre.endswith(ELLIPSIS)
    else:
        assert titre == description


def test_regroupement_en_un_arrete_multi_mesures(clean_data):
    class _Integration(BaseIntegration):
        def __init__(self):
            self.status = PostApiRegulationsAddBodyStatus.DRAFT

    regulations = _Integration().create_regulations(clean_data)

    assert len(regulations) == 1
    regulation = regulations[0]
    assert regulation.identifier == "ISSY-TV-ACP-2026-001"
    measures = list(regulation.measures or [])
    assert len(measures) == 2
    # Both streets of the arrete are kept, one per measure.
    labels = {
        measure.locations[0].raw_geo_json.label  # type: ignore[union-attr]
        for measure in measures
    }
    assert labels == {
        "RUE ERNEST RENAN - Issy-les-Moulineaux",
        "RUE SEVERINE - Issy-les-Moulineaux",
    }


def test_identifiant_sans_barre_sous_le_prefixe(clean_data):
    """A closure reads the regulation back by its identifier in the URL path: no "/"."""
    module = _load_module()
    identifiers = set(clean_data["regulation_identifier"])

    assert identifiers == {"ISSY-TV-ACP-2026-001"}
    for identifier in identifiers:
        assert identifier.startswith(module.IDENTIFIER_PREFIX)
        assert "/" not in identifier


def test_prefixe_de_source_sous_celui_de_l_organisation():
    """Closures are bounded to the organization prefix: the source must sit inside it."""
    module = _load_module()
    spec = importlib.util.find_spec("integrations.co_issy-les-moulineaux.integration")
    integration = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    spec.loader.exec_module(integration)  # type: ignore[union-attr]

    assert module.DataSourceIntegration.identifier_prefix.startswith(
        integration.Integration.identifier_prefix
    )
    assert not integration.Integration.legacy_additive
