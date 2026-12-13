"""Schema of the Rennes Métropole WFS layer `trp_rout:arretes_circulation`."""

import pandera.polars as pa


class RennesArretesCirculationRawDataSchema(pa.DataFrameModel):
    id_ligne: int
    # Declared nillable by the layer: a row without its order is left out, not the run.
    id_arrete: int | None = pa.Field(nullable=True)
    code_insee: str | None = pa.Field(nullable=True)
    nom_commune: str | None = pa.Field(nullable=True)
    categorie: str | None = pa.Field(nullable=True)
    type: str | None = pa.Field(nullable=True)
    localisation: str | None = pa.Field(nullable=True)
    # `xsd:date` served as `2026-11-18Z`: a day, no time.
    date_debut: str | None = pa.Field(nullable=True)
    date_fin: str | None = pa.Field(nullable=True)
    mesure: str | None = pa.Field(nullable=True)
    direction: str | None = pa.Field(nullable=True)
    # Free text, published from 2026-12-07.
    jours_horaires: str | None = pa.Field(nullable=True)
    limite_vitesse: str | None = pa.Field(nullable=True)
    vehicule_concerne: str | None = pa.Field(nullable=True)
    geometry: str | None = pa.Field(nullable=True)
