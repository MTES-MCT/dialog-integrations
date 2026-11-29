"""Schema for Sarthe restriction gabarits CSV data: only the columns we use."""

import pandera.polars as pa


class SartheRestrictionGabaritsRawDataSchema(pa.DataFrameModel):
    objectid: int
    localisation_curviligne: str | None = pa.Field(nullable=True)
    nature: str | None = pa.Field(nullable=True)
    site: str | None = pa.Field(nullable=True)
    # As text: the source reads them, 0 or an unreadable value being no limit.
    tonnage: str | None = pa.Field(nullable=True)
    hauteur: str | None = pa.Field(nullable=True)
    largeur: str | None = pa.Field(nullable=True)
    geo_shape: str | None = pa.Field(nullable=True)

    class Config(pa.DataFrameModel.Config):
        strict = False  # Allow extra columns in raw data
        coerce = True  # Allow type coercion during validation
