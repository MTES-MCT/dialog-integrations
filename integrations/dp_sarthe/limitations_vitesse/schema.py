import pandera.polars as pa


class SartheRawDataSchema(pa.DataFrameModel):
    """Raw Sarthe limitations de vitesse: only the columns we use, as text.

    `VITESSE` holds a few non-numeric values (`70 PL`), read and counted by the source;
    `longueur` stays as written, being part of the stretch's identifier.
    """

    VITESSE: str | None = pa.Field(nullable=True)
    loc_txt: str | None = pa.Field(nullable=True)
    longueur: str | None = pa.Field(nullable=True)
    geo_shape: str | None = pa.Field(nullable=True)

    class Config(pa.DataFrameModel.Config):
        strict = False  # Allow extra columns in raw data
        coerce = True  # Allow type coercion during validation
