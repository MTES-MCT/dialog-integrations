"""Identifiers DiaLog can take back in a URL path."""

import polars as pl


def url_safe(reference: pl.Expr) -> pl.Expr:
    """Reduce a producer reference ("143/2025 Conques") to what survives a URL path: the GET,
    DELETE and publish endpoints take the identifier there."""
    return reference.str.replace_all(r"[^A-Za-z0-9]+", "-").str.strip_chars("-")
