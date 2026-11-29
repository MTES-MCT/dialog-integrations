import polars as pl
import pytest

from toolkit.transforms.identifiers import url_safe


@pytest.mark.parametrize(
    "reference, expected",
    [
        ("ACP/2026/714", "ACP-2026-714"),
        ("143/2025 Conques", "143-2025-Conques"),
        ("/A  B//", "A-B"),
        ("ABC-123", "ABC-123"),
        (None, None),
    ],
)
def test_url_safe_keeps_only_what_a_url_path_takes(reference, expected):
    df = pl.DataFrame({"reference": [reference]}, schema={"reference": pl.Utf8})

    assert df.select(url_safe(pl.col("reference"))).item() == expected
