"""The side of the road a Sarthe restriction is signposted on, as a direction along its trace.

Both permanent layers end their linear reference with `côté : Droite`, `Gauche`, `Non` or
`Non latéralisé`. On the 32 speed-limit stretches drawn once per side, and on the one gauge
pair (D338, 2.60 m), the Droite line lies right of its twin, both drawn the same way
(2026-11-16 and 2026-11-29 feeds): it carries the traffic going from its first point to its
last. Lines drawn for one side only cannot be checked this way.
"""

import polars as pl

from api.dia_log_client.models import DirectionEnum

SIDE_PATTERN = r"côté\s*:\s*(\w+)"

# DiaLog orients a raw trace from its first point since 2026-11-23: a restriction
# signposted on one side is published that way.
ONE_DIRECTION_READ = {"ONE_DIRECTION": "direction read from the signposted side (side.direction)"}


def direction(linear_reference: pl.Expr) -> pl.Expr:
    """`A_TO_B` for Droite, `B_TO_A` for Gauche, `BOTH` for any other side or none."""
    side = linear_reference.str.extract(SIDE_PATTERN, 1)
    return (
        pl.when(side == "Droite")
        .then(pl.lit(DirectionEnum.A_TO_B.value))
        .when(side == "Gauche")
        .then(pl.lit(DirectionEnum.B_TO_A.value))
        .otherwise(pl.lit(DirectionEnum.BOTH.value))
    )
