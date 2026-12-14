"""Rennes Métropole. What the earlier additive sources `travaux_voirie` and
`circulation_interdite` created, without a prefix, stays untouched outside `RM-`."""

from api.dia_log_client.models import PostApiRegulationsAddBodyStatus
from run.organization import BaseIntegration

from .arretes_circulation.data_source_integration import (
    DataSourceIntegration as ArretesCirculation,
)


class Integration(BaseIntegration):
    status = PostApiRegulationsAddBodyStatus.PUBLISHED

    identifier_prefix = "RM-"

    # From 2026-12-07 to 2026-12-13 the layer lost 12 orders, gained 51 and changed 1
    # (33 closures from 2026-12-04 to 2026-12-07). A larger batch is held for review.
    update_changed = True
    close_missing = True
    max_updates_per_run = 20
    max_closures_per_run = 20

    data_sources = [ArretesCirculation]
