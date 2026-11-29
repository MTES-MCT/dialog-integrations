from api.dia_log_client.models import PostApiRegulationsAddBodyStatus
from run.organization import BaseIntegration

from .travaux_voirie.data_source_integration import (
    DataSourceIntegration as TravauxVoirie,
)


class Integration(BaseIntegration):
    status = PostApiRegulationsAddBodyStatus.PUBLISHED

    identifier_prefix = "ISSY-"
    # Work sites: closed when they leave the source, as Lyon. Caps to tune on the first
    # nightly reports.
    update_changed = True
    close_missing = True
    max_updates_per_run = 20
    max_closures_per_run = 20

    data_sources = [TravauxVoirie]
