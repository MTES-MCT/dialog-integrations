from api.dia_log_client.models import PostApiRegulationsAddBodyStatus
from run.organization import BaseIntegration

from .chantiers_routiers.data_source_integration import DataSourceIntegration as ChantiersRoutiers
from .limitations_vitesse.data_source_integration import DataSourceIntegration as LimitationsVitesse
from .restrictions_gabarits.data_source_integration import (
    DataSourceIntegration as RestrictionGabarits,
)


class Integration(BaseIntegration):
    status = PostApiRegulationsAddBodyStatus.PUBLISHED

    identifier_prefix = "SA-"
    # Deleted rather than closed: two layers of three are permanent, and an organization
    # does one or the other. Caps to tune on the first nightly reports.
    update_changed = True
    delete_missing = True
    max_updates_per_run = 20
    max_deletions_per_run = 20

    data_sources = [LimitationsVitesse, RestrictionGabarits, ChantiersRoutiers]
