from api.dia_log_client.models import PostApiRegulationsAddBodyStatus
from integrations.co_brest.permanent_lineaire.data_source_integration import DataSourceIntegration
from run.organization import BaseIntegration as BaseIntegration


class Integration(BaseIntegration):
    status = PostApiRegulationsAddBodyStatus.PUBLISHED

    identifier_prefix = "BR-"
    # Permanent regulations: deleted, not closed. Caps to tune on the first nightly reports.
    update_changed = True
    delete_missing = True
    max_updates_per_run = 50
    max_deletions_per_run = 50
    data_sources = [DataSourceIntegration]
