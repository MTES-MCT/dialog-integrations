"""What a run did, for the report, the CLI and Tchap."""

from __future__ import annotations

from dataclasses import dataclass, field

from dialog.failures import CREDENTIAL_CAUSES

# Why a source is frozen for the run: nothing under its prefix is closed or deleted.
FAILED = "failed"


PAUSED = "paused"


VOLUME = "volume"


@dataclass
class IntegrationOutcome:
    """What one `dialog integrate` run did, and what it plans to do."""

    organization: str
    dry_run: bool = False
    created: int = 0
    updated: int = 0
    deleted: int = 0
    # None for organizations that do not close what left their source.
    closed: int | None = None
    # Outages do not fail the run: only a non-zero exit of the command does.
    error_causes: dict[str, int] = field(default_factory=dict)
    rejections: int = 0
    # Locations DiaLog left out of the regulations it accepted, and in how many regulations.
    rejected_locations: int = 0
    regulations_with_rejected_locations: int = 0
    # Regulations the pipeline itself left out (a zone over parallel roads, a measure it
    # cannot build): not an API failure, retried every day.
    refused: int = 0
    # Regulations not wholly in DiaLog, compared with the previous night (`sync.left_out`):
    # only the new ones are news.
    left_out_new: dict[str, int] = field(default_factory=dict)
    left_out_known: int = 0
    left_out_resolved: int = 0
    left_out_reference: bool = False
    planned: dict[str, int] = field(default_factory=dict)
    held: dict[str, int] = field(default_factory=dict)
    # The cap of each batch held for being over it; the other held batches wait behind.
    held_caps: dict[str, int] = field(default_factory=dict)
    source: dict[str, int] = field(default_factory=dict)
    source_alerts: list[str] = field(default_factory=list)
    # Rows read from the sources; `regulations` and `measures` are those in DiaLog after
    # the run: produced, minus held, refused or failed creations.
    raw_rows: int | None = None
    # One entry per dataset ("permanent", "temporaire"), with its share retained.
    datasets: list[dict] = field(default_factory=list)
    regulations: int = 0
    measures: int = 0
    produced: int = 0
    total_shift: dict | None = None
    frozen_sources: dict[str, str] = field(default_factory=dict)
    volume_drops: dict[str, list[int]] = field(default_factory=dict)
    source_errors: dict[str, str] = field(default_factory=dict)
    # The CI keeps the state of a run that fails only when this is set.
    state_saved: bool = False
    report: str = ""

    @property
    def errors(self) -> int:
        return sum(self.error_causes.values())

    @property
    def failed_sources(self) -> list[str]:
        return [name for name, why in self.frozen_sources.items() if why == FAILED]

    @property
    def credentials_refused(self) -> bool:
        return any(cause in CREDENTIAL_CAUSES for cause in self.error_causes)

    def to_result(self) -> dict:
        """The JSON payload handed to the CI step and to the Tchap notifier."""
        result: dict = {
            # A failed source, or a refused key, fails its organization in Tchap.
            "success": not self.failed_sources and not self.credentials_refused,
            "created": self.created,
            "updated": self.updated,
            "deleted": self.deleted,
        }
        if self.closed is not None:
            result["closed"] = self.closed
        if self.dry_run:
            result["dry_run"] = True
            result["planned"] = self.planned
        if self.errors:
            result["errors"] = self.errors
            result["error_causes"] = self.error_causes
        if self.rejections:
            result["rejected"] = self.rejections
        if self.left_out_new or self.left_out_known or self.left_out_resolved:
            result["left_out"] = {
                "new": self.left_out_new,
                "known": self.left_out_known,
                "resolved": self.left_out_resolved,
            }
        # A first comparison that absorbed nothing has nothing to say.
        if self.left_out_reference and self.left_out_known:
            result["left_out_reference"] = True
        if self.rejected_locations:
            result["rejected_locations"] = {
                "locations": self.rejected_locations,
                "regulations": self.regulations_with_rejected_locations,
            }
        if self.total_shift:
            result["total_shift"] = self.total_shift
        if self.frozen_sources:
            result["frozen_sources"] = self.frozen_sources
        if self.volume_drops:
            result["volume_drops"] = self.volume_drops
        if self.refused:
            result["refused"] = self.refused
        if self.held:
            result["held"] = self.held
        if self.held_caps:
            result["held_caps"] = self.held_caps
        if self.source:
            result["source"] = self.source
        if self.source_alerts:
            result["source_alerts"] = self.source_alerts
        result["integrated"] = {"regulations": self.regulations, "measures": self.measures}
        if self.raw_rows is not None:
            result["integrated"]["rows"] = self.raw_rows
        if self.datasets:
            result["datasets"] = self.datasets
        if self.state_saved:
            result["state_saved"] = True
        return result
