"""End-to-end pipeline tests, API mocked, and the synchronization orchestration."""

import json
from types import SimpleNamespace

import polars as pl
import pytest

from run.organization import BaseIntegration


@pytest.mark.parametrize(
    "organization",
    [
        "co_brest",
    ],
)
def test_full_pipeline_integration(organization, monkeypatch):
    """The full pipeline on the frozen CSV fixtures (`tests/{org}/{source}.csv`)."""
    integration = BaseIntegration.from_organization(organization)

    for data_source_integration in integration.data_sources:

        def mock_fetch_raw_data(_, name=data_source_integration.name):
            return pl.read_csv(f"tests/{organization}/{name}.csv", separator=",")

        monkeypatch.setattr(data_source_integration, "fetch_raw_data", mock_fetch_raw_data)

    monkeypatch.setattr(integration, "_integrate_regulations_add", lambda regs: ([], []))
    monkeypatch.setattr(integration, "fetch_regulation_ids", lambda: [])

    integration.integrate_regulations()


# --- Synchronization: the operations, the guard rails and --dry-run ----------------

from canonical.source import BaseDataSourceIntegration  # noqa: E402
from sync.digest import compute_regulation_digest  # noqa: E402
from sync.plan import IdentifierOutsidePrefixError  # noqa: E402
from sync.snapshot import SnapshotStore  # noqa: E402
from tests.sync_fixtures import build_regulation, measure_rows  # noqa: E402

PREFIX = "MGL-CHP-"


class _RecordingApi:
    """Stands in for `DialogApi`: remembers every write, answers as configured."""

    def __init__(self, add_ok=True, update_ok=True, delete_ok=True, locations_left_out=None):
        self.posted: list[str] = []
        self.put: list[str] = []
        self.deleted: list[str] = []
        self.add_ok, self.update_ok, self.delete_ok = add_ok, update_ok, delete_ok
        self.locations_left_out: dict[str, int] = locations_left_out or {}
        self.rejected_locations: dict[str, list[dict]] = {}

    def _leave_out(self, identifier: str) -> None:
        if n := self.locations_left_out.get(identifier):
            self.rejected_locations[identifier] = [{"locationIndex": i} for i in range(n)]

    def add(self, regulation):
        self.posted.append(str(regulation.identifier))
        self._leave_out(str(regulation.identifier))
        return self.add_ok

    def update(self, regulation):
        self.put.append(str(regulation.identifier))
        self._leave_out(str(regulation.identifier))
        return self.update_ok

    def delete(self, identifier, *, missing_is_gone=False):
        self.deleted.append(str(identifier))
        return self.delete_ok

    def get(self, identifier) -> dict | None:
        return None

    def publish(self, identifier):
        return True


def _build_integration(monkeypatch, tmp_path, frame, remote, api=None, **attributes):
    monkeypatch.setenv("DIALOG_STATE_DIR", str(tmp_path))

    class _Source(BaseDataSourceIntegration):
        name = "fake"

        def fetch_raw_data(self):
            return frame

        def validate_raw_data(self, raw_data):
            return raw_data

        def compute_clean_data(self, raw_data):
            return raw_data

    class _Integration(BaseIntegration):
        data_sources = [_Source]
        # Most tests are about one mechanism, not the prefix rule: a test that wants a
        # prefix passes one.
        legacy_additive = "identifier_prefix" not in attributes

    for name, value in attributes.items():
        setattr(_Integration, name, value)

    settings = SimpleNamespace(organization="co_test", env="dev")
    integration = _Integration(settings, client=None)  # type: ignore[arg-type]
    integration.api = api or _RecordingApi()  # type: ignore[assignment]
    monkeypatch.setattr(integration, "fetch_regulation_ids", lambda: list(remote))
    return integration


def _snapshot(tmp_path) -> dict:
    return SnapshotStore("co_test", "fake", base_dir=tmp_path).load() or {}


def test_an_update_goes_through_put_and_never_delete_then_post(monkeypatch, tmp_path):
    # DELETE then POST loses the regulation when the POST fails.
    store = SnapshotStore("co_test", "fake", base_dir=tmp_path)
    store.save(
        {f"{PREFIX}a": compute_regulation_digest(build_regulation(f"{PREFIX}a", max_speed=50))}
    )
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a"], max_speed=30),
        [f"{PREFIX}a"],
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
    )
    outcome = integration.integrate_regulations()

    assert api.put == [f"{PREFIX}a"]
    assert api.posted == [] and api.deleted == []
    assert outcome.updated == 1


def test_a_deletion_is_bounded_by_the_prefix(monkeypatch, tmp_path):
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a"]),
        [f"{PREFIX}a", f"{PREFIX}gone", "LYON_2009RP05617"],
        api=api,
        identifier_prefix=PREFIX,
        delete_missing=True,
        update_changed=True,
    )
    outcome = integration.integrate_regulations()

    assert api.deleted == [f"{PREFIX}gone"]
    assert outcome.deleted == 1
    # The deleted regulation leaves the snapshot; the foreign one was never touched.
    assert set(_snapshot(tmp_path)) == {f"{PREFIX}a"}


def test_a_failed_identifier_fetch_stops_the_run(monkeypatch, tmp_path):
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch, tmp_path, measure_rows([f"{PREFIX}a"]), [], api=api, identifier_prefix=PREFIX
    )

    def boom():
        raise Exception("Failed to fetch identifiers")

    monkeypatch.setattr(integration, "fetch_regulation_ids", boom)

    # Falling back to "this organization holds nothing" would recreate the whole
    # corpus as duplicates.
    with pytest.raises(Exception, match="Failed to fetch identifiers"):
        integration.integrate_regulations()
    assert api.posted == []


def test_an_identifier_outside_the_prefix_stops_before_any_write(monkeypatch, tmp_path):
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a", "LYON_2009RP05617"]),
        [],
        api=api,
        identifier_prefix=PREFIX,
    )

    with pytest.raises(IdentifierOutsidePrefixError):
        integration.integrate_regulations()
    assert api.posted == []


def test_a_dry_run_writes_nothing_at_all(monkeypatch, tmp_path):
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a", f"{PREFIX}b"]),
        [f"{PREFIX}b", f"{PREFIX}gone"],
        api=api,
        identifier_prefix=PREFIX,
        delete_missing=True,
        update_changed=True,
    )

    outcome = integration.integrate_regulations(dry_run=True)

    assert (api.posted, api.put, api.deleted) == ([], [], [])
    assert not SnapshotStore("co_test", "fake", base_dir=tmp_path).exists()
    assert outcome.planned == {"create": 1, "update": 0, "delete": 1}
    assert outcome.created == outcome.updated == outcome.deleted == 0
    assert "Rapport de synchronisation" in outcome.report
    assert outcome.to_result()["dry_run"] is True


def test_the_snapshot_only_records_what_was_written(monkeypatch, tmp_path):
    # The API refuses everything: nothing may enter the snapshot, so the next run
    # tries again.
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a"]),
        [],
        api=_RecordingApi(add_ok=False),
        identifier_prefix=PREFIX,
        update_changed=True,
    )

    outcome = integration.integrate_regulations()

    assert outcome.created == 0
    assert outcome.errors == 1
    assert _snapshot(tmp_path) == {}


def test_a_held_update_keeps_its_previous_fingerprint(monkeypatch, tmp_path):
    old = {
        f"{PREFIX}{i}": compute_regulation_digest(build_regulation(f"{PREFIX}{i}", max_speed=50))
        for i in range(3)
    }
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(old)
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows(list(old), max_speed=30),
        list(old),
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
        max_updates_per_run=2,
    )
    outcome = integration.integrate_regulations()

    assert api.put == []
    assert outcome.held == {"update": 3}
    # Same fingerprints as yesterday: the batch is detected again, identically.
    assert _snapshot(tmp_path) == old


def test_the_json_result_carries_the_counters(monkeypatch, tmp_path):
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a"]),
        [f"{PREFIX}gone"],
        identifier_prefix=PREFIX,
        delete_missing=True,
        update_changed=True,
    )

    result = integration.integrate_regulations().to_result()

    assert result == {
        "success": True,
        "created": 1,
        "updated": 0,
        "deleted": 1,
        "integrated": {"regulations": 1, "measures": 1, "rows": 1},
        "datasets": [
            {
                "label": "temporaire",
                "sources": ["fake"],
                "regulations": 1,
                "measures": 1,
                "restrictions": 1,
                "retained": 1,
            }
        ],
        "state_saved": True,
    }
    assert json.loads(json.dumps(result)) == result


@pytest.mark.parametrize("missing_policy", ["delete_missing", "close_missing"])
def test_identifiers_restrict_the_run_to_those_regulations(monkeypatch, tmp_path, missing_policy):
    remote = [f"{PREFIX}a", f"{PREFIX}c"]
    snapshot = {i: compute_regulation_digest(build_regulation(i)) for i in remote}
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(snapshot)
    api = _RecordingApi()
    frame = measure_rows([f"{PREFIX}a", f"{PREFIX}b", f"{PREFIX}c"])
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        frame,
        remote,
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
        **{missing_policy: True},
    )

    outcome = integration.integrate_regulations(limit_to=[f"{PREFIX}b"])

    assert api.posted == [f"{PREFIX}b"]
    assert (api.put, api.deleted) == ([], [])
    assert outcome.planned == {"create": 1, "update": 0, "delete": 0}
    assert _snapshot(tmp_path) == snapshot


def test_the_update_flag_overrides_the_organization_setting(monkeypatch, tmp_path):
    """`--update-existing` rewrites all of DiaLog, snapshot or not; `--no-update-existing`
    rewrites nothing, even what changed."""
    regulations = [f"{PREFIX}a", f"{PREFIX}b"]
    everything = _RecordingApi()
    _build_integration(
        monkeypatch,
        tmp_path / "all",
        measure_rows(regulations),
        regulations,
        api=everything,
        identifier_prefix=PREFIX,
        update_changed=True,
    ).integrate_regulations(update_existing=True)

    SnapshotStore("co_test", "fake", base_dir=tmp_path / "none").save(
        {i: compute_regulation_digest(build_regulation(i, max_speed=50)) for i in regulations}
    )
    nothing = _RecordingApi()
    _build_integration(
        monkeypatch,
        tmp_path / "none",
        measure_rows(regulations, max_speed=30),
        regulations,
        api=nothing,
        identifier_prefix=PREFIX,
        update_changed=True,
    ).integrate_regulations(update_existing=False)

    assert sorted(everything.put) == regulations
    assert nothing.put == []


def test_a_pipeline_refusal_is_counted_apart_from_failures(monkeypatch, tmp_path):
    integration = _build_integration(
        monkeypatch, tmp_path, measure_rows([f"{PREFIX}a"]), [], identifier_prefix=PREFIX
    )
    monkeypatch.setattr(integration, "_create_regulation", lambda regulation: "refused")

    outcome = integration.integrate_regulations()

    assert (outcome.created, outcome.refused, outcome.errors) == (0, 1, 0)
    assert outcome.to_result()["refused"] == 1
    # Built, then refused: not in DiaLog, so not counted as integrated.
    assert outcome.to_result()["integrated"] == {"regulations": 0, "measures": 0, "rows": 1}
    # The dataset still stated one restriction and the pipeline retained it.
    assert outcome.to_result()["datasets"][0] == {
        "label": "temporaire",
        "sources": ["fake"],
        "regulations": 0,
        "measures": 0,
        "restrictions": 1,
        "retained": 1,
    }


# --- Closure: a regulation that left the source keeps its history --------------------

from datetime import datetime, timedelta  # noqa: E402
from zoneinfo import ZoneInfo  # noqa: E402

from tests.sync.test_closure import READ  # noqa: E402


def _read_of(identifier: str, end: str | None = None) -> dict:
    """A regulation as DiaLog returns it; by default still running, a month from today."""
    running = datetime.now(tz=ZoneInfo("UTC")) + timedelta(days=30)
    read = json.loads(json.dumps(READ))
    read["identifier"] = identifier
    read["measures"][0]["periods"][0]["endDateTime"] = end or running.isoformat()
    return read


class _ReadingApi(_RecordingApi):
    """The recording API plus GET, which the closure needs to rebuild the payload."""

    def __init__(self, reads: dict[str, dict], **kwargs):
        super().__init__(**kwargs)
        self.reads = reads
        self.read: list[str] = []
        self.put_bodies: list[dict] = []

    def get(self, identifier) -> dict | None:
        self.read.append(str(identifier))
        return self.reads.get(str(identifier))

    def update(self, regulation):
        self.put_bodies.append(regulation.to_dict())
        return super().update(regulation)


def _closing_org(monkeypatch, tmp_path, produced, remote, api, **attributes):
    return _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows(produced),
        remote,
        api=api,
        identifier_prefix=PREFIX,
        close_missing=True,
        update_changed=True,
        **attributes,
    )


def test_what_left_the_source_is_closed_through_put_never_deleted(monkeypatch, tmp_path):
    api = _ReadingApi({f"{PREFIX}gone": _read_of(f"{PREFIX}gone")})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}gone", "LYON_X"], api
    )

    outcome = integration.integrate_regulations()

    assert api.deleted == []
    assert api.read == [f"{PREFIX}gone"] and api.put == [f"{PREFIX}gone"]
    period = api.put_bodies[0]["measures"][0]["periods"][0]
    yesterday = datetime.now(tz=ZoneInfo("Europe/Paris")).date().toordinal() - 1
    assert datetime.fromisoformat(period["endDate"]).date().toordinal() == yesterday
    assert period["endDate"][11:] in ("23:59:59+02:00", "23:59:59+01:00")
    assert outcome.closed == 1 and outcome.deleted == 0 and outcome.errors == 0
    assert outcome.to_result()["closed"] == 1
    # The closed regulation stays in the snapshot, with its new end, so tomorrow
    # knows it ended without reading it again.
    snapshot = _snapshot(tmp_path)
    assert set(snapshot) == {f"{PREFIX}a", f"{PREFIX}gone"}
    assert snapshot[f"{PREFIX}gone"]["measures"][0]["periods"][0]["endDate"] == period["endDate"]


def test_a_regulation_that_ended_on_its_own_needs_no_write(monkeypatch, tmp_path):
    api = _ReadingApi({f"{PREFIX}done": _read_of(f"{PREFIX}done", "2026-09-01T21:59:00+00:00")})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}done"], api
    )

    outcome = integration.integrate_regulations()

    assert api.read == [f"{PREFIX}done"] and api.put == [] and api.deleted == []
    assert outcome.closed == 1 and outcome.errors == 0
    assert set(_snapshot(tmp_path)) == {f"{PREFIX}a", f"{PREFIX}done"}


def test_an_already_closed_regulation_is_skipped_the_next_day(monkeypatch, tmp_path):
    api = _ReadingApi({f"{PREFIX}gone": _read_of(f"{PREFIX}gone")})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}gone"], api
    )
    integration.integrate_regulations()
    assert api.put == [f"{PREFIX}gone"]

    outcome = integration.integrate_regulations()

    # Second day: nothing read, nothing written, still remembered.
    assert api.read == [f"{PREFIX}gone"] and api.put == [f"{PREFIX}gone"]
    assert outcome.closed == 0
    assert outcome.planned == {"create": 0, "update": 0, "delete": 0, "close": 0}
    assert f"{PREFIX}gone" in _snapshot(tmp_path)


def test_a_failed_closure_is_retried_tomorrow(monkeypatch, tmp_path):
    api = _ReadingApi({f"{PREFIX}gone": _read_of(f"{PREFIX}gone")}, update_ok=False)
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}gone"], api
    )

    outcome = integration.integrate_regulations()

    assert api.put == [f"{PREFIX}gone"] and api.deleted == []
    assert outcome.closed == 0 and outcome.errors == 1
    # Not in the snapshot: unknown tomorrow, so it is read and closed again.
    assert set(_snapshot(tmp_path)) == {f"{PREFIX}a"}


def test_a_reappearing_site_is_reopened_as_an_update(monkeypatch, tmp_path):
    api = _ReadingApi({f"{PREFIX}back": _read_of(f"{PREFIX}back")})
    gone = _closing_org(monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}back"], api)
    gone.integrate_regulations()
    assert api.put == [f"{PREFIX}back"]

    back = _closing_org(
        monkeypatch,
        tmp_path,
        [f"{PREFIX}a", f"{PREFIX}back"],
        [f"{PREFIX}a", f"{PREFIX}back"],
        api,
    )
    outcome = back.integrate_regulations()

    assert outcome.planned == {"create": 0, "update": 1, "delete": 0, "close": 0}
    assert api.put == [f"{PREFIX}back", f"{PREFIX}back"]


def test_a_dry_run_reports_closures_without_reading_anything(monkeypatch, tmp_path):
    api = _ReadingApi({})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}gone"], api
    )

    outcome = integration.integrate_regulations(dry_run=True)

    assert api.read == [] and api.put == []
    assert outcome.planned == {"create": 0, "update": 0, "delete": 0, "close": 1}
    assert "à clore : 1" in outcome.report
    assert f"  - {PREFIX}gone" in outcome.report


# --- Dating: an undated permanent period is dated when DiaLog is written --------

from tests.sync.test_dating import _read, _read_measure  # noqa: E402


def _undated_rows(identifiers) -> pl.DataFrame:
    """Permanent rows the source could not date, in the canonical model's column names."""
    return measure_rows(identifiers).with_columns(
        pl.lit(None, dtype=pl.String).alias("period_start_date"),
        pl.lit(None, dtype=pl.String).alias("period_end_date"),
        pl.lit(True).alias("period_is_permanent"),
        pl.lit("permanentRegulation").alias("regulation_category"),
    )


class _DatingApi(_ReadingApi):
    """The reading API plus the bodies of every POST."""

    def __init__(self, reads: dict[str, dict], **kwargs):
        super().__init__(reads, **kwargs)
        self.post_bodies: list[dict] = []

    def add(self, regulation):
        self.post_bodies.append(regulation.to_dict())
        return super().add(regulation)


def _today() -> str:
    return datetime.combine(
        datetime.now(tz=ZoneInfo("Europe/Paris")).date(),
        datetime.min.time(),
        ZoneInfo("Europe/Paris"),
    ).isoformat()


def test_a_created_regulation_starts_the_day_it_is_published(monkeypatch, tmp_path):
    api = _DatingApi({})
    integration = _build_integration(
        monkeypatch, tmp_path, _undated_rows([f"{PREFIX}a"]), [], api=api, identifier_prefix=PREFIX
    )

    integration.integrate_regulations()

    period = api.post_bodies[0]["measures"][0]["periods"][0]
    assert period["startDate"] == period["startTime"] == _today()
    assert api.read == []


def test_an_updated_regulation_keeps_the_date_dialog_holds(monkeypatch, tmp_path):
    api = _DatingApi({f"{PREFIX}a": _read(_read_measure(max_speed=50))})
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        _undated_rows([f"{PREFIX}a"]),
        [f"{PREFIX}a"],
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
    )
    # Yesterday's send, with the speed the source has since changed.
    old = {f"{PREFIX}a": compute_regulation_digest(build_regulation(f"{PREFIX}a", max_speed=50))}
    old[f"{PREFIX}a"]["measures"][0]["periods"][0]["startDate"] = None
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(old)

    outcome = integration.integrate_regulations()

    assert outcome.updated == 1 and api.read == [f"{PREFIX}a"]
    period = api.put_bodies[0]["measures"][0]["periods"][0]
    assert period["startDate"] == period["startTime"] == "2026-09-18T00:00:00+02:00"
    # The snapshot keeps the null: tomorrow's comparison never sees a date.
    assert _snapshot(tmp_path)[f"{PREFIX}a"]["measures"][0]["periods"][0]["startDate"] is None


def test_the_run_day_is_not_a_change(monkeypatch, tmp_path):
    api = _DatingApi({})
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        _undated_rows([f"{PREFIX}a"]),
        [],
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
    )
    integration.integrate_regulations()
    assert api.posted == [f"{PREFIX}a"]

    # The next run: same source, DiaLog now holds the regulation.
    monkeypatch.setattr(integration, "fetch_regulation_ids", lambda: [f"{PREFIX}a"])
    outcome = integration.integrate_regulations()

    assert outcome.planned == {"create": 0, "update": 0, "delete": 0}
    assert api.put == [] and api.read == []


def test_an_update_whose_dates_cannot_be_read_back_waits_for_tomorrow(monkeypatch, tmp_path):
    api = _DatingApi({})  # GET answers None: DiaLog could not be read.
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        _undated_rows([f"{PREFIX}a"]),
        [f"{PREFIX}a"],
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
    )
    old = {f"{PREFIX}a": compute_regulation_digest(build_regulation(f"{PREFIX}a", max_speed=50))}
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(old)

    outcome = integration.integrate_regulations()

    # Sending it would have restarted the regulation today.
    assert api.put == [] and outcome.updated == 0 and outcome.errors == 1
    # Previous fingerprint kept: detected again, identically, tomorrow.
    assert _snapshot(tmp_path) == old


def test_a_dated_regulation_is_updated_without_reading_anything(monkeypatch, tmp_path):
    api = _DatingApi({})
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a"], max_speed=30),
        [f"{PREFIX}a"],
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
    )
    old = {f"{PREFIX}a": compute_regulation_digest(build_regulation(f"{PREFIX}a", max_speed=50))}
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(old)

    outcome = integration.integrate_regulations()

    assert outcome.updated == 1 and api.put == [f"{PREFIX}a"] and api.read == []


# --- What could not be written, and the organization's total ------------------------

from dialog.failures import WriteFailure  # noqa: E402
from report.notifier import Notifier  # noqa: E402
from sync.totals import Totals, TotalsStore  # noqa: E402


class _RefusingApi(_RecordingApi):
    def __init__(self, refused: set[str], broken: set[str]):
        super().__init__()
        self.refused, self.broken = refused, broken
        self.write_failures: dict[str, WriteFailure] = {}

    def add(self, regulation):
        identifier = str(regulation.identifier)
        self.posted.append(identifier)
        if identifier in self.refused:
            self.write_failures[identifier] = WriteFailure(400)
            return False
        if identifier in self.broken:
            self.write_failures[identifier] = WriteFailure(502)
            return False
        return True


def test_a_refused_content_is_not_an_error_and_an_outage_is(monkeypatch, tmp_path):
    api = _RefusingApi(refused={f"{PREFIX}a", f"{PREFIX}b"}, broken={f"{PREFIX}c"})
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}a", f"{PREFIX}b", f"{PREFIX}c", f"{PREFIX}d"]),
        [],
        api=api,
        identifier_prefix=PREFIX,
    )

    TotalsStore("co_test", base_dir=tmp_path).save(Totals(1, 4, left_out={}))

    outcome = integration.integrate_regulations()

    assert outcome.created == 1
    assert Notifier.review_lines(outcome.to_result()) == [
        "1 écriture en panne (HTTP 502 : 1), à nouveau tenté demain"
    ]
    assert Notifier.news_lines(outcome.to_result()) == [
        "2 arrêtés refusés par DiaLog pour la première fois"
    ]
    # Refused again the next night, they are known.
    tomorrow = integration.integrate_regulations()
    assert Notifier.news_lines(tomorrow.to_result()) == []
    assert (tomorrow.rejections, tomorrow.left_out_known) == (2, 2)


def test_locations_left_out_of_written_and_closed_regulations_are_counted(monkeypatch, tmp_path):
    a, b, gone = f"{PREFIX}a", f"{PREFIX}b", f"{PREFIX}gone"
    api = _ReadingApi({gone: _read_of(gone)}, locations_left_out={a: 2, b: 1, gone: 1})
    integration = _closing_org(monkeypatch, tmp_path, [a, b, f"{PREFIX}c"], [gone], api)
    TotalsStore("co_test", base_dir=tmp_path).save(Totals(4, 3, left_out={}))

    outcome = integration.integrate_regulations()

    assert (outcome.created, outcome.closed, outcome.rejections) == (3, 1, 0)
    assert outcome.rejected_locations == 4
    assert Notifier.news_lines(outcome.to_result()) == [
        "2 arrêtés intégrés sans certaines de leurs emprises pour la première fois"
    ]
    # The closed one was wholly in DiaLog: losing locations there is a doubt.
    assert Notifier.review_lines(outcome.to_result()) == [
        "1 arrêté déjà dans DiaLog réécrit sans certaines de ses emprises"
    ]


class _RefusingUpdatesApi(_ReadingApi):
    """DiaLog refuses every PUT (422): a closure is one."""

    def __init__(self, reads):
        super().__init__(reads)
        self.write_failures: dict[str, WriteFailure] = {}

    def update(self, regulation):
        super().update(regulation)
        self.write_failures[str(regulation.identifier)] = WriteFailure(422)
        return False


def test_a_refused_closure_is_a_doubt_the_night_it_appears_only(monkeypatch, tmp_path):
    a, gone = f"{PREFIX}a", f"{PREFIX}gone"
    api = _RefusingUpdatesApi({gone: _read_of(gone)})
    integration = _closing_org(monkeypatch, tmp_path, [a], [a, gone], api)
    # Already followed, created without a location: a refused closure is still a doubt.
    partial = {gone: {"since": "2026-12-01", "why": "partial"}}
    TotalsStore("co_test", base_dir=tmp_path).save(Totals(2, 1, left_out=partial))

    first = integration.integrate_regulations()
    tomorrow = integration.integrate_regulations()

    assert Notifier.review_lines(first.to_result()) == [
        "1 clôture ou suppression refusée par DiaLog : cet arrêté reste en vigueur"
    ]
    assert api.put.count(gone) == 2
    assert Notifier.review_lines(tomorrow.to_result()) == []


def test_the_total_in_dialog_is_compared_with_the_previous_run(monkeypatch, tmp_path):
    store = TotalsStore("co_test", base_dir=tmp_path)
    store.save(Totals(dialog_in_prefix=4, produced=4))
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}new{i}" for i in range(4)]),
        [f"{PREFIX}old{i}" for i in range(4)] + ["OTHER-CHANNEL-1"],
        identifier_prefix=PREFIX,
    )

    outcome = integration.integrate_regulations()

    assert Notifier.review_lines(outcome.to_result()) == [
        "changement important du nombre total d'arrêtés de l'organisation dans DiaLog : "
        "4 → 8 (produits par la pipeline : 4 → 4)"
    ]
    assert store.load() == Totals(dialog_in_prefix=8, produced=4, sources={"fake": 4}, left_out={})

    limited = integration.integrate_regulations(limit_to=[f"{PREFIX}new0"])

    assert limited.total_shift is None
    assert store.load() == Totals(dialog_in_prefix=8, produced=4, sources={"fake": 4}, left_out={})


@pytest.mark.parametrize(
    "failure, deleted, held",
    [
        (WriteFailure(503), [], {"delete": 1}),
        (WriteFailure(400), [f"{PREFIX}gone"], {}),
    ],
    ids=["outage", "rejection"],
)
def test_what_left_the_source_waits_for_a_creation_lost_to_an_outage(
    monkeypatch, tmp_path, failure, deleted, held
):
    """The new regulation may replace the one that left; deleting it first loses both."""
    api = _RecordingApi(add_ok=False)
    api.write_failures = {f"{PREFIX}new": failure}  # type: ignore[attr-defined]
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        measure_rows([f"{PREFIX}new"]),
        [f"{PREFIX}gone"],
        api=api,
        identifier_prefix=PREFIX,
        delete_missing=True,
    )

    outcome = integration.integrate_regulations()

    assert api.deleted == deleted
    assert outcome.held == held


def test_a_regulation_that_cannot_be_built_is_left_as_dialog_has_it(monkeypatch, tmp_path):
    """A construction error is not the source removing the regulation."""
    kept, whole, part, new = (f"{PREFIX}{name}" for name in ("kept", "whole", "part", "new"))
    snapshot = {
        i: compute_regulation_digest(build_regulation(i, max_speed=50)) for i in (kept, whole, part)
    }
    SnapshotStore("co_test", "fake", base_dir=tmp_path).save(snapshot)
    frame = measure_rows([kept, whole, part, part, new, new])
    frame = frame.with_columns(
        location_road_type=pl.when(pl.int_range(pl.len()).is_in([1, 3, 5]))
        .then(pl.lit("lane"))
        .otherwise(pl.col("location_road_type"))
    )
    api = _RecordingApi()
    integration = _build_integration(
        monkeypatch,
        tmp_path,
        frame,
        list(snapshot),
        api=api,
        identifier_prefix=PREFIX,
        update_changed=True,
        delete_missing=True,
    )

    outcome = integration.integrate_regulations()

    assert (api.posted, api.put, api.deleted) == ([], [kept], [])
    assert (outcome.refused, outcome.errors) == (3, 0)
    assert {i: d == snapshot[i] for i, d in _snapshot(tmp_path).items()} == {
        kept: False,
        whole: True,
        part: True,
    }


def test_a_closure_that_cannot_be_rebuilt_does_not_stop_the_others(monkeypatch, tmp_path):
    """An unexpected read leaves that regulation open; the run and the other closures go on."""
    odd = _read_of(f"{PREFIX}odd")
    odd["measures"][0]["periods"][0]["recurrenceType"] = "fortnightly"
    api = _ReadingApi({f"{PREFIX}odd": odd, f"{PREFIX}gone": _read_of(f"{PREFIX}gone")})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}gone", f"{PREFIX}odd"], api
    )

    outcome = integration.integrate_regulations()

    assert api.put == [f"{PREFIX}gone"]
    assert (outcome.closed, outcome.errors) == (1, 1)


def test_a_closure_that_would_lose_a_threshold_deletes_the_regulation(monkeypatch, tmp_path):
    """The read carries a tonnage without its vehicle type: rather than left in force, or
    sent back as a ban on every vehicle, the regulation is deleted."""
    heavy = _read_of(f"{PREFIX}heavy")
    heavy["measures"][0]["vehicleSet"] = {
        "restrictedTypes": [],
        "maxCharacteristics": [{"name": "weight", "value": 3.5}],
    }
    api = _ReadingApi({f"{PREFIX}heavy": heavy})
    integration = _closing_org(
        monkeypatch, tmp_path, [f"{PREFIX}a"], [f"{PREFIX}a", f"{PREFIX}heavy"], api
    )

    outcome = integration.integrate_regulations()

    assert api.put == [] and api.deleted == [f"{PREFIX}heavy"]
    assert (outcome.closed, outcome.deleted, outcome.errors) == (0, 1, 0)
    assert set(_snapshot(tmp_path)) == {f"{PREFIX}a"}


def test_an_alert_raised_by_a_source_reaches_the_result(monkeypatch, tmp_path):
    integration = _build_integration(
        monkeypatch, tmp_path, measure_rows([f"{PREFIX}a"]), [], identifier_prefix=PREFIX
    )

    def compute_clean_data(self, raw_data):
        self.alerts.append("texte libre présent à de très nombreuses reprises")
        return raw_data

    monkeypatch.setattr(integration.data_sources[0], "compute_clean_data", compute_clean_data)

    result = integration.integrate_regulations().to_result()

    assert result["source_alerts"] == ["texte libre présent à de très nombreuses reprises"]


def test_a_text_not_read_reaches_the_report_then_the_team_past_its_thresholds(
    monkeypatch, tmp_path
):
    integration = _build_integration(
        monkeypatch, tmp_path, measure_rows([f"{PREFIX}a"]), [], identifier_prefix=PREFIX
    )

    def compute_clean_data(self, raw_data):
        self.unread_texts.count("CONDITION", ["sauf livraisons"] * 101)
        self.unread_texts.count("DESCR", [f"en épis sur {i} m" for i in range(11)])
        self.unread_texts.count("DESCR", ["une seule fois"] * 10)
        return raw_data

    monkeypatch.setattr(integration.data_sources[0], "compute_clean_data", compute_clean_data)

    outcome = integration.integrate_regulations()

    assert outcome.source_alerts == [
        "texte libre présent à de très nombreuses reprises (CONDITION : 1 modèle au-delà "
        "de 100) ; à prendre en compte dans le code"
    ]
    assert "texte non lu (CONDITION), 101 écartés : « sauf livraisons »" in outcome.report
    assert "texte non lu (DESCR), 11 écartés : « en épis sur 0 m »" in outcome.report
    assert "une seule fois" not in outcome.report
