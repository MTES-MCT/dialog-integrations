"""Tests for the digest and the snapshot store."""

import gzip
import json

from api.dia_log_client.models import DirectionEnum, SaveVehicleSetDTO
from sync.digest import compute_regulation_digest, fingerprint
from sync.snapshot import SnapshotStore, state_dir
from tests.sync_fixtures import build_regulation, geometry


def test_an_empty_time_slot_list_is_the_same_as_none_at_all():
    without = build_regulation("A-1")
    with_empty = build_regulation("A-1")
    with_empty.measures[0].periods[0].time_slots = []  # type: ignore[index]

    assert fingerprint(compute_regulation_digest(without)) == fingerprint(
        compute_regulation_digest(with_empty)
    )


def test_holidays_not_excluded_is_the_same_as_a_snapshot_without_the_field():
    # Snapshots written before our client took the field (spec of 2026-12-04) have no such
    # key; the client now sends it at its default on every period.
    old_snapshot = compute_regulation_digest(build_regulation("A-1"))
    for period in old_snapshot["measures"][0]["periods"]:
        period.pop("isPublicHolidaysExcluded", None)
    today = build_regulation("A-1")
    today.measures[0].periods[0].is_public_holidays_excluded = False  # type: ignore[index]

    assert fingerprint(old_snapshot) == fingerprint(compute_regulation_digest(today))


def test_holidays_excluded_changes_the_fingerprint():
    before = build_regulation("A-1")
    before.measures[0].periods[0].is_public_holidays_excluded = False  # type: ignore[index]
    after = build_regulation("A-1")
    after.measures[0].periods[0].is_public_holidays_excluded = True  # type: ignore[index]

    assert fingerprint(compute_regulation_digest(before)) != fingerprint(
        compute_regulation_digest(after)
    )


def test_a_changed_speed_changes_the_fingerprint():
    before = compute_regulation_digest(build_regulation("A-1", max_speed=50))
    after = compute_regulation_digest(build_regulation("A-1", max_speed=30))

    assert fingerprint(before) != fingerprint(after)


def test_a_changed_title_changes_the_fingerprint():
    before = compute_regulation_digest(build_regulation("A-1", title="Travaux"))
    after = compute_regulation_digest(build_regulation("A-1", title="Travaux (report)"))

    assert fingerprint(before) != fingerprint(after)


def test_the_identifier_is_not_part_of_the_digest():
    # The identifier is the key of the snapshot, not part of what changed.
    assert compute_regulation_digest(build_regulation("A-1")) == compute_regulation_digest(
        build_regulation("A-2")
    )


def test_a_moved_geometry_changes_the_fingerprint():
    before = compute_regulation_digest(build_regulation("A-1"))
    after = compute_regulation_digest(
        build_regulation("A-1", geometry_json=geometry([[-4.486, 48.39], [-4.480, 48.395]]))
    )

    assert fingerprint(before) != fingerprint(after)


def test_a_drawn_line_turned_one_way_changes_the_fingerprint_and_both_ways_does_not():
    """Both ways is the API default: lines already sent keep their digest."""

    def with_direction(direction):
        regulation = build_regulation("A-1")
        regulation.measures[0].locations[0].raw_geo_json.direction = direction  # type: ignore
        return fingerprint(compute_regulation_digest(regulation))

    unset = fingerprint(compute_regulation_digest(build_regulation("A-1")))
    assert with_direction(DirectionEnum.BOTH) == unset
    assert with_direction(DirectionEnum.B_TO_A) != unset


def test_a_changed_vehicle_set_changes_the_fingerprint():
    """A restriction added to an existing measure is an update to send."""
    before = build_regulation("A-1")
    after = build_regulation("A-1")
    after.measures[0].vehicle_set = SaveVehicleSetDTO.from_dict(  # type: ignore[index]
        {"allVehicles": False, "restrictedTypes": ["heavyGoodsVehicle"]}
    )

    assert fingerprint(compute_regulation_digest(before)) != fingerprint(
        compute_regulation_digest(after)
    )


def test_a_point_moved_inside_the_same_box_changes_the_fingerprint():
    """Same type, same point count, same bounding box: only the hash sees it."""
    line = geometry([[4.80, 45.70], [4.85, 45.75], [4.90, 45.80]])
    moved = geometry([[4.80, 45.70], [4.86, 45.74], [4.90, 45.80]])
    before = compute_regulation_digest(build_regulation("A-1", geometry_json=line))
    after = compute_regulation_digest(build_regulation("A-1", geometry_json=moved))

    assert fingerprint(before) != fingerprint(after)


def test_the_same_geometry_written_differently_is_not_a_change():
    # Key order and spacing come from the serializer, not from the data.
    reordered = json.dumps(
        {"coordinates": [[-4.486, 48.39], [-4.484, 48.392]], "type": "LineString"},
        indent=2,
    )
    before = compute_regulation_digest(build_regulation("A-1"))
    after = compute_regulation_digest(build_regulation("A-1", geometry_json=reordered))

    assert fingerprint(before) == fingerprint(after)


def test_the_geometry_is_reduced_to_type_points_bbox_and_hash():
    digest = compute_regulation_digest(build_regulation("A-1"))
    reduced = digest["measures"][0]["locations"][0]["rawGeoJSON"]["geometry"]

    assert reduced["type"] == "LineString"
    assert reduced["points"] == 2
    assert reduced["bbox"] == [-4.486, 48.39, -4.484, 48.392]
    assert "coordinates" not in reduced


def test_an_unparsable_geometry_still_hashes():
    digest = compute_regulation_digest(build_regulation("A-1", geometry_json="not json"))
    reduced = digest["measures"][0]["locations"][0]["rawGeoJSON"]["geometry"]

    assert set(reduced) == {"hash"}


def test_a_missing_snapshot_reads_as_none(tmp_path):
    store = SnapshotStore("co_test", "source", base_dir=tmp_path)

    assert not store.exists()
    assert store.load() is None


def test_a_snapshot_survives_a_round_trip(tmp_path):
    store = SnapshotStore("co_test", "source", base_dir=tmp_path)
    digests = {"A-1": compute_regulation_digest(build_regulation("A-1"))}

    store.save(digests)

    assert store.path == tmp_path / "co_test" / "source.json.gz"
    assert store.load() == digests


def test_a_corrupted_snapshot_reads_as_missing(tmp_path):
    store = SnapshotStore("co_test", "source", base_dir=tmp_path)
    store.path.parent.mkdir(parents=True)
    with gzip.open(store.path, "wt", encoding="utf-8") as handle:
        handle.write("{not json")

    # Guessing its content could cost a mass rewrite.
    assert store.load() is None


def test_the_state_directory_can_be_moved_with_an_environment_variable(monkeypatch, tmp_path):
    monkeypatch.setenv("DIALOG_STATE_DIR", str(tmp_path / "elsewhere"))

    assert state_dir() == tmp_path / "elsewhere"
    assert SnapshotStore("co_test", "source").path.parent == tmp_path / "elsewhere" / "co_test"


def test_a_snapshot_of_another_version_is_treated_as_missing(tmp_path):
    # Version 1 digested undated permanent periods with the run day: every such regulation
    # would look changed.
    store = SnapshotStore("co_test", "fake", base_dir=tmp_path)
    store.save({"A-1": compute_regulation_digest(build_regulation("A-1"))})
    with gzip.open(store.path, "rt", encoding="utf-8") as handle:
        payload = json.load(handle)
    payload["version"] = 1
    with gzip.open(store.path, "wt", encoding="utf-8") as handle:
        json.dump(payload, handle)

    assert store.load() is None
