"""The regulations not wholly in DiaLog, from one night to the next: only entries are news."""

from sync.left_out import (
    PARTIAL,
    REFUSED,
    REJECTED,
    REJECTED_REMOVAL,
    REJECTED_UPDATE,
    LeftOut,
    follow,
)

YESTERDAY, TODAY = "2026-12-17", "2026-12-18"


def entry(why: str, since: str = YESTERDAY) -> dict[str, str]:
    return {"since": since, "why": why}


def test_a_reference_night_reports_no_expected_reason_but_every_doubt():
    followed = follow(None, {"a": REJECTED, "b": REJECTED_REMOVAL}, set(), set(), TODAY)

    assert followed == LeftOut(
        entries={"a": entry(REJECTED, TODAY), "b": entry(REJECTED_REMOVAL, TODAY)},
        new={REJECTED_REMOVAL: 1},
        new_identifiers=("b",),
        known=1,
        reference=True,
    )


def test_only_what_enters_is_new_and_what_stays_keeps_its_day():
    followed = follow(
        {"known": entry(REJECTED)},
        {"known": REJECTED, "b": REJECTED, "c": PARTIAL, "d": REFUSED},
        set(),
        set(),
        TODAY,
    )

    assert followed.new == {REJECTED: 1, PARTIAL: 1, REFUSED: 1}
    assert followed.new_identifiers == ("b", "c", "d")
    assert followed.entries["known"] == entry(REJECTED)
    assert (followed.known, followed.resolved) == (1, 0)


def test_a_doubt_on_a_regulation_already_followed_is_new_once():
    # Created without a location, then its closure refused: it stays in force.
    tonight = {"x": REJECTED_REMOVAL, "y": REJECTED_UPDATE}
    first = follow({"x": entry(PARTIAL), "y": entry(REJECTED_UPDATE)}, tonight, set(), set(), TODAY)
    again = follow(first.entries, tonight, set(), set(), TODAY)

    assert (first.new, first.entries["x"]) == ({REJECTED_REMOVAL: 1}, entry(REJECTED_REMOVAL))
    assert again.new == {}


def test_one_leaves_only_on_proof_and_one_not_tried_stays():
    previous = {i: entry(REJECTED) for i in ("written", "gone", "held", "partial")}
    followed = follow(
        previous,
        {},
        written_whole={"written"},
        # Still produced but not sent tonight: a held batch, a regulation unchanged since.
        still_pending={"held", "partial", "written"},
        today=TODAY,
    )

    assert set(followed.entries) == {"held", "partial"}
    assert (followed.new, followed.known, followed.resolved) == ({}, 2, 2)
