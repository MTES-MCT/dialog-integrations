"""The regulations not wholly in DiaLog, from one night to the next: only entries are news."""

from sync.left_out import PARTIAL, REFUSED, REJECTED, LeftOut, follow

YESTERDAY, TODAY = "2026-12-17", "2026-12-18"


def test_a_first_night_is_the_reference_and_reports_nothing_new():
    followed = follow(None, {"a": REJECTED}, set(), set(), TODAY)

    assert followed == LeftOut(since={"a": TODAY}, known=1, reference=True)


def test_only_what_enters_is_new_and_what_stays_keeps_its_day():
    followed = follow(
        {"known": YESTERDAY},
        {"known": REJECTED, "b": REJECTED, "c": PARTIAL, "d": REFUSED},
        set(),
        set(),
        TODAY,
    )

    assert followed.new == {REJECTED: 1, PARTIAL: 1, REFUSED: 1}
    assert followed.new_identifiers == ("b", "c", "d")
    assert followed.since == {"known": YESTERDAY, "b": TODAY, "c": TODAY, "d": TODAY}
    assert (followed.known, followed.resolved) == (1, 0)


def test_one_leaves_only_on_proof_and_one_not_tried_stays():
    followed = follow(
        {"written": YESTERDAY, "gone": YESTERDAY, "held": YESTERDAY, "partial": YESTERDAY},
        {},
        written_whole={"written"},
        # Still produced but not sent tonight: a held batch, a regulation unchanged since.
        still_pending={"held", "partial", "written"},
        today=TODAY,
    )

    assert followed.since == {"held": YESTERDAY, "partial": YESTERDAY}
    assert (followed.new, followed.known, followed.resolved) == ({}, 2, 2)
