"""The regulations not wholly in DiaLog, followed from one night to the next.

A refusal is stable: the same regulations are refused every night for the same reason. Only
what enters this set is news; what stays in it is known and goes unreported.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field

# Why a regulation is not wholly in DiaLog tonight. Expected: a creation refused by DiaLog,
# created without some of its locations, or left out by the pipeline itself.
REJECTED = "rejected"
PARTIAL = "partial"
REFUSED = "refused"
# A doubt, the night they appear: DiaLog changed its mind on what it had taken.
REJECTED_UPDATE = "rejected_update"  # its previous version stays
REJECTED_REMOVAL = "rejected_removal"  # a closure or deletion: it stays in force
PARTIAL_UPDATE = "partial_update"  # updated or closed without some of its locations
DOUBTS = (REJECTED_UPDATE, REJECTED_REMOVAL, PARTIAL_UPDATE)


@dataclass(frozen=True)
class LeftOut:
    # Identifier → the day it entered the set, kept for tomorrow.
    since: dict[str, str]
    new: dict[str, int] = field(default_factory=dict)
    new_identifiers: tuple[str, ...] = ()
    known: int = 0
    resolved: int = 0
    # No previous night to compare with: tonight becomes the reference.
    reference: bool = False


def follow(
    previous: Mapping[str, str] | None,
    tonight: Mapping[str, str],
    written_whole: Collection[str],
    still_pending: Collection[str],
    today: str,
) -> LeftOut:
    """Compare tonight's left out (identifier → why) with the previous night's.

    A regulation leaves the set only on proof: written whole tonight, or gone from a source
    that was read. One not tried tonight (a held batch, a frozen source, a regulation sent
    once and unchanged since) is in `still_pending` and stays, or it would come back as new.
    """
    if previous is None:
        return LeftOut(since=dict.fromkeys(tonight, today), known=len(tonight), reference=True)
    since = {identifier: previous.get(identifier, today) for identifier in tonight}
    carried = {
        identifier: day
        for identifier, day in previous.items()
        if identifier not in tonight
        and identifier not in written_whole
        and identifier in still_pending
    }
    new_identifiers = tuple(sorted(i for i in tonight if i not in previous))
    resolved = len(previous) - len(carried) - sum(1 for i in tonight if i in previous)
    return LeftOut(
        since=since | carried,
        new=dict(Counter(tonight[i] for i in new_identifiers)),
        new_identifiers=new_identifiers,
        known=len(since) + len(carried) - len(new_identifiers),
        resolved=resolved,
    )
