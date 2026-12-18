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
    # Identifier → {"since": the day it entered the set, "why": tonight's reason}, for tomorrow.
    entries: dict[str, dict[str, str]]
    new: dict[str, int] = field(default_factory=dict)
    new_identifiers: tuple[str, ...] = ()
    known: int = 0
    resolved: int = 0
    # No previous night to compare with: tonight becomes the reference.
    reference: bool = False


def follow(
    previous: Mapping[str, Mapping[str, str]] | None,
    tonight: Mapping[str, str],
    written_whole: Collection[str],
    still_pending: Collection[str],
    today: str,
) -> LeftOut:
    """Compare tonight's left out (identifier → why) with the previous night's.

    An expected reason is new when the regulation enters the set; a doubt, when the
    regulation did not have it the night before, even on a reference night: DiaLog going
    back on what it had taken is never expected.

    A regulation leaves the set only on proof: written whole tonight, or gone from a source
    that was read. One not tried tonight (a held batch, a frozen source, a regulation sent
    once and unchanged since) is in `still_pending` and stays, or it would come back as new.
    """
    before = previous or {}
    entries = {
        i: {"since": before.get(i, {}).get("since", today), "why": why}
        for i, why in tonight.items()
    }
    carried = {
        i: dict(entry)
        for i, entry in before.items()
        if i not in tonight and i not in written_whole and i in still_pending
    }

    def is_new(identifier: str, why: str) -> bool:
        if why in DOUBTS:
            return before.get(identifier, {}).get("why") != why
        return previous is not None and identifier not in before

    new_identifiers = tuple(sorted(i for i, why in tonight.items() if is_new(i, why)))
    resolved = sum(1 for i in before if i not in tonight and i not in carried)
    return LeftOut(
        entries=entries | carried,
        new=dict(Counter(tonight[i] for i in new_identifiers)),
        new_identifiers=new_identifiers,
        known=len(entries) + len(carried) - len(new_identifiers),
        resolved=resolved,
        reference=previous is None,
    )
