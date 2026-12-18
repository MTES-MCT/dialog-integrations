"""What a night leaves for the next one: the snapshot of what was sent, the volumes, and
the regulations not wholly in DiaLog."""

from datetime import datetime

from loguru import logger

from payloads.regulations import is_part_of
from run.freeze import frozen_prefixes
from run.sources import Production
from run.writes import Written
from sync import left_out
from sync.dating import PARIS
from sync.digest import Digest
from sync.outcome import IntegrationOutcome
from sync.plan import ReconciliationPlan
from sync.snapshot import SnapshotStore
from sync.totals import Totals, TotalsStore, total_shift


def load_snapshot(
    stores: dict[str, SnapshotStore],
    by_source: dict[str, dict[str, Digest]] | None = None,
) -> dict[str, Digest] | None:
    """Merge every source snapshot, or None when not a single one exists.

    `by_source`, when given, receives each source's own digests: a regulation that
    left its source is written back to the snapshot it came from.
    """
    merged: dict[str, Digest] = {}
    found = False
    for name, store in stores.items():
        loaded = store.load()
        if loaded is not None:
            found = True
            merged.update(loaded)
            if by_source is not None:
                by_source[name] = loaded
    return merged if found else None


def save_snapshots(
    production: Production,
    plan: ReconciliationPlan,
    snapshot: dict[str, Digest] | None,
    snapshot_by_source: dict[str, dict[str, Digest]],
    written: Written,
) -> None:
    # Closed, missing but still in DiaLog, or not built today: they stay in the snapshot
    # so tomorrow knows they ended, or retries what failed.
    carried: dict[str, Digest] = dict(written.closed_digests)
    previous = snapshot or {}
    remaining = {i for i in previous if is_part_of(i, production.unbuilt)}
    remaining |= set(plan.frozen)
    if plan.closures is not None:
        remaining |= set(plan.already_ended) | (
            set(plan.closures.identifiers) - set(written.closed_digests) - set(written.deleted)
        )
    carried.update({i: previous[i] for i in remaining if i in previous and i not in carried})
    write_snapshots(
        stores=production.stores,
        source_of=production.source_of,
        digests=production.digests,
        snapshot=snapshot,
        # Held or failed updates keep their previous fingerprint, so tomorrow
        # detects them again, identically.
        keep_previous=set(plan.updates.identifiers) - set(written.updated),
        # Nothing was written for these: leave them out so they are retried.
        skipped=set(plan.creations.identifiers) - set(written.created),
        carried=carried,
        snapshot_by_source=snapshot_by_source,
    )


def write_snapshots(
    *,
    stores: dict[str, SnapshotStore],
    source_of: dict[str, str],
    digests: dict[str, Digest],
    snapshot: dict[str, Digest] | None,
    keep_previous: set[str],
    skipped: set[str],
    carried: dict[str, Digest] | None = None,
    snapshot_by_source: dict[str, dict[str, Digest]] | None = None,
) -> None:
    """Record what is now in DiaLog, one snapshot per data source.

    A `carried` regulation goes back to the snapshot that held it, or to the first source.
    """
    previous = snapshot or {}
    carried = carried or {}
    by_source = snapshot_by_source or {}
    first = next(iter(stores), None)
    for name, store in stores.items():
        state: dict[str, Digest] = {}
        for identifier, owner in source_of.items():
            if owner != name or identifier in skipped:
                continue
            if identifier in keep_previous:
                if identifier in previous:
                    state[identifier] = previous[identifier]
                continue
            state[identifier] = digests[identifier]
        for identifier, digest in carried.items():
            if identifier in source_of:
                continue
            owners = [n for n, loaded in by_source.items() if identifier in loaded]
            if name == (owners[0] if owners else first):
                state[identifier] = digest
        store.save(state)


def save_totals(
    totals: TotalsStore,
    previous_totals: Totals | None,
    production: Production,
    plan: ReconciliationPlan,
    outcome: IntegrationOutcome,
    written: Written,
) -> None:
    # A frozen source keeps its previous count as the baseline: a collapse is
    # judged against the last volume that was trusted, until it is released.
    counts = dict(production.produced_by_source)
    for name in outcome.frozen_sources:
        before = previous_totals.sources.get(name) if previous_totals else None
        if before is not None:
            counts[name] = before
        else:
            counts.pop(name, None)
    frozen = tuple(frozen_prefixes(outcome.frozen_sources, production.prefix_of))
    followed = follow_left_out(previous_totals, production, plan, written, frozen)
    outcome.left_out_new = followed.new
    outcome.left_out_known = followed.known
    outcome.left_out_resolved = followed.resolved
    outcome.left_out_reference = followed.reference
    if followed.new_identifiers:
        logger.warning(
            f"{len(followed.new_identifiers)} regulations newly not wholly in DiaLog "
            f"{followed.new}: {list(followed.new_identifiers)[:20]}"
        )
    current = Totals(
        dialog_in_prefix=plan.remote_in_prefix + outcome.created - outcome.deleted,
        produced=len(production.regulations),
        sources=counts,
        left_out=followed.entries,
    )
    outcome.total_shift = total_shift(previous_totals, current)
    if outcome.total_shift:
        logger.warning(f"DiaLog total moved without production: {outcome.total_shift}")
    totals.save(current)


def follow_left_out(
    previous_totals: Totals | None,
    production: Production,
    plan: ReconciliationPlan,
    written: Written,
    frozen: tuple[str, ...] = (),
) -> left_out.LeftOut:
    tonight = dict.fromkeys(production.unbuilt, left_out.REFUSED) | written.left_out
    whole = {*written.created, *written.updated, *written.closed_digests, *written.deleted}
    whole -= set(tonight)
    previous = previous_totals.left_out if previous_totals else None
    # Still to write: produced, under a frozen source (read or not, in DiaLog or not),
    # unbuilt, or left the source but still in DiaLog.
    removals = {*plan.deletions.identifiers, *(plan.closures.identifiers if plan.closures else ())}
    pending = {
        i
        for i in previous or ()
        if i in production.digests
        or (frozen and i.startswith(frozen))
        or i in removals
        or is_part_of(i, production.unbuilt)
    }
    today = datetime.now(PARIS).date().isoformat()
    return left_out.follow(previous, tonight, whole, pending, today)
