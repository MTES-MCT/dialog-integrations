"""Day-over-day totals: what the organization holds in DiaLog against what we produce.

Unstable identifiers fill DiaLog with old ones unseen in a single run (co_nantes on the
staging, 2026-09-29: 3 907 regulations for 793 produced). Each source's count is kept too:
an empty export would read as the whole corpus leaving the source.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path

from loguru import logger

from sync.snapshot import organization_dir

# No floor: chosen on 2026-09-29.
SHIFT_SHARE = 0.05
# Below this share of yesterday's count, a source is not trusted to say what left it
# until `--force-deletions` (chosen in October 2026).
VOLUME_DROP_SHARE = 0.7
# A source of a few regulations loses a third of them when works end: dp_sarthe
# chantiers_routiers went from 9 to 6 on 2026-11-14 (three expired sites) and froze.
SMALL_SOURCE = 30
SMALL_SOURCE_DROP_SHARE = 0.3


@dataclass(frozen=True)
class Totals:
    dialog_in_prefix: int
    produced: int
    sources: dict[str, int] = field(default_factory=dict)
    # Regulations not wholly in DiaLog (`sync.left_out`); None when never recorded.
    left_out: dict[str, dict[str, str]] | None = None


class TotalsStore:
    def __init__(
        self, organization: str, base_dir: Path | str | None = None, target: str | None = None
    ):
        self.path = organization_dir(organization, target, base_dir) / "totals.json"

    def load(self) -> Totals | None:
        """The previous run's totals, or None when there is no usable file."""
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
            sources = payload.get("sources") or {}
            left_out = payload.get("left_out")
            return Totals(
                dialog_in_prefix=int(payload["dialog_in_prefix"]),
                produced=int(payload["produced"]),
                sources={str(name): int(count) for name, count in sources.items()},
                left_out=(
                    {str(i): _entry(value) for i, value in left_out.items()}
                    if isinstance(left_out, dict)
                    else None
                ),
            )
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            logger.warning(f"Unreadable totals {self.path} ({e}), treated as missing")
            return None

    def save(self, totals: Totals) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(asdict(totals)), encoding="utf-8")


def total_shift(previous: Totals | None, current: Totals) -> dict | None:
    """Both totals, when DiaLog moved and what we produce does not explain it."""
    if previous is None:
        return None
    limit = SHIFT_SHARE * current.produced
    dialog_moved = current.dialog_in_prefix - previous.dialog_in_prefix
    unexplained = dialog_moved - (current.produced - previous.produced)
    if abs(dialog_moved) <= limit or abs(unexplained) <= limit:
        return None
    return {
        "dialog": [previous.dialog_in_prefix, current.dialog_in_prefix],
        "produced": [previous.produced, current.produced],
    }


def volume_drops(previous: Totals | None, produced: dict[str, int]) -> dict[str, list[int]]:
    """Sources under `VOLUME_DROP_SHARE` of their previous count, as [before, today];
    under `SMALL_SOURCE_DROP_SHARE` for a source of fewer than `SMALL_SOURCE` regulations.

    A source unknown yesterday has no baseline and is not judged.
    """
    if previous is None:
        return {}
    drops = {}
    for name, today in produced.items():
        before = previous.sources.get(name)
        if not before:
            continue
        share = SMALL_SOURCE_DROP_SHARE if before < SMALL_SOURCE else VOLUME_DROP_SHARE
        if today < share * before:
            drops[name] = [before, today]
    return drops


def _entry(value) -> dict[str, str]:
    """`{"since", "why"}`; a bare day, as an earlier run wrote it, has no reason."""
    if isinstance(value, dict):
        return {"since": str(value.get("since", "")), "why": str(value.get("why", ""))}
    return {"since": str(value), "why": ""}
