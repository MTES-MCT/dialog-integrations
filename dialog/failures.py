"""Why a write failed, a refusal or an outage, and the causes counted."""

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from http import HTTPStatus

OUTAGE_4XX = frozenset(
    {
        HTTPStatus.UNAUTHORIZED,
        HTTPStatus.FORBIDDEN,
        HTTPStatus.PROXY_AUTHENTICATION_REQUIRED,
        HTTPStatus.REQUEST_TIMEOUT,
        HTTPStatus.TOO_MANY_REQUESTS,
    }
)


UNRECORDED_CAUSE = "autre"


# DiaLog refuses the organization's key: nothing can be written until it is replaced. Not
# 403, which the API also answers about one regulation ("ne peut pas être supprimé").
CREDENTIALS = frozenset({HTTPStatus.UNAUTHORIZED})
CREDENTIAL_CAUSES = frozenset(f"HTTP {status.value}" for status in CREDENTIALS)


@dataclass(frozen=True)
class WriteFailure:
    """Why a write failed. `status` is None when the call got no answer."""

    status: int | None

    @property
    def is_rejection(self) -> bool:
        return (
            self.status is not None and 400 <= self.status < 500 and self.status not in OUTAGE_4XX
        )

    @property
    def cause(self) -> str:
        return f"HTTP {self.status}" if self.status is not None else "sans réponse"


def split_failures(
    identifiers: Iterable[str], failures: Mapping[str, WriteFailure]
) -> tuple[list[str], dict[str, int]]:
    """Regulations that were not written: (those DiaLog refused, outages by cause).

    A refusal's motive is only in the log, which keeps the API's whole answer.
    """
    rejected: list[str] = []
    outages: Counter[str] = Counter()
    for identifier in identifiers:
        failure = failures.get(identifier)
        if failure is None:
            outages[UNRECORDED_CAUSE] += 1
        elif failure.is_rejection:
            rejected.append(identifier)
        else:
            outages[failure.cause] += 1
    return rejected, dict(outages.most_common())
