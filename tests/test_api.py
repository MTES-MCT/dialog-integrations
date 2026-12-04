"""The API wrapper turns each call into a boolean, whatever the client does."""

from types import SimpleNamespace

import pytest
from loguru import logger

from api.dia_log_client.errors import UnexpectedStatus
from api.dia_log_client.models import PostApiRegulationsAddBody
from dialog import calls as api_module
from dialog.calls import DialogApi
from dialog.failures import WriteFailure, split_failures


def regulation(identifier: str = "X-1") -> PostApiRegulationsAddBody:
    return PostApiRegulationsAddBody.from_dict(
        {"identifier": identifier, "status": "draft", "title": "t", "measures": []}
    )


def response(status_code: int, content: bytes = b"{}"):
    return SimpleNamespace(status_code=status_code, content=content, parsed=None)


@pytest.fixture
def api():
    return DialogApi(client=None)  # type: ignore[arg-type]


def test_add_is_true_only_on_201(api, monkeypatch):
    monkeypatch.setattr(api_module, "add_regulation", lambda client, body: response(201))
    assert api.add(regulation()) is True

    monkeypatch.setattr(api_module, "add_regulation", lambda client, body: response(400))
    assert api.add(regulation()) is False


def test_a_raising_call_is_false_not_an_exception(api, monkeypatch):
    def boom(client, body):
        raise RuntimeError("network")

    monkeypatch.setattr(api_module, "add_regulation", boom)
    assert api.add(regulation()) is False


def test_a_5xx_answer_is_checked_with_a_get(api, monkeypatch):
    # The router answers 504 after 60 s while the back end commits.
    monkeypatch.setattr(api_module, "add_regulation", lambda client, body: response(504))
    monkeypatch.setattr(api, "get", lambda identifier: {"identifier": identifier})
    assert api.add(regulation()) is True

    monkeypatch.setattr(api, "get", lambda identifier: None)
    assert api.add(regulation()) is False


def test_a_4xx_answer_is_a_refusal_without_a_get(api, monkeypatch):
    monkeypatch.setattr(api_module, "add_regulation", lambda client, body: response(400))

    def forbidden(identifier):
        raise AssertionError("a refusal must not be second-guessed")

    monkeypatch.setattr(api, "get", forbidden)
    assert api.add(regulation()) is False


def test_delete_is_true_only_on_204(api, monkeypatch):
    monkeypatch.setattr(api_module, "delete_regulation", lambda identifier, client: response(204))
    assert api.delete("X-1") is True

    monkeypatch.setattr(api_module, "delete_regulation", lambda identifier, client: response(404))
    assert api.delete("X-1") is False


def test_identifiers_raise_when_unreadable(api, monkeypatch):
    monkeypatch.setattr(api_module, "get_identifiers", lambda client: response(200))
    with pytest.raises(Exception, match="Failed to fetch identifiers"):
        api.identifiers()

    unauthorized = response(401, b'{"message":"Unauthorized"}')
    monkeypatch.setattr(api_module, "get_identifiers", lambda client: unauthorized)
    with pytest.raises(Exception, match=r"got status 401 - \{\"message\":\"Unauthorized\"\}"):
        api.identifiers()

    parsed = SimpleNamespace(identifiers=["X-1", "X-2"])
    monkeypatch.setattr(
        api_module, "get_identifiers", lambda client: SimpleNamespace(parsed=parsed)
    )
    assert api.identifiers() == ["X-1", "X-2"]


VIOLATIONS = (
    b'{"status": 422, "detail": "Validation failed", "violations": ['
    b'{"propertyPath": "vehicleSet.restrictedTypes", "title": "Gabarit manquant."}]}'
)


@pytest.mark.parametrize(
    ("status", "rejection"),
    [(422, True), (401, False), (429, False), (500, False), (None, False)],
)
def test_a_4xx_is_a_refusal_except_credentials_and_limits(status, rejection):
    assert WriteFailure(status).is_rejection is rejection


def test_every_failed_write_is_remembered_and_a_refusal_logs_the_api_answer(api, monkeypatch):
    def bad_gateway(identifier, client):
        raise UnexpectedStatus(502, b"<html>Bad gateway</html>")

    def timeout(client, body):
        raise TimeoutError("read timeout")

    monkeypatch.setattr(
        api_module, "add_regulation", lambda client, body: response(422, VIOLATIONS)
    )
    monkeypatch.setattr(api_module, "delete_regulation", bad_gateway)
    monkeypatch.setattr(api_module, "update_regulation", timeout)
    logged: list[tuple[str, str]] = []
    sink = logger.add(lambda m: logged.append((m.record["level"].name, m.record["message"])))
    try:
        api.add(regulation("X-1"))
        api.delete("X-2")
        api.update(regulation("X-3"))
    finally:
        logger.remove(sink)

    assert api.write_failures == {
        "X-1": WriteFailure(422),
        "X-2": WriteFailure(502),
        "X-3": WriteFailure(None),
    }
    assert ("WARNING", f"Failed to create: X-1 - got status 422 - {VIOLATIONS.decode()}") in logged


def test_failures_split_into_refusals_and_outages_by_cause():
    failures = {
        "a": WriteFailure(400),
        "b": WriteFailure(422),
        "c": WriteFailure(500),
        "d": WriteFailure(None),
    }

    rejections, outages = split_failures(["a", "b", "c", "d", "unrecorded"], failures)

    assert rejections == 2
    assert outages == {"HTTP 500": 1, "sans réponse": 1, "autre": 1}


def test_public_identifiers_read_every_page_of_a_municipality(api, monkeypatch):
    pages = {
        1: b'{"metadata": {"lastPage": 2}, "regulations": '
        b'[{"identifier": "Paris_1", "organization": {"name": "Paris (pr\\u00e9fecture)"}}]}',
        2: b'{"metadata": {"lastPage": 2}, "regulations": '
        b'[{"identifier": "2", "organization": {"name": "Paris"}}]}',
    }
    calls = []

    def fake(client, status, insee_code, page, page_size):
        calls.append((insee_code, page, status.value))
        return response(200, pages[page])

    monkeypatch.setattr(api_module, "get_public_regulations", fake)
    assert api.public_identifiers("75104") == [
        ("Paris_1", "Paris (préfecture)"),
        ("2", "Paris"),
    ]
    assert calls == [("75104", 1, "all"), ("75104", 2, "all")]


def test_public_identifiers_raise_on_an_unreadable_page(api, monkeypatch):
    monkeypatch.setattr(api_module, "get_public_regulations", lambda **kwargs: response(504))
    with pytest.raises(Exception, match="public export of 75104, page 1"):
        api.public_identifiers("75104")
