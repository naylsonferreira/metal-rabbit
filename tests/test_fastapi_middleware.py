import re

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from metal_rabbit import correlation
from metal_rabbit.fastapi import CorrelationIdMiddleware


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


@pytest.fixture
def client():
    app = FastAPI()
    app.add_middleware(CorrelationIdMiddleware)

    @app.get("/echo")
    async def echo():
        return {"correlation_id": correlation.get_correlation_id()}

    return TestClient(app)


def test_generates_an_id_and_returns_it_in_the_header(client):
    response = client.get("/echo")

    header = response.headers[correlation.CORRELATION_HEADER]
    assert re.fullmatch(r"[0-9a-f]{32}", header)
    assert response.json()["correlation_id"] == header


def test_honours_the_id_it_receives(client):
    response = client.get("/echo", headers={correlation.CORRELATION_HEADER: "from-outside"})

    assert response.json()["correlation_id"] == "from-outside"
    assert response.headers[correlation.CORRELATION_HEADER] == "from-outside"


def test_generates_a_new_id_when_the_header_is_blank(client):
    response = client.get("/echo", headers={correlation.CORRELATION_HEADER: "   "})

    assert re.fullmatch(r"[0-9a-f]{32}", response.json()["correlation_id"])


def test_replaces_an_id_that_does_not_look_like_one(client):
    hostile = "A" * 5000

    response = client.get("/echo", headers={correlation.CORRELATION_HEADER: hostile})

    assert re.fullmatch(r"[0-9a-f]{32}", response.json()["correlation_id"])
    assert response.headers[correlation.CORRELATION_HEADER] != hostile


def test_two_requests_do_not_share_an_id(client):
    first = client.get("/echo").json()["correlation_id"]
    second = client.get("/echo").json()["correlation_id"]

    assert first != second
