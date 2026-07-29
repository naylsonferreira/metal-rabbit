import re

import pytest

from metal_rabbit import correlation


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


def test_generates_a_hexadecimal_id():
    assert re.fullmatch(r"[0-9a-f]{32}", correlation.new_correlation_id())


def test_context_starts_without_an_id():
    assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID


def test_sets_the_given_value():
    correlation.set_correlation_id("abc123")

    assert correlation.get_correlation_id() == "abc123"


@pytest.mark.parametrize("value", [None, "", "   ", 42])
def test_generates_a_new_one_when_the_value_is_unusable(value):
    assigned = correlation.set_correlation_id(value)

    assert re.fullmatch(r"[0-9a-f]{32}", assigned)


def test_binds_from_the_payload_field():
    correlation.bind_from_payload({"request_id": "from-the-queue", "tenant_id": "t1"})

    assert correlation.get_correlation_id() == "from-the-queue"


@pytest.mark.parametrize("payload", [None, "text", [1, 2], {}])
def test_binds_a_new_one_when_the_payload_has_no_field(payload):
    assigned = correlation.bind_from_payload(payload)

    assert re.fullmatch(r"[0-9a-f]{32}", assigned)


def test_injects_the_current_id_into_the_payload():
    correlation.set_correlation_id("req-1")
    payload = {"tenant_id": "t1"}

    correlation.inject_into_payload(payload)

    assert payload["request_id"] == "req-1"


def test_does_not_overwrite_an_id_already_in_the_payload():
    correlation.set_correlation_id("req-1")
    payload = {"request_id": "already-there"}

    correlation.inject_into_payload(payload)

    assert payload["request_id"] == "already-there"


def test_injects_a_fresh_id_when_there_is_no_context():
    payload = {"tenant_id": "t1"}

    correlation.inject_into_payload(payload)

    assert re.fullmatch(r"[0-9a-f]{32}", payload["request_id"])


@pytest.mark.parametrize("payload", [None, "text", [1, 2]])
def test_returns_a_non_dict_payload_untouched(payload):
    assert correlation.inject_into_payload(payload) is payload


def test_reset_clears_the_id():
    correlation.set_correlation_id("req-1")

    correlation.reset_correlation_id()

    assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID
