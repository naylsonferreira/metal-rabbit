from types import SimpleNamespace

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import \
    InMemorySpanExporter

from metal_rabbit import correlation
from metal_rabbit.instrumentation import (CorrelationInstrumentation,
                                          NullInstrumentation, accepts_headers,
                                          compose, consuming_context,
                                          inject_publish_headers)
from metal_rabbit.tracing import TracingInstrumentation


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return SimpleNamespace(tracer=provider.get_tracer("test"), exporter=exporter)


@pytest.fixture
def tracing(spans):
    return TracingInstrumentation(tracer=spans.tracer)


@pytest.fixture
def publisher_headers(spans, tracing):
    headers = {}
    with spans.tracer.start_as_current_span("publisher") as span:
        tracing.inject_headers(headers, queue="q")
        trace_id = span.get_span_context().trace_id
    return SimpleNamespace(headers=headers, trace_id=trace_id)


def test_inject_headers_when_a_span_is_active_then_adds_a_traceparent(
    publisher_headers,
):
    assert publisher_headers.headers["traceparent"].split("-")[1] == format(
        publisher_headers.trace_id, "032x"
    )


def test_inject_headers_when_no_span_is_active_then_adds_nothing(tracing):
    headers = {}

    tracing.inject_headers(headers, queue="q")

    assert headers == {}


def test_annotate_when_tracing_then_leaves_the_payload_alone(tracing):
    payload = {"a": 1}

    assert tracing.annotate(payload, queue="q") is payload


def test_tracing_when_no_tracer_is_given_then_uses_the_global_provider():
    assert TracingInstrumentation()._tracer is not None


@pytest.mark.asyncio
async def test_consuming_when_headers_carry_a_traceparent_then_joins_the_publisher_trace(
    spans, tracing, publisher_headers
):
    async with tracing.consuming(
        {}, queue="q", task="t", headers=publisher_headers.headers
    ):
        pass

    consumer = [
        s for s in spans.exporter.get_finished_spans() if s.name == "q process"
    ][0]
    assert consumer.context.trace_id == publisher_headers.trace_id
    assert consumer.kind is trace.SpanKind.CONSUMER
    assert consumer.attributes["messaging.destination.name"] == "q"
    assert consumer.attributes["task"] == "t"


@pytest.mark.asyncio
async def test_consuming_when_handler_runs_then_the_consumer_span_is_current(
    spans, tracing, publisher_headers
):
    seen = []

    async with tracing.consuming(
        {}, queue="q", task="t", headers=publisher_headers.headers
    ):
        seen.append(trace.get_current_span().get_span_context().trace_id)

    assert seen == [publisher_headers.trace_id]


@pytest.mark.asyncio
async def test_consuming_when_headers_are_bytes_then_decodes_the_traceparent(
    spans, tracing, publisher_headers
):
    raw = {k: v.encode() for k, v in publisher_headers.headers.items()}

    async with tracing.consuming({}, queue="q", task="t", headers=raw):
        current = trace.get_current_span().get_span_context().trace_id

    assert current == publisher_headers.trace_id


@pytest.mark.asyncio
async def test_consuming_when_headers_are_missing_then_starts_a_new_trace(
    spans, tracing
):
    async with tracing.consuming({}, queue="q", task="t"):
        pass

    consumer = spans.exporter.get_finished_spans()[0]
    assert consumer.parent is None


@pytest.mark.asyncio
async def test_consuming_when_header_values_are_not_text_then_ignores_them(
    spans, tracing
):
    async with tracing.consuming({}, queue="q", task="t", headers={"x-attempts": 3}):
        pass

    assert spans.exporter.get_finished_spans()[0].parent is None


@pytest.mark.asyncio
async def test_consuming_when_correlation_id_is_bound_then_records_it_on_the_span(
    spans, tracing
):
    async with compose(CorrelationInstrumentation(), tracing).consuming(
        {"request_id": "req-1"}, queue="q", task="t", headers={}
    ):
        pass

    assert (
        spans.exporter.get_finished_spans()[0].attributes["correlation_id"] == "req-1"
    )


@pytest.mark.asyncio
async def test_consuming_when_handler_raises_then_marks_the_span_as_error_and_reraises(
    spans, tracing
):
    with pytest.raises(RuntimeError):
        async with tracing.consuming({}, queue="q", task="t", headers={}):
            raise RuntimeError("boom")

    span = spans.exporter.get_finished_spans()[0]
    assert span.status.status_code is trace.StatusCode.ERROR


class LegacyInstrumentation:
    def __init__(self):
        self.calls = []

    def annotate(self, payload, *, queue):
        return payload

    def consuming(self, payload, *, queue, task):
        self.calls.append((queue, task))
        return NullInstrumentation().consuming(payload, queue=queue, task=task)


class KeywordInstrumentation:
    def __init__(self):
        self.received = None

    def annotate(self, payload, *, queue):
        return payload

    def consuming(self, payload, **kwargs):
        self.received = kwargs
        return NullInstrumentation().consuming(payload, queue="q", task="t")


def test_accepts_headers_when_signature_has_no_headers_then_is_false():
    assert accepts_headers(LegacyInstrumentation.consuming) is False


def test_accepts_headers_when_signature_takes_keywords_then_is_true():
    assert accepts_headers(KeywordInstrumentation.consuming) is True


@pytest.mark.asyncio
async def test_composite_when_one_instrumentation_predates_headers_then_still_runs_it(
    tracing, publisher_headers, spans
):
    legacy = LegacyInstrumentation()
    modern = KeywordInstrumentation()

    async with compose(legacy, modern, tracing).consuming(
        {}, queue="q", task="t", headers=publisher_headers.headers
    ):
        current = trace.get_current_span().get_span_context().trace_id

    assert legacy.calls == [("q", "t")]
    assert modern.received["headers"] == publisher_headers.headers
    assert current == publisher_headers.trace_id


@pytest.mark.asyncio
async def test_consuming_context_when_instrumentation_predates_headers_then_omits_them():
    legacy = LegacyInstrumentation()

    async with consuming_context(legacy, {}, queue="q", task="t", headers={"a": "b"}):
        pass

    assert legacy.calls == [("q", "t")]


def test_composite_inject_headers_when_some_cannot_inject_then_skips_them(
    spans, tracing
):
    headers = {}

    with spans.tracer.start_as_current_span("publisher"):
        compose(LegacyInstrumentation(), tracing).inject_headers(headers, queue="q")

    assert "traceparent" in headers


def test_inject_publish_headers_when_instrumentation_has_no_hook_then_does_nothing():
    headers = {}

    inject_publish_headers(NullInstrumentation(), headers, queue="q")

    assert headers == {}
