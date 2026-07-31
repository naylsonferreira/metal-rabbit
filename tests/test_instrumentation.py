import re
from types import SimpleNamespace

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from metal_rabbit import correlation
from metal_rabbit.instrumentation import (
    CompositeInstrumentation,
    CorrelationInstrumentation,
    Instrumentation,
    MetricsInstrumentation,
    NullInstrumentation,
    compose,
    duration_view,
)


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


@pytest.fixture
def otel():
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], views=[duration_view()])
    return SimpleNamespace(meter=provider.get_meter("test"), reader=reader)


def _collected(reader):
    found = {}
    for resource in reader.get_metrics_data().resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                found[metric.name] = metric
    return found


def _point(reader, name):
    return list(_collected(reader)[name].data.data_points)[0]


def test_null_instrumentation_returns_the_payload_untouched():
    payload = {"a": 1}

    assert NullInstrumentation().annotate(payload, queue="q") is payload


@pytest.mark.asyncio
async def test_null_instrumentation_wraps_without_side_effects():
    async with NullInstrumentation().consuming({}, queue="q", task="t"):
        assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID


def test_correlation_instrumentation_injects_on_publish():
    payload = {"tenant_id": "t1"}

    annotated = CorrelationInstrumentation().annotate(payload, queue="q")

    assert re.fullmatch(r"[0-9a-f]{32}", annotated["request_id"])
    assert payload == {"tenant_id": "t1"}


@pytest.mark.asyncio
async def test_correlation_instrumentation_binds_and_clears_around_the_handler():
    seen = []

    async with CorrelationInstrumentation().consuming(
        {"request_id": "from-the-queue"}, queue="q", task="t"
    ):
        seen.append(correlation.get_correlation_id())

    assert seen == ["from-the-queue"]
    assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID


@pytest.mark.asyncio
async def test_metrics_instrumentation_counts_a_handled_message(otel):
    async with MetricsInstrumentation(meter=otel.meter).consuming(
        {}, queue="projects_execute", task="project"
    ):
        pass

    point = _point(otel.reader, "messaging.consumed.messages")
    assert point.value == 1
    assert point.attributes["outcome"] == "ok"
    assert point.attributes["messaging.destination.name"] == "projects_execute"
    assert point.attributes["task"] == "project"


@pytest.mark.asyncio
async def test_metrics_instrumentation_counts_a_failure_and_reraises(otel):
    with pytest.raises(RuntimeError):
        async with MetricsInstrumentation(meter=otel.meter).consuming({}, queue="q", task="t"):
            raise RuntimeError("quebrou")

    assert _point(otel.reader, "messaging.consumed.messages").attributes["outcome"] == "error"


@pytest.mark.asyncio
async def test_metrics_instrumentation_records_sub_second_buckets(otel):
    async with MetricsInstrumentation(meter=otel.meter).consuming({}, queue="q", task="t"):
        pass

    point = _point(otel.reader, "messaging.consumed.duration")
    assert point.explicit_bounds[0] < 0.01
    assert point.count == 1


def test_metrics_instrumentation_leaves_the_payload_alone(otel):
    payload = {"a": 1}

    assert MetricsInstrumentation(meter=otel.meter).annotate(payload, queue="q") is payload


@pytest.mark.asyncio
async def test_composite_runs_every_instrumentation(otel):
    composed = compose(
        CorrelationInstrumentation(),
        MetricsInstrumentation(meter=otel.meter),
    )
    payload = {"request_id": "req-1"}
    seen = []

    composed.annotate(payload, queue="q")
    async with composed.consuming(payload, queue="q", task="t"):
        seen.append(correlation.get_correlation_id())

    assert seen == ["req-1"]
    assert "messaging.consumed.messages" in _collected(otel.reader)


def test_compose_of_nothing_is_the_null_instrumentation():
    assert isinstance(compose(), NullInstrumentation)


def test_compose_of_one_returns_it_untouched():
    only = CorrelationInstrumentation()

    assert compose(only) is only


def test_compose_of_many_returns_a_composite():
    assert isinstance(
        compose(CorrelationInstrumentation(), NullInstrumentation()),
        CompositeInstrumentation,
    )


def test_every_instrumentation_satisfies_the_protocol(otel):
    for instrumentation in (
        NullInstrumentation(),
        CorrelationInstrumentation(),
        MetricsInstrumentation(meter=otel.meter),
        CompositeInstrumentation([NullInstrumentation()]),
    ):
        assert isinstance(instrumentation, Instrumentation)
