import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from opentelemetry import trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import \
    InMemorySpanExporter

from metal_rabbit.pool_metrics import PoolMetrics, wait_view
from metal_rabbit.tracing import TracingInstrumentation
from tests.conftest import FakeMessage, feed


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return SimpleNamespace(tracer=provider.get_tracer("test"), exporter=exporter)


@pytest.fixture
def traced_client(broker_client, spans):
    broker_client.instrumentation = TracingInstrumentation(tracer=spans.tracer)
    return broker_client


@pytest.fixture
def metered(broker_client):
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], views=[wait_view()])
    metrics = PoolMetrics(meter=provider.get_meter("test"))
    metrics.attach(broker_client.pool_snapshot)
    broker_client._pool_metrics = metrics
    return SimpleNamespace(reader=reader)


async def hang(*_):
    await asyncio.sleep(1)


def points(reader, name):
    for resource in reader.get_metrics_data().resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                if metric.name == name:
                    return list(metric.data.data_points)
    return []


async def test_publish_when_a_span_is_active_then_message_carries_the_traceparent(
    traced_client, broker_exchange, spans
):
    with spans.tracer.start_as_current_span("request") as span:
        await traced_client.publish(queue_name="orders_q", message={"a": 1})
        trace_id = span.get_span_context().trace_id

    message = broker_exchange.publish.call_args[0][0]
    assert message.headers["traceparent"].split("-")[1] == format(trace_id, "032x")


async def test_publish_when_instrumentation_does_not_trace_then_message_has_no_headers(
    broker_client, broker_exchange
):
    await broker_client.publish(queue_name="orders_q", message={"a": 1})

    assert broker_exchange.publish.call_args[0][0].headers == {}


async def test_consume_when_message_has_a_traceparent_then_handler_runs_inside_its_trace(
    traced_client, delivery_queue, plain_config, spans
):
    headers = {}
    with spans.tracer.start_as_current_span("request") as span:
        traced_client.instrumentation.inject_headers(headers, queue="orders_q")
        trace_id = span.get_span_context().trace_id
    seen = []

    async def handler(message, payload):
        seen.append(trace.get_current_span().get_span_context().trace_id)

    feed(delivery_queue, [FakeMessage(b'{"a": 1}', headers=headers)])
    await traced_client.consume(config=plain_config, on_message_callback=handler)

    assert seen == [trace_id]


async def test_channel_session_when_a_channel_is_held_then_snapshot_counts_it_as_used(
    broker_client,
):
    async with broker_client.channel_session():
        during = broker_client.pool_snapshot()
    after = broker_client.pool_snapshot()

    assert (during.in_use, after.in_use) == (1, 0)
    assert during.free == during.size - 1


async def test_channel_session_when_a_channel_is_acquired_then_records_the_wait(
    broker_client, metered
):
    async with broker_client.channel_session():
        pass

    wait = points(metered.reader, "messaging.rabbitmq.channel.pool.wait_time")[0]
    assert (wait.count, wait.attributes["outcome"]) == (1, "ok")


async def test_channel_session_when_the_pool_is_exhausted_then_records_a_timeout_wait(
    broker_client, metered, pool_slot
):
    pool_slot.__aenter__ = AsyncMock(side_effect=hang)

    with pytest.raises(TimeoutError):
        async with broker_client.channel_session():
            pass

    wait = points(metered.reader, "messaging.rabbitmq.channel.pool.wait_time")[0]
    assert wait.attributes["outcome"] == "timeout"
    assert broker_client.pool_snapshot().in_use == 0


async def test_channel_session_when_acquiring_fails_then_records_an_error_wait(
    broker_client, metered, pool_slot
):
    pool_slot.__aenter__ = AsyncMock(side_effect=RuntimeError("closed"))

    with pytest.raises(RuntimeError):
        async with broker_client.channel_session():
            pass

    wait = points(metered.reader, "messaging.rabbitmq.channel.pool.wait_time")[0]
    assert wait.attributes["outcome"] == "error"


def test_client_when_pool_metrics_is_given_then_attaches_its_snapshot(fast_settings):
    from metal_rabbit.client import MetalRabbitClient

    metrics = MagicMock()

    client = MetalRabbitClient(
        settings=fast_settings, url="amqp://u:p@h/%2F", pool_metrics=metrics
    )

    metrics.attach.assert_called_once_with(client.pool_snapshot)
