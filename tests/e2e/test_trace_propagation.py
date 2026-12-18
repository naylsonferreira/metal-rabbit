import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import \
    InMemorySpanExporter

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.instrumentation import CorrelationInstrumentation, compose
from metal_rabbit.producer import MetalRabbitProducer
from metal_rabbit.tracing import TracingInstrumentation
from tests.e2e.support import Recorder, wait_until


class TraceRecorder(Recorder):
    def __init__(self) -> None:
        super().__init__()
        self.current_trace_ids: list[int] = []

    async def __call__(self, message, payload) -> None:
        self.current_trace_ids.append(
            trace.get_current_span().get_span_context().trace_id
        )
        await super().__call__(message, payload)


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return type(
        "Spans", (), {"tracer": provider.get_tracer("e2e"), "exporter": exporter}
    )


@pytest.fixture
async def traced_client(broker_settings, spans):
    client = MetalRabbitClient(
        settings=broker_settings,
        instrumentation=compose(
            CorrelationInstrumentation(), TracingInstrumentation(tracer=spans.tracer)
        ),
    )
    await client.start()
    yield client
    await client.close()


@pytest.mark.e2e
async def test_consume_when_published_inside_a_trace_then_handler_shares_the_trace_id(
    traced_client, config, consumers, spans
):
    producer = MetalRabbitProducer(traced_client, config)
    await producer.setup()
    handler = TraceRecorder()
    consumers.start(traced_client, config, handler)

    with spans.tracer.start_as_current_span("api request") as request:
        await producer.publish({"n": 1})
        published = request.get_span_context().trace_id

    await wait_until(lambda: len(handler.calls) == 1)
    consumed = [
        s for s in spans.exporter.get_finished_spans() if s.name.endswith("process")
    ]
    assert handler.current_trace_ids == [published]
    assert [s.context.trace_id for s in consumed] == [published]
    assert consumed[0].parent.span_id == request.get_span_context().span_id


@pytest.mark.e2e
async def test_publish_when_published_inside_a_trace_then_consumer_span_joins_the_trace_id(
    traced_client, config, consumers, spans
):
    await MetalRabbitProducer(traced_client, config).setup()
    handler = TraceRecorder()
    consumers.start(traced_client, config, handler)

    with spans.tracer.start_as_current_span("api request") as request:
        await traced_client.publish(
            queue_name=config.queue_name,
            exchange=config.exchange_name,
            routing_key=config.routing_key,
            message={"n": 1},
        )
        published = request.get_span_context().trace_id

    await wait_until(lambda: len(handler.calls) == 1)
    assert handler.current_trace_ids == [published]
