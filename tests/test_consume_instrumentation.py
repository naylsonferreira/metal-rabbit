from unittest.mock import AsyncMock, MagicMock, patch

import aio_pika
import pytest

from metal_rabbit import correlation
from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.instrumentation import CorrelationInstrumentation
from metal_rabbit.producer import MetalRabbitConfig

_TEST_URL = "amqp://guest:guest@localhost:5672/%2F"

CONFIG = MetalRabbitConfig(
    exchange_name="projects",
    queue_name="projects_execute",
    routing_key="projects_execute",
)


def _make_message(body: bytes) -> AsyncMock:
    process_ctx = MagicMock()
    process_ctx.__aenter__ = AsyncMock(return_value=None)
    process_ctx.__aexit__ = AsyncMock(return_value=False)
    message = AsyncMock()
    message.body = body
    message.process = MagicMock(return_value=process_ctx)
    return message


def _queue_with(messages):
    async def sequence():
        for message in messages:
            yield message

    iterator_ctx = MagicMock()
    iterator_ctx.__aenter__ = AsyncMock(return_value=sequence())
    iterator_ctx.__aexit__ = AsyncMock(return_value=False)

    queue = AsyncMock()
    queue.iterator = MagicMock(return_value=iterator_ctx)
    return queue


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


@pytest.fixture
async def consuming_client():
    channel = AsyncMock(spec=aio_pika.Channel)
    channel.is_closed = False
    channel.set_qos = AsyncMock()
    connection = AsyncMock(spec=aio_pika.RobustConnection)
    connection.channel = AsyncMock(return_value=channel)

    with patch("aio_pika.connect_robust", AsyncMock(return_value=connection)):

        def _build(messages, instrumentation=None):
            client = MetalRabbitClient(url=_TEST_URL, instrumentation=instrumentation)
            channel.get_queue = AsyncMock(return_value=_queue_with(messages))
            return client

        yield _build


@pytest.mark.asyncio
async def test_correlation_is_bound_while_the_handler_runs(consuming_client):
    seen = []
    client = consuming_client(
        [_make_message(b'{"request_id": "from-the-queue"}')],
        instrumentation=CorrelationInstrumentation(),
    )

    async def handler(message, payload):
        seen.append(correlation.get_correlation_id())

    with patch.object(client, "ensure_direct_topology", AsyncMock()):
        await client.consume(config=CONFIG, on_message_callback=handler)

    assert seen == ["from-the-queue"]
    assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID


@pytest.mark.asyncio
async def test_instrumentation_sees_the_queue_and_the_task_name(consuming_client):
    calls = []

    class _Recording:
        def annotate(self, payload, *, queue):
            return payload

        def consuming(self, payload, *, queue, task):
            calls.append((queue, task))
            return CorrelationInstrumentation().consuming(payload, queue=queue, task=task)

    client = consuming_client([_make_message(b"{}")], instrumentation=_Recording())

    async def handler(message, payload):
        return None

    with patch.object(client, "ensure_direct_topology", AsyncMock()):
        await client.consume(config=CONFIG, on_message_callback=handler, name="project-consumer")

    assert calls == [("projects_execute", "project-consumer")]


@pytest.mark.asyncio
async def test_a_failing_handler_still_clears_the_context(consuming_client):
    client = consuming_client(
        [_make_message(b'{"request_id": "req-1"}')],
        instrumentation=CorrelationInstrumentation(),
    )

    async def handler(message, payload):
        raise RuntimeError("quebrou")

    with (
        patch.object(client, "ensure_direct_topology", AsyncMock()),
        pytest.raises(RuntimeError),
    ):
        await client.consume(config=CONFIG, on_message_callback=handler)

    assert correlation.get_correlation_id() == correlation.NO_CORRELATION_ID


@pytest.mark.asyncio
async def test_without_instrumentation_the_context_stays_empty(consuming_client):
    seen = []
    client = consuming_client([_make_message(b'{"request_id": "from-the-queue"}')])

    async def handler(message, payload):
        seen.append(correlation.get_correlation_id())

    with patch.object(client, "ensure_direct_topology", AsyncMock()):
        await client.consume(config=CONFIG, on_message_callback=handler)

    assert seen == [correlation.NO_CORRELATION_ID]
