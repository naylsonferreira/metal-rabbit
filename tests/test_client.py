import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import aio_pika
import pytest
from pamqp.commands import Basic
from fastapi import FastAPI
from pydantic import ValidationError
from starlette.requests import Request

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.fastapi import get_metal_rabbit_client
from metal_rabbit.producer import ExchangeType, MetalRabbitConfig

_TEST_URL = "amqp://guest:guest@localhost:5672/%2F"


def _make_channel_ctx(channel):
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=channel)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx


def _make_pool(channel):
    pool = MagicMock()
    pool.acquire = MagicMock(return_value=_make_channel_ctx(channel))
    pool.close = AsyncMock()
    return pool


@pytest.fixture
def mock_channel():
    channel = AsyncMock(spec=aio_pika.Channel)
    channel.is_closed = False
    channel.default_exchange = AsyncMock()
    channel.default_exchange.publish = AsyncMock(return_value=Basic.Ack())
    channel.declare_exchange = AsyncMock()
    channel.declare_queue = AsyncMock(return_value=AsyncMock())
    channel.get_queue = AsyncMock(return_value=AsyncMock())
    channel.get_exchange = AsyncMock(return_value=AsyncMock())
    return channel


@pytest.fixture
def mock_connection(mock_channel):
    conn = AsyncMock(spec=aio_pika.RobustConnection)
    conn.channel = AsyncMock(return_value=mock_channel)
    conn.close = AsyncMock()
    return conn


@pytest.fixture
async def client(mock_connection, mock_channel):
    with patch("aio_pika.connect_robust", AsyncMock(return_value=mock_connection)):
        rabbit_client = MetalRabbitClient(url=_TEST_URL)
        await rabbit_client._ensure_started()
        rabbit_client._channel_pool = _make_pool(mock_channel)
        yield rabbit_client
        await rabbit_client.close()


async def test_publish_serializes_json_and_routes_to_default_exchange(
    client, mock_channel
):
    await client.publish(queue_name="tasks", message={"task_id": "1"})

    mock_channel.default_exchange.publish.assert_awaited_once()
    call_args = mock_channel.default_exchange.publish.call_args
    message: aio_pika.Message = call_args[0][0]
    assert json.loads(message.body) == {"task_id": "1"}
    assert call_args[1]["routing_key"] == "tasks"
    assert message.content_type == "application/json"
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT


def _consumable(body: bytes) -> AsyncMock:
    msg = AsyncMock()
    msg.body = body
    msg.processed = False
    return msg


async def test_dependency_returns_client_from_app_state():
    app = FastAPI()
    rabbit_client = object()
    app.state.rabbitmq_client = rabbit_client
    request = Request({"type": "http", "app": app, "headers": []})
    assert get_metal_rabbit_client(request) is rabbit_client


@pytest.mark.parametrize("field", ["exchange_name", "queue_name", "routing_key"])
def test_config_rejects_empty_field(field):
    with pytest.raises(ValidationError):
        MetalRabbitConfig(
            **{"exchange_name": "x", "queue_name": "x", "routing_key": "x", field: ""}
        )


@pytest.mark.parametrize("field", ["exchange_name", "queue_name", "routing_key"])
def test_config_rejects_blank_field(field):
    with pytest.raises(ValidationError):
        MetalRabbitConfig(
            **{
                "exchange_name": "x",
                "queue_name": "x",
                "routing_key": "x",
                field: "   ",
            }
        )


def test_config_accepts_string_exchange_type():
    config = MetalRabbitConfig(
        exchange_name="events",
        queue_name="events.q",
        routing_key="events.q",
        exchange_type="topic",
    )
    assert config.exchange_type is ExchangeType.TOPIC


async def test_ensure_direct_topology_caches(client, mock_channel):
    config = MetalRabbitConfig(
        exchange_name="inferences",
        queue_name="inferences_execute",
        routing_key="inferences_execute",
    )
    await client.ensure_direct_topology(config)
    await client.ensure_direct_topology(config)

    assert mock_channel.declare_exchange.await_count == 1
    assert mock_channel.declare_queue.await_count == 1


async def test_pool_exhaustion_raises():
    with patch("aio_pika.connect_robust", AsyncMock(return_value=AsyncMock())):
        rabbit_client = MetalRabbitClient(url=_TEST_URL)
        await rabbit_client._ensure_started()
        rabbit_client._channel_pool_size = 1

        exhausted_pool = MagicMock()
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(side_effect=asyncio.TimeoutError)
        ctx.__aexit__ = AsyncMock(return_value=False)
        exhausted_pool.acquire = MagicMock(return_value=ctx)
        exhausted_pool.close = AsyncMock()
        rabbit_client._channel_pool = exhausted_pool

        with pytest.raises(asyncio.TimeoutError):
            async with rabbit_client.channel_session():
                pass

        await rabbit_client.close()


async def test_declare_topology(client, mock_channel):
    await client.declare_exchange(exchange_name="tasks", exchange_type="direct")
    await client.declare_queue("tasks.execute")

    mock_channel.declare_exchange.assert_awaited_once_with(
        "tasks", type=aio_pika.ExchangeType.DIRECT, durable=True
    )
    mock_channel.declare_queue.assert_awaited_once_with("tasks.execute", durable=True)


async def test_consume_when_body_is_not_json_then_rejects_without_ack_and_continues(
    client, mock_channel
):
    config = MetalRabbitConfig(
        exchange_name="test_exchange",
        queue_name="test_queue",
        routing_key="test_queue",
    )
    bad_message = _consumable(b"not-valid-json")
    valid_message = _consumable(b'{"order": "placed"}')

    async def message_sequence():
        yield bad_message
        yield valid_message

    queue_iterator_ctx = MagicMock()
    queue_iterator_ctx.__aenter__ = AsyncMock(return_value=message_sequence())
    queue_iterator_ctx.__aexit__ = AsyncMock(return_value=False)

    mock_queue = AsyncMock()
    mock_queue.bind = AsyncMock()
    mock_queue.iterator = MagicMock(return_value=queue_iterator_ctx)
    mock_channel.get_queue = AsyncMock(return_value=mock_queue)
    mock_channel.set_qos = AsyncMock()

    received_payloads = []

    async def handler(_message, payload):
        received_payloads.append(payload)

    with patch("metal_rabbit.client.logger") as mock_logger:
        await client.consume(config=config, on_message_callback=handler)

    mock_logger.error.assert_called_once_with(
        "Received non-JSON message on queue={}, rejecting",
        config.queue_name,
    )
    bad_message.ack.assert_not_awaited()
    bad_message.nack.assert_awaited_once_with(requeue=False)
    valid_message.ack.assert_awaited_once()
    assert received_payloads == [{"order": "placed"}]


async def test_close_cancels_active_tasks(client):
    started = asyncio.Event()
    cancelled = []

    async def forever():
        started.set()
        try:
            await asyncio.sleep(9999)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    task = asyncio.create_task(forever())
    await started.wait()
    client._active_tasks.append(task)
    await client.close()

    assert cancelled == [True]
