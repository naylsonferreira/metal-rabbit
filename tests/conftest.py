import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import aio_pika
import pytest
from pamqp.commands import Basic

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.config import MetalRabbitConfig
from metal_rabbit.settings import MetalRabbitSettings

BROKER_URL = "amqp://guest:guest@localhost:5672/%2F"


class FakeMessage:
    def __init__(
        self,
        body: bytes,
        content_type: str = "application/json",
        headers: dict | None = None,
    ):
        self.body = body
        self.headers = headers or {}
        self.content_type = content_type
        self.processed = False
        self.ack = AsyncMock(side_effect=self.settle)
        self.nack = AsyncMock(side_effect=self.settle)

    async def settle(self, *args, **kwargs):
        self.processed = True


class Handler:
    def __init__(self, *, fail_first=0, hold=None, settle_then_fail=False, error=None):
        self.calls = []
        self.started = asyncio.Event()
        self._fail_first = fail_first
        self._hold = hold
        self._settle_then_fail = settle_then_fail
        self._error = error or RuntimeError("boom")

    async def __call__(self, message, payload):
        self.calls.append(payload)
        self.started.set()
        if self._hold is not None:
            await self._hold.wait()
        if self._settle_then_fail:
            await message.ack()
            raise self._error
        if len(self.calls) <= self._fail_first:
            raise self._error


@pytest.fixture
def fast_settings():
    return MetalRabbitSettings(
        _env_file=None,
        RABBITMQ_RETRY_BASE_DELAY=0.0,
        RABBITMQ_RETRY_MAX_DELAY=0.0,
        RABBITMQ_SHUTDOWN_TIMEOUT=0.05,
        RABBITMQ_PUBLISH_TIMEOUT=0.05,
        RABBITMQ_PING_TIMEOUT=0.05,
        RABBITMQ_POOL_ACQUIRE_TIMEOUT=0.05,
    )


@pytest.fixture
def plain_config():
    return MetalRabbitConfig(
        exchange_name="orders",
        queue_name="orders_q",
        routing_key="orders_q",
    )


@pytest.fixture
def dead_letter_config():
    return MetalRabbitConfig(
        exchange_name="orders",
        queue_name="orders_q",
        routing_key="orders_q",
        dead_letter=True,
        retry_max_attempts=3,
    )


@pytest.fixture
def broker_exchange():
    exchange = AsyncMock()
    exchange.publish = AsyncMock(return_value=Basic.Ack())
    return exchange


@pytest.fixture
def broker_channel(broker_exchange):
    channel = AsyncMock(spec=aio_pika.Channel)
    channel.is_closed = False
    channel.default_exchange = broker_exchange
    channel.get_exchange = AsyncMock(return_value=broker_exchange)
    channel.declare_queue = AsyncMock(return_value=AsyncMock())
    channel.get_queue = AsyncMock(return_value=AsyncMock())
    channel.get_underlay_channel = AsyncMock(return_value=AsyncMock())
    return channel


@pytest.fixture
def pool_slot(broker_channel):
    slot = MagicMock()
    slot.__aenter__ = AsyncMock(return_value=broker_channel)
    slot.__aexit__ = AsyncMock(return_value=False)
    return slot


@pytest.fixture
async def broker_client(fast_settings, broker_channel, pool_slot):
    connection = AsyncMock(spec=aio_pika.RobustConnection)
    connection.channel = AsyncMock(return_value=broker_channel)
    with patch("aio_pika.connect_robust", AsyncMock(return_value=connection)):
        client = MetalRabbitClient(settings=fast_settings, url=BROKER_URL)
        await client._ensure_started()
        pool = MagicMock()
        pool.acquire = MagicMock(return_value=pool_slot)
        pool.close = AsyncMock()
        client._channel_pool = pool
        yield client
        await client.close()


@pytest.fixture
def delivery_queue(broker_channel):
    queue = AsyncMock()
    broker_channel.get_queue = AsyncMock(return_value=queue)
    broker_channel.set_qos = AsyncMock()
    return queue


def feed(queue, messages):
    async def sequence():
        for message in messages:
            yield message

    iterator = MagicMock()
    iterator.__aenter__ = AsyncMock(return_value=sequence())
    iterator.__aexit__ = AsyncMock(return_value=False)
    queue.iterator = MagicMock(return_value=iterator)
