import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest
from pamqp.commands import Basic

from metal_rabbit import correlation
from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.instrumentation import CorrelationInstrumentation, NullInstrumentation
from metal_rabbit.producer import ExchangeType, MetalRabbitConfig, MetalRabbitProducer

CONFIG = MetalRabbitConfig(
    exchange_name="projects",
    queue_name="projects_execute",
    routing_key="projects_execute",
    exchange_type=ExchangeType.DIRECT,
)

_TEST_URL = "amqp://guest:guest@localhost:5672/%2F"


class _FakeExchange:
    def __init__(self):
        self.published = []

    async def publish(self, message, routing_key, mandatory=False):
        self.published.append((message, routing_key, mandatory))
        return Basic.Ack()


class _FakeChannel:
    def __init__(self, exchange):
        self.exchange = exchange

    async def get_exchange(self, name):
        return self.exchange


class _FakeClient(MetalRabbitClient):
    def __init__(self, exchange, instrumentation=None):
        super().__init__(url=_TEST_URL, instrumentation=instrumentation)
        self.channel = _FakeChannel(exchange)
        self.topology_calls = 0

    @asynccontextmanager
    async def channel_session(self):
        yield self.channel

    async def ensure_direct_topology(self, config, *, channel=None):
        self.topology_calls += 1


@pytest.fixture(autouse=True)
def clean_context():
    correlation.reset_correlation_id()
    yield
    correlation.reset_correlation_id()


@pytest.fixture
def exchange():
    return _FakeExchange()


@pytest.mark.asyncio
async def test_publishes_with_a_timestamp(exchange):
    producer = MetalRabbitProducer(client=_FakeClient(exchange), config=CONFIG)
    before = datetime.now(timezone.utc)

    await producer.publish({"tenant_id": "t1"})

    message, routing_key, mandatory = exchange.published[0]
    assert message.timestamp is not None
    assert message.timestamp >= before.replace(microsecond=0)
    assert routing_key == "projects_execute"
    assert mandatory is True


@pytest.mark.asyncio
async def test_publishes_persistent_by_default(exchange):
    producer = MetalRabbitProducer(client=_FakeClient(exchange), config=CONFIG)

    await producer.publish({"tenant_id": "t1"})

    assert exchange.published[0][0].delivery_mode == 2


@pytest.mark.asyncio
async def test_publishes_not_persistent_when_the_config_says_so(exchange):
    config = CONFIG.model_copy(update={"persistent": False})
    producer = MetalRabbitProducer(client=_FakeClient(exchange), config=config)

    await producer.publish({"tenant_id": "t1"})

    assert exchange.published[0][0].delivery_mode == 1


@pytest.mark.asyncio
async def test_without_instrumentation_the_payload_is_left_alone(exchange):
    producer = MetalRabbitProducer(client=_FakeClient(exchange), config=CONFIG)
    payload = {"tenant_id": "t1"}

    await producer.publish(payload)

    assert payload == {"tenant_id": "t1"}


@pytest.mark.asyncio
async def test_correlation_instrumentation_annotates_the_published_payload(exchange):
    client = _FakeClient(exchange, instrumentation=CorrelationInstrumentation())
    producer = MetalRabbitProducer(client=client, config=CONFIG)
    correlation.set_correlation_id("req-1")
    payload = {"tenant_id": "t1"}

    await producer.publish(payload)

    published = json.loads(exchange.published[0][0].body.decode("utf-8"))
    assert published == {"tenant_id": "t1", "request_id": "req-1"}
    assert payload == {"tenant_id": "t1"}


@pytest.mark.asyncio
async def test_declares_the_topology_before_publishing(exchange):
    client = _FakeClient(exchange)
    producer = MetalRabbitProducer(client=client, config=CONFIG)

    await producer.publish({"tenant_id": "t1"})

    assert client.topology_calls == 1


def test_the_client_defaults_to_no_instrumentation():
    assert isinstance(
        MetalRabbitClient(url=_TEST_URL).instrumentation, NullInstrumentation
    )
