import uuid

import pytest
import pytest_asyncio

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.config import MetalRabbitConfig
from metal_rabbit.settings import MetalRabbitSettings
from tests.e2e.support import ConsumerRunner, StallProxy


@pytest.fixture
def broker_settings() -> MetalRabbitSettings:
    return MetalRabbitSettings(
        RABBITMQ_RETRY_BASE_DELAY=0.01,
        RABBITMQ_RETRY_MAX_DELAY=0.05,
        RABBITMQ_SHUTDOWN_TIMEOUT=1.0,
        RABBITMQ_PUBLISH_TIMEOUT=1.0,
        RABBITMQ_PING_TIMEOUT=1.0,
        RABBITMQ_POOL_ACQUIRE_TIMEOUT=0.5,
    )


@pytest.fixture
def unique() -> str:
    return f"e2e_{uuid.uuid4().hex}"


@pytest_asyncio.fixture
async def rabbitmq_client(broker_settings):
    client = MetalRabbitClient(settings=broker_settings)
    await client.start()
    yield client
    await client.close()


@pytest_asyncio.fixture
async def consumers():
    runner = ConsumerRunner()
    yield runner
    await runner.stop_all()


@pytest_asyncio.fixture
async def stall_proxy(broker_settings):
    proxy = StallProxy(
        broker_settings.RABBITMQ_HOST or "localhost", broker_settings.RABBITMQ_PORT
    )
    await proxy.start()
    yield proxy
    await proxy.stop()


@pytest_asyncio.fixture
async def proxied_client(broker_settings, stall_proxy):
    settings = broker_settings.model_copy(
        update={"RABBITMQ_HOST": "127.0.0.1", "RABBITMQ_PORT": stall_proxy.port}
    )
    client = MetalRabbitClient(settings=settings)
    await client.start()
    yield client
    await client.close()


@pytest.fixture
def config(unique) -> MetalRabbitConfig:
    return MetalRabbitConfig(
        exchange_name=unique,
        queue_name=f"{unique}_q",
        routing_key=f"{unique}_q",
        retry_max_attempts=1,
    )


@pytest.fixture
def dead_letter_config(unique) -> MetalRabbitConfig:
    return MetalRabbitConfig(
        exchange_name=unique,
        queue_name=f"{unique}_q",
        routing_key=f"{unique}_q",
        dead_letter=True,
        retry_max_attempts=3,
    )
