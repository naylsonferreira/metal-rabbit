import pytest_asyncio

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.settings import MetalRabbitSettings


@pytest_asyncio.fixture
async def rabbitmq_client():
    client = MetalRabbitClient(settings=MetalRabbitSettings())
    await client.start()
    yield client
    await client.close()
