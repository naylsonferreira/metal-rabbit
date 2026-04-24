import pytest

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.settings import MetalRabbitSettings


@pytest.fixture(scope="session")
def rabbitmq_client():
    client = MetalRabbitClient(settings=MetalRabbitSettings())
    yield client
    client.close()
