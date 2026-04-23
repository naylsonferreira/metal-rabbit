import pytest

from metal_rabbit.client import RabbitMQClient
from metal_rabbit.settings import RabbitMQSettings


@pytest.fixture(scope="session")
def rabbitmq_client():
    client = RabbitMQClient(settings=RabbitMQSettings())
    yield client
    client.close()
