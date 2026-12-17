import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from metal_rabbit.consumer import MetalRabbitConsumer


class _OrdersConsumer(MetalRabbitConsumer):
    async def _on_message(self, message, payload):
        return None


@pytest.fixture
def consuming_client():
    client = MagicMock()
    client.ensure_direct_topology = AsyncMock()
    client.consume = MagicMock(side_effect=lambda **kwargs: asyncio.sleep(10))
    return client


@pytest.fixture
def orders_consumer(consuming_client, plain_config):
    _OrdersConsumer.config = plain_config
    return _OrdersConsumer(consuming_client)


def test_init_when_config_is_missing_then_raises_type_error(consuming_client):
    class Broken(MetalRabbitConsumer):
        async def _on_message(self, message, payload):
            return None

    with pytest.raises(TypeError):
        Broken(consuming_client)


async def test_start_when_called_twice_then_runs_one_task(orders_consumer, consuming_client):
    await orders_consumer.start()
    await orders_consumer.start()

    assert orders_consumer.is_running
    consuming_client.ensure_direct_topology.assert_awaited_once()
    await orders_consumer.stop()


async def test_stop_when_running_then_cancels_the_task(orders_consumer):
    await orders_consumer.start()

    await orders_consumer.stop()

    assert not orders_consumer.is_running


async def test_stop_when_never_started_then_does_nothing(orders_consumer):
    await orders_consumer.stop()

    assert not orders_consumer.is_running
