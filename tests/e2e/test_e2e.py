import json
import uuid

import pytest

from metal_rabbit.producer import MetalRabbitConfig, MetalRabbitProducer


@pytest.mark.e2e
async def test_ping(rabbitmq_client):
    await rabbitmq_client.ping()


@pytest.mark.e2e
async def test_warm_up(rabbitmq_client):
    await rabbitmq_client.warm_up()


@pytest.mark.e2e
async def test_publish_and_retrieve_message(rabbitmq_client):
    queue_name = f"e2e_{uuid.uuid4().hex}"
    message = {"event": "test", "value": 42}

    await rabbitmq_client.publish(queue_name=queue_name, message=message)

    async with rabbitmq_client.channel_session() as channel:
        queue = await channel.declare_queue(queue_name, durable=True)
        incoming = await queue.get(timeout=5, fail=False)

    assert incoming is not None
    assert json.loads(incoming.body) == message
    await incoming.ack()


@pytest.mark.e2e
async def test_ensure_direct_topology_is_idempotent(rabbitmq_client):
    name = f"e2e_{uuid.uuid4().hex}"
    config = MetalRabbitConfig(
        exchange_name=name,
        queue_name=f"{name}_q",
        routing_key=f"{name}_q",
    )
    await rabbitmq_client.ensure_direct_topology(config)
    await rabbitmq_client.ensure_direct_topology(config)


@pytest.mark.e2e
async def test_direct_producer_publish(rabbitmq_client):
    name = f"e2e_{uuid.uuid4().hex}"
    config = MetalRabbitConfig(
        exchange_name=name,
        queue_name=f"{name}_q",
        routing_key=f"{name}_q",
    )
    producer = MetalRabbitProducer(client=rabbitmq_client, config=config)
    await producer.setup()
    await producer.publish({"order": "placed"})

    async with rabbitmq_client.channel_session() as channel:
        queue = await channel.get_queue(f"{name}_q")
        incoming = await queue.get(timeout=5, fail=False)

    assert incoming is not None
    assert json.loads(incoming.body) == {"order": "placed"}
    await incoming.ack()
