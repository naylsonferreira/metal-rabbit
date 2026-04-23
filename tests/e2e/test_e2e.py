import json
import uuid

import pytest

from metal_rabbit.producer import DirectProducer, DirectProducerConfig


@pytest.mark.e2e
def test_ping(rabbitmq_client):
    rabbitmq_client.ping()


@pytest.mark.e2e
def test_warm_up(rabbitmq_client):
    rabbitmq_client.warm_up()


@pytest.mark.e2e
def test_publish_and_retrieve_message(rabbitmq_client):
    queue_name = f"e2e_{uuid.uuid4().hex}"
    message = {"event": "test", "value": 42}

    rabbitmq_client.publish(queue_name=queue_name, message=message)

    with rabbitmq_client.channel_session() as channel:
        method, _, body = channel.basic_get(queue=queue_name, auto_ack=True)

    assert method is not None
    assert json.loads(body) == message


@pytest.mark.e2e
def test_ensure_direct_topology_is_idempotent(rabbitmq_client):
    name = f"e2e_{uuid.uuid4().hex}"
    config = DirectProducerConfig(
        exchange_name=name,
        queue_name=f"{name}_q",
        routing_key=f"{name}_q",
    )

    rabbitmq_client.ensure_direct_topology(config)
    rabbitmq_client.ensure_direct_topology(config)


@pytest.mark.e2e
def test_direct_producer_publish(rabbitmq_client):
    name = f"e2e_{uuid.uuid4().hex}"
    config = DirectProducerConfig(
        exchange_name=name,
        queue_name=f"{name}_q",
        routing_key=f"{name}_q",
    )
    producer = DirectProducer(client=rabbitmq_client, config=config)
    producer.setup()
    producer.publish({"order": "placed"})

    with rabbitmq_client.channel_session() as channel:
        method, _, body = channel.basic_get(queue=config.queue_name, auto_ack=True)

    assert method is not None
    assert json.loads(body) == {"order": "placed"}
