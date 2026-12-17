import pytest

from metal_rabbit.errors import PublishNotConfirmed, PublishTimeout, UnroutableMessage
from metal_rabbit.producer import MetalRabbitProducer


@pytest.mark.e2e
async def test_ping_when_broker_is_reachable_then_returns(rabbitmq_client):
    await rabbitmq_client.ping()


@pytest.mark.e2e
async def test_ping_when_broker_stops_answering_then_raises_within_the_deadline(
    proxied_client, stall_proxy
):
    await proxied_client.ping()
    stall_proxy.freeze()

    with pytest.raises(TimeoutError):
        await proxied_client.ping()


@pytest.mark.e2e
async def test_publish_when_broker_stops_answering_then_raises_publish_timeout(
    proxied_client, stall_proxy, unique
):
    await proxied_client.declare_queue(f"{unique}_q")
    stall_proxy.freeze()

    with pytest.raises(PublishTimeout):
        await proxied_client.publish(queue_name=f"{unique}_q", message={"a": 1})


@pytest.mark.e2e
async def test_publish_when_exchange_has_no_matching_queue_then_raises_unroutable(
    rabbitmq_client, unique
):
    await rabbitmq_client.declare_exchange(exchange_name=unique)

    with pytest.raises(UnroutableMessage):
        await rabbitmq_client.publish(
            queue_name="nowhere",
            exchange=unique,
            routing_key="nowhere",
            message={"a": 1},
        )


@pytest.mark.e2e
async def test_producer_publish_when_binding_was_removed_then_raises_unroutable(
    rabbitmq_client, config
):
    producer = MetalRabbitProducer(rabbitmq_client, config)
    await producer.setup()
    async with rabbitmq_client.channel_session() as channel:
        queue = await channel.get_queue(config.queue_name)
        await queue.unbind(config.exchange_name, routing_key=config.routing_key)

    with pytest.raises(UnroutableMessage):
        await producer.publish({"a": 1})


@pytest.mark.e2e
async def test_producer_publish_when_broker_rejects_the_message_then_raises_not_confirmed(
    rabbitmq_client, config
):
    limited = config.model_copy(
        update={"queue_arguments": {"x-max-length": 1, "x-overflow": "reject-publish"}}
    )
    producer = MetalRabbitProducer(rabbitmq_client, limited)
    await producer.setup()
    await producer.publish({"n": 1})

    with pytest.raises(PublishNotConfirmed):
        await producer.publish({"n": 2})


@pytest.mark.e2e
async def test_channel_session_when_pool_is_exhausted_then_raises_within_the_acquire_timeout(
    broker_settings,
):
    from metal_rabbit.client import MetalRabbitClient

    settings = broker_settings.model_copy(update={"RABBITMQ_CHANNEL_POOL_SIZE": 1})
    client = MetalRabbitClient(settings=settings)
    await client.start()
    async with client.channel_session():
        with pytest.raises(TimeoutError):
            async with client.channel_session():
                pass
    await client.close()


@pytest.mark.e2e
async def test_publish_when_a_previous_publish_hit_a_missing_exchange_then_next_publish_succeeds(
    rabbitmq_client, unique
):
    await rabbitmq_client.declare_queue(f"{unique}_q")

    with pytest.raises(Exception):
        await rabbitmq_client.publish(
            queue_name="x", exchange=f"{unique}_missing", routing_key="x", message={"a": 1}
        )
    await rabbitmq_client.publish(queue_name=f"{unique}_q", message={"a": 2})
