import asyncio
import json

import pytest

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.config import AckMode
from metal_rabbit.producer import MetalRabbitProducer
from tests.e2e.support import (
    Recorder,
    fetch_one,
    ready_count,
    wait_for_ready,
    wait_until,
)


@pytest.mark.e2e
async def test_consume_when_handler_raises_then_next_message_is_still_processed(
    rabbitmq_client, config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, config)
    await producer.setup()
    handler = Recorder(fail_first=1)
    consumers.start(rabbitmq_client, config, handler)

    await producer.publish({"n": 1})
    await producer.publish({"n": 2})

    await wait_until(lambda: len(handler.calls) == 2)
    await wait_for_ready(rabbitmq_client, config.queue_name, 0)
    assert [call["n"] for call in handler.calls] == [1, 2]


@pytest.mark.e2e
async def test_consume_when_handler_fails_then_retries_until_it_succeeds(
    rabbitmq_client, config, consumers
):
    retrying = config.model_copy(update={"retry_max_attempts": 5})
    producer = MetalRabbitProducer(rabbitmq_client, retrying)
    await producer.setup()
    handler = Recorder(fail_first=2)
    consumers.start(rabbitmq_client, retrying, handler)

    await producer.publish({"n": 1})

    await handler.finished.wait()
    assert len(handler.calls) == 3
    await wait_for_ready(rabbitmq_client, retrying.queue_name, 0)


@pytest.mark.e2e
async def test_consume_when_attempts_are_exhausted_then_message_reaches_the_dead_letter_queue(
    rabbitmq_client, dead_letter_config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, dead_letter_config)
    await producer.setup()
    handler = Recorder(fail_first=99)
    consumers.start(rabbitmq_client, dead_letter_config, handler)

    await producer.publish({"order": "x"})

    incoming = await fetch_one(
        rabbitmq_client, dead_letter_config.resolved_dead_letter_queue
    )
    assert incoming is not None
    assert json.loads(incoming.body) == {"order": "x"}
    assert incoming.headers["x-failure-reason"] == "handler_error"
    assert incoming.headers["x-attempts"] == 3
    assert incoming.headers["x-original-queue"] == dead_letter_config.queue_name
    assert len(handler.calls) == 3
    await incoming.ack()
    assert await ready_count(rabbitmq_client, dead_letter_config.queue_name) == 0


@pytest.mark.e2e
async def test_consume_when_handler_error_has_a_secret_then_dead_letter_carries_no_secret(
    rabbitmq_client, dead_letter_config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, dead_letter_config)
    await producer.setup()
    handler = Recorder(fail_first=99, error=RuntimeError("password=hunter2"))
    consumers.start(rabbitmq_client, dead_letter_config, handler)

    async with rabbitmq_client.channel_session() as channel:
        exchange = await channel.get_exchange(dead_letter_config.exchange_name)
        import aio_pika

        await exchange.publish(
            aio_pika.Message(
                body=b'{"a": 1}',
                headers={"authorization": "Bearer topsecret"},
            ),
            routing_key=dead_letter_config.routing_key,
        )

    incoming = await fetch_one(
        rabbitmq_client, dead_letter_config.resolved_dead_letter_queue
    )
    assert incoming is not None
    rendered = json.dumps(dict(incoming.headers), default=str)
    assert "hunter2" not in rendered
    assert "topsecret" not in rendered
    assert incoming.headers["x-error-type"] == "RuntimeError"
    await incoming.ack()


@pytest.mark.e2e
async def test_consume_when_body_is_not_json_then_it_is_dead_lettered_and_consumer_continues(
    rabbitmq_client, dead_letter_config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, dead_letter_config)
    await producer.setup()
    handler = Recorder()
    consumers.start(rabbitmq_client, dead_letter_config, handler)

    await producer.publish(b"not json at all")
    await producer.publish({"ok": True})

    await handler.finished.wait()
    incoming = await fetch_one(
        rabbitmq_client, dead_letter_config.resolved_dead_letter_queue
    )
    assert incoming is not None
    assert incoming.body == b"not json at all"
    assert incoming.headers["x-failure-reason"] == "invalid_body"
    await incoming.ack()
    assert handler.calls == [{"ok": True}]


@pytest.mark.e2e
async def test_consume_when_dead_letter_publish_fails_then_original_is_not_acked(
    rabbitmq_client, dead_letter_config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, dead_letter_config)
    await producer.setup()
    async with rabbitmq_client.channel_session() as channel:
        await channel.exchange_delete(dead_letter_config.resolved_dead_letter_exchange)
    handler = Recorder(fail_first=99)
    task = consumers.start(rabbitmq_client, dead_letter_config, handler)

    await producer.publish({"keep": "me"})

    await wait_until(lambda: len(handler.calls) >= 3)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await wait_for_ready(rabbitmq_client, dead_letter_config.queue_name, 1)


@pytest.mark.e2e
async def test_close_when_a_message_is_in_flight_and_the_handler_is_slow_then_it_is_requeued(
    broker_settings, config
):
    client = MetalRabbitClient(settings=broker_settings)
    await client.start()
    producer = MetalRabbitProducer(client, config)
    await producer.setup()
    release = asyncio.Event()
    handler = Recorder(release=release)

    async def consume() -> None:
        await client.consume(config=config, on_message_callback=handler)

    client._active_tasks.append(asyncio.create_task(consume()))
    await producer.publish({"slow": True})
    await handler.started.wait()

    await client.close()

    checker = MetalRabbitClient(settings=broker_settings)
    await checker.start()
    assert await ready_count(checker, config.queue_name) == 1
    await checker.close()


@pytest.mark.e2e
async def test_close_when_handler_finishes_during_shutdown_then_message_is_acked(
    broker_settings, config
):
    client = MetalRabbitClient(settings=broker_settings)
    await client.start()
    producer = MetalRabbitProducer(client, config)
    await producer.setup()
    release = asyncio.Event()
    handler = Recorder(release=release)

    async def consume() -> None:
        await client.consume(config=config, on_message_callback=handler)

    client._active_tasks.append(asyncio.create_task(consume()))
    await producer.publish({"quick": True})
    await handler.started.wait()

    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0.2)
    release.set()
    await closing

    checker = MetalRabbitClient(settings=broker_settings)
    await checker.start()
    assert await ready_count(checker, config.queue_name) == 0
    await checker.close()
    assert handler.finished.is_set()


@pytest.mark.e2e
async def test_consume_when_prefetch_is_one_then_only_one_message_is_held_by_the_consumer(
    rabbitmq_client, config, consumers
):
    producer = MetalRabbitProducer(rabbitmq_client, config)
    await producer.setup()
    release = asyncio.Event()
    handler = Recorder(release=release)
    consumers.start(rabbitmq_client, config, handler)
    for n in range(5):
        await producer.publish({"n": n})
    await handler.started.wait()

    await wait_for_ready(rabbitmq_client, config.queue_name, 4)
    release.set()


@pytest.mark.e2e
async def test_consume_when_prefetch_is_configured_then_consumer_holds_that_many_messages(
    rabbitmq_client, config, consumers
):
    prefetching = config.model_copy(update={"prefetch_count": 3})
    producer = MetalRabbitProducer(rabbitmq_client, prefetching)
    await producer.setup()
    release = asyncio.Event()
    handler = Recorder(release=release)
    consumers.start(rabbitmq_client, prefetching, handler)
    for n in range(5):
        await producer.publish({"n": n})
    await handler.started.wait()

    await wait_for_ready(rabbitmq_client, prefetching.queue_name, 2)
    release.set()


@pytest.mark.e2e
async def test_consume_when_ack_mode_is_manual_then_library_does_not_ack(
    rabbitmq_client, config, consumers
):
    manual = config.model_copy(update={"ack_mode": AckMode.MANUAL})
    producer = MetalRabbitProducer(rabbitmq_client, manual)
    await producer.setup()
    handler = Recorder()
    consumers.start(rabbitmq_client, manual, handler)

    await producer.publish({"n": 1})
    await handler.finished.wait()
    await asyncio.sleep(0.3)

    async with rabbitmq_client.channel_session() as channel:
        queue = await channel.declare_queue(
            manual.queue_name, durable=True, passive=True
        )
        assert queue.declaration_result.message_count == 0
    await consumers.stop_all()
    await wait_for_ready(rabbitmq_client, manual.queue_name, 1)


@pytest.mark.e2e
async def test_consume_when_ack_mode_is_manual_and_handler_acks_then_queue_is_drained(
    rabbitmq_client, config, consumers
):
    manual = config.model_copy(update={"ack_mode": AckMode.MANUAL})
    producer = MetalRabbitProducer(rabbitmq_client, manual)
    await producer.setup()
    handler = Recorder(ack=True)
    consumers.start(rabbitmq_client, manual, handler)

    await producer.publish({"n": 1})
    await handler.finished.wait()
    await consumers.stop_all()

    assert await ready_count(rabbitmq_client, manual.queue_name) == 0
