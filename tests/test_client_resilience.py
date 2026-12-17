import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiormq.exceptions import DeliveryError
from pamqp.commands import Basic

from metal_rabbit.config import AckMode, MetalRabbitConfig
from metal_rabbit.errors import PublishNotConfirmed, PublishTimeout, UnroutableMessage
from tests.conftest import FakeMessage, Handler, feed


async def hang(*args, **kwargs):
    await asyncio.sleep(1)


async def test_channel_session_when_channel_is_closed_then_reopens_it(
    broker_client, broker_channel
):
    broker_channel.is_closed = True
    broker_channel.reopen = AsyncMock()

    async with broker_client.channel_session():
        pass

    broker_channel.reopen.assert_awaited_once()


async def test_publishing_when_block_exceeds_the_deadline_then_raises_publish_timeout(
    broker_client,
):
    with pytest.raises(PublishTimeout):
        async with broker_client.publishing("orders_q"):
            await asyncio.sleep(1)


async def test_confirmed_publish_when_message_is_returned_then_raises_unroutable(
    broker_client, broker_exchange
):
    broker_exchange.publish = AsyncMock(side_effect=DeliveryError(None, Basic.Return()))

    with pytest.raises(UnroutableMessage):
        await broker_client.confirmed_publish(
            broker_exchange, MagicMock(), routing_key="k", destination="q"
        )


async def test_confirmed_publish_when_broker_nacks_then_raises_not_confirmed(
    broker_client, broker_exchange
):
    broker_exchange.publish = AsyncMock(side_effect=DeliveryError(None, Basic.Nack()))

    with pytest.raises(PublishNotConfirmed):
        await broker_client.confirmed_publish(
            broker_exchange, MagicMock(), routing_key="k", destination="q"
        )


async def test_confirmed_publish_when_there_is_no_confirmation_then_raises_not_confirmed(
    broker_client, broker_exchange
):
    broker_exchange.publish = AsyncMock(return_value=None)

    with pytest.raises(PublishNotConfirmed):
        await broker_client.confirmed_publish(
            broker_exchange, MagicMock(), routing_key="k", destination="q"
        )


async def test_publish_when_exchange_is_named_then_publishes_through_it(
    broker_client, broker_channel, broker_exchange
):
    await broker_client.publish(
        queue_name="orders_q", exchange="orders", routing_key="rk", message=[1, 2]
    )

    broker_channel.get_exchange.assert_awaited_once_with("orders")
    assert broker_exchange.publish.call_args.kwargs["routing_key"] == "rk"
    assert broker_exchange.publish.call_args.kwargs["mandatory"] is True


@pytest.mark.parametrize(
    ("message", "content_type", "body"),
    [
        (b"raw", "application/octet-stream", b"raw"),
        ("text", "text/plain", b"text"),
        ({"a": 1}, "application/json", b'{"a": 1}'),
    ],
)
async def test_build_message_when_payload_type_varies_then_picks_matching_content_type(
    broker_client, message, content_type, body
):
    built = broker_client.build_message(message, persistent=False)

    assert built.content_type == content_type
    assert built.body == body
    assert built.delivery_mode == 1


async def test_warm_up_when_called_then_acquires_a_channel(broker_client, pool_slot):
    await broker_client.warm_up()

    pool_slot.__aenter__.assert_awaited_once()


async def test_ping_when_broker_answers_then_declares_a_builtin_exchange_passively(
    broker_client, broker_channel
):
    underlay = broker_channel.get_underlay_channel.return_value

    await broker_client.ping()

    underlay.exchange_declare.assert_awaited_once_with("amq.direct", passive=True)


async def test_ping_when_broker_does_not_answer_then_raises_timeout(
    broker_client, broker_channel
):
    underlay = broker_channel.get_underlay_channel.return_value
    underlay.exchange_declare = AsyncMock(side_effect=hang)

    with pytest.raises(TimeoutError):
        await broker_client.ping()


async def test_start_when_consumers_are_registered_then_runs_them_and_binds_the_app(
    broker_client, plain_config
):
    app = MagicMock()
    seen = []

    @broker_client.consumer(plain_config, task_name="orders-task")
    def handler(payload):
        seen.append(payload)

    with patch.object(broker_client, "consume", AsyncMock()) as consume:
        await broker_client.start(app)
        await asyncio.gather(*broker_client._active_tasks)
        await consume.call_args.kwargs["on_message_callback"](None, {"id": 1})

    assert app.state.rabbitmq_client is broker_client
    assert consume.call_args.kwargs["name"] == "orders-task"
    assert seen == [{"id": 1}]


async def test_run_consumer_when_handler_is_async_then_awaits_it(broker_client, plain_config):
    seen = []

    async def handler(payload):
        seen.append(payload)

    with patch.object(broker_client, "consume", AsyncMock()) as consume:
        await broker_client._run_consumer(plain_config, handler, "task")
        await consume.call_args.kwargs["on_message_callback"](None, {"id": 2})

    assert seen == [{"id": 2}]


async def test_ensure_direct_topology_when_dead_letter_is_set_then_declares_dlx_dlq_and_arguments(
    broker_client, broker_channel, dead_letter_config
):
    await broker_client.ensure_direct_topology(dead_letter_config)

    declared = [call.args[0] for call in broker_channel.declare_exchange.await_args_list]
    assert declared == ["orders.dlx", "orders"]
    queue_calls = broker_channel.declare_queue.await_args_list
    assert queue_calls[0].args == ("orders_q.dlq",)
    assert queue_calls[1].kwargs["arguments"] == {
        "x-dead-letter-exchange": "orders.dlx",
        "x-dead-letter-routing-key": "orders_q.dlq",
    }


async def test_ensure_direct_topology_when_channel_is_given_then_uses_it(
    broker_client, plain_config
):
    channel = AsyncMock()
    channel.get_queue = AsyncMock(return_value=AsyncMock())

    await broker_client.ensure_direct_topology(plain_config, channel=channel)

    channel.declare_exchange.assert_awaited_once()


async def test_declare_queue_when_arguments_are_given_then_passes_them(
    broker_client, broker_channel
):
    await broker_client.declare_queue("q", arguments={"x-message-ttl": 10})

    broker_channel.declare_queue.assert_awaited_once_with(
        "q", durable=True, arguments={"x-message-ttl": 10}
    )


async def test_declare_exchange_and_bind_queue_when_called_then_reach_the_broker(
    broker_client, broker_channel
):
    queue = broker_channel.get_queue.return_value

    await broker_client.declare_exchange(exchange_name="x", exchange_type="topic")
    await broker_client.bind_queue(queue_name="q", exchange_name="x", routing_key="k")

    broker_channel.declare_exchange.assert_awaited_once()
    queue.bind.assert_awaited_once_with("x", routing_key="k")


async def test_retry_delay_when_attempts_grow_then_doubles_until_the_cap(
    broker_client, plain_config
):
    config = plain_config.model_copy(update={"retry_base_delay": 0.5, "retry_max_delay": 3.0})

    delays = [broker_client._retry_delay(config, attempt) for attempt in (1, 2, 3, 4)]

    assert delays == [0.5, 1.0, 2.0, 3.0]


def test_config_when_dead_letter_names_are_given_then_resolves_them():
    config = MetalRabbitConfig(
        exchange_name="e",
        queue_name="q",
        routing_key="q",
        dead_letter=True,
        dead_letter_exchange="custom.x",
        dead_letter_queue="custom.q",
        queue_arguments={"x-max-length": 5},
    )

    assert config.resolved_dead_letter_exchange == "custom.x"
    assert config.resolved_dead_letter_queue == "custom.q"
    assert config.declared_queue_arguments == {
        "x-max-length": 5,
        "x-dead-letter-exchange": "custom.x",
        "x-dead-letter-routing-key": "custom.q",
    }


def test_config_when_dead_letter_is_off_then_declares_only_the_given_arguments(plain_config):
    assert plain_config.declared_queue_arguments == {}
    assert plain_config.resolved_dead_letter_queue == "orders_q.dlq"
    assert plain_config.resolved_dead_letter_exchange == "orders.dlx"


async def test_consume_when_prefetch_is_not_configured_then_uses_the_settings_value(
    broker_client, broker_channel, delivery_queue, plain_config
):
    feed(delivery_queue, [])

    await broker_client.consume(config=plain_config, on_message_callback=Handler())

    broker_channel.set_qos.assert_awaited_once_with(prefetch_count=1)


async def test_consume_when_prefetch_is_configured_then_overrides_the_settings(
    broker_client, broker_channel, delivery_queue, plain_config
):
    feed(delivery_queue, [])
    config = plain_config.model_copy(update={"prefetch_count": 7})

    await broker_client.consume(config=config, on_message_callback=Handler())

    broker_channel.set_qos.assert_awaited_once_with(prefetch_count=7)


async def test_consume_when_handler_succeeds_then_acks(
    broker_client, delivery_queue, plain_config
):
    message = FakeMessage(b'{"a": 1}')
    feed(delivery_queue, [message])

    await broker_client.consume(config=plain_config, on_message_callback=Handler())

    message.ack.assert_awaited_once()


async def test_consume_when_ack_mode_is_manual_then_does_not_ack(
    broker_client, delivery_queue, plain_config
):
    message = FakeMessage(b'{"a": 1}')
    feed(delivery_queue, [message])
    config = plain_config.model_copy(update={"ack_mode": AckMode.MANUAL})

    await broker_client.consume(config=config, on_message_callback=Handler())

    message.ack.assert_not_awaited()


async def test_consume_when_handler_recovers_then_retries_and_acks(
    broker_client, delivery_queue, plain_config
):
    message = FakeMessage(b'{"a": 1}')
    handler = Handler(fail_first=2)
    feed(delivery_queue, [message])
    config = plain_config.model_copy(update={"retry_max_attempts": 5})

    await broker_client.consume(config=config, on_message_callback=handler)

    assert len(handler.calls) == 3
    message.ack.assert_awaited_once()


async def test_consume_when_attempts_run_out_without_dead_letter_then_nacks_without_requeue(
    broker_client, delivery_queue, plain_config
):
    message = FakeMessage(b'{"a": 1}')
    feed(delivery_queue, [message])
    config = plain_config.model_copy(update={"retry_max_attempts": 2})

    await broker_client.consume(config=config, on_message_callback=Handler(fail_first=9))

    message.nack.assert_awaited_once_with(requeue=False)


async def test_consume_when_attempts_run_out_with_dead_letter_then_publishes_and_acks(
    broker_client, delivery_queue, dead_letter_config, broker_exchange
):
    message = FakeMessage(b'{"a": 1}')
    feed(delivery_queue, [message])
    handler = Handler(fail_first=9, error=ValueError("password=hunter2"))

    await broker_client.consume(config=dead_letter_config, on_message_callback=handler)

    published = broker_exchange.publish.call_args
    dead_letter = published.args[0]
    assert dead_letter.body == b'{"a": 1}'
    assert dead_letter.headers == {
        "x-original-queue": "orders_q",
        "x-failure-reason": "handler_error",
        "x-attempts": 3,
        "x-error-type": "ValueError",
    }
    assert "hunter2" not in json.dumps(dead_letter.headers)
    assert published.kwargs["routing_key"] == "orders_q.dlq"
    message.ack.assert_awaited_once()


async def test_consume_when_dead_letter_publish_fails_then_requeues_the_original(
    broker_client, delivery_queue, dead_letter_config, broker_exchange
):
    message = FakeMessage(b'{"a": 1}')
    feed(delivery_queue, [message])
    broker_exchange.publish = AsyncMock(side_effect=RuntimeError("down"))

    await broker_client.consume(
        config=dead_letter_config, on_message_callback=Handler(fail_first=9)
    )

    message.ack.assert_not_awaited()
    message.nack.assert_awaited_once_with(requeue=True)


async def test_consume_when_handler_settles_the_message_then_raises_then_does_not_retry(
    broker_client, delivery_queue, dead_letter_config
):
    message = FakeMessage(b'{"a": 1}')
    handler = Handler(settle_then_fail=True)
    feed(delivery_queue, [message])

    await broker_client.consume(config=dead_letter_config, on_message_callback=handler)

    assert len(handler.calls) == 1
    message.nack.assert_not_awaited()


async def test_consume_when_body_is_not_json_and_dead_letter_is_set_then_publishes_it(
    broker_client, delivery_queue, dead_letter_config, broker_exchange
):
    message = FakeMessage(b"\xff\xfe", content_type="text/plain")
    feed(delivery_queue, [message])

    await broker_client.consume(config=dead_letter_config, on_message_callback=Handler())

    headers = broker_exchange.publish.call_args.args[0].headers
    assert headers["x-failure-reason"] == "invalid_body"
    message.ack.assert_awaited_once()


async def test_deliver_when_cancelled_and_handler_finishes_in_time_then_leaves_the_ack(
    broker_client, plain_config
):
    hold = asyncio.Event()
    handler = Handler(hold=hold)
    message = FakeMessage(b'{"a": 1}')
    task = asyncio.create_task(broker_client._deliver(message, plain_config, handler, "t"))
    await handler.started.wait()

    task.cancel()
    await asyncio.sleep(0)
    hold.set()

    with pytest.raises(asyncio.CancelledError):
        await task
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()


async def test_deliver_when_cancelled_and_handler_is_stuck_then_requeues_the_message(
    broker_client, plain_config
):
    handler = Handler(hold=asyncio.Event())
    message = FakeMessage(b'{"a": 1}')
    task = asyncio.create_task(broker_client._deliver(message, plain_config, handler, "t"))
    await handler.started.wait()

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    message.nack.assert_awaited_once_with(requeue=True)


async def test_deliver_when_requeue_on_shutdown_fails_then_logs_and_cancels(
    broker_client, plain_config
):
    handler = Handler(hold=asyncio.Event())
    message = FakeMessage(b'{"a": 1}')
    message.nack = AsyncMock(side_effect=RuntimeError("channel closed"))
    task = asyncio.create_task(broker_client._deliver(message, plain_config, handler, "t"))
    await handler.started.wait()

    task.cancel()

    with patch("metal_rabbit.client.logger") as logger, pytest.raises(asyncio.CancelledError):
        await task
    logger.exception.assert_called_once()


async def test_close_when_broker_does_not_answer_then_gives_up_after_the_shutdown_timeout(
    broker_client,
):
    broker_client._channel_pool.close = AsyncMock(side_effect=hang)

    with patch("metal_rabbit.client.logger") as logger:
        await broker_client.close()

    logger.warning.assert_called_once()


async def test_init_when_url_cannot_be_built_then_raises_runtime_error(fast_settings):
    from metal_rabbit.client import MetalRabbitClient

    with pytest.raises(RuntimeError, match="RABBITMQ_HOST"):
        MetalRabbitClient(settings=fast_settings)


async def test_open_channel_when_called_then_enables_confirms_and_return_errors(
    broker_client,
):
    await broker_client._open_channel()

    broker_client._connection.channel.assert_awaited_with(
        publisher_confirms=True, on_return_raises=True
    )
