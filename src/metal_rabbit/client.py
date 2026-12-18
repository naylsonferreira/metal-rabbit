import asyncio
import json
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection
from aio_pika.pool import Pool
from aiormq.exceptions import DeliveryError
from loguru import logger
from pamqp.commands import Basic

from metal_rabbit.config import AckMode, MetalRabbitConfig
from metal_rabbit.errors import PublishNotConfirmed, PublishTimeout, UnroutableMessage
from metal_rabbit.instrumentation import (
    Instrumentation,
    NullInstrumentation,
    consuming_context,
    inject_publish_headers,
)
from metal_rabbit.pool_metrics import PoolMetrics, PoolSnapshot
from metal_rabbit.settings import MetalRabbitSettings


class MetalRabbitClient:
    def __init__(
        self,
        settings: MetalRabbitSettings | None = None,
        url: str | None = None,
        instrumentation: Instrumentation | None = None,
        pool_metrics: PoolMetrics | None = None,
    ):
        resolved = settings or MetalRabbitSettings()

        self.instrumentation: Instrumentation = instrumentation or NullInstrumentation()

        self._url = url or resolved.get_url()
        if self._url is None:
            raise RuntimeError(
                "RabbitMQ initialization failed: "
                "RABBITMQ_HOST, RABBITMQ_USER and RABBITMQ_PASSWORD must be set"
            )

        self._settings = resolved
        self._pool_metrics = pool_metrics
        self._channels_in_use = 0
        self._channel_pool_size = resolved.RABBITMQ_CHANNEL_POOL_SIZE
        self._pool_acquire_timeout = resolved.RABBITMQ_POOL_ACQUIRE_TIMEOUT
        self._publish_timeout = resolved.RABBITMQ_PUBLISH_TIMEOUT
        self._ping_timeout = resolved.RABBITMQ_PING_TIMEOUT
        self._shutdown_timeout = resolved.RABBITMQ_SHUTDOWN_TIMEOUT

        self._connection: AbstractRobustConnection | None = None
        self._channel_pool: Pool[AbstractChannel] | None = None
        self._topology_lock: asyncio.Lock | None = None

        self._declared_topologies: set[tuple[Any, ...]] = set()
        self._consumer_registry: list[tuple[MetalRabbitConfig, Callable, str]] = []
        self._active_tasks: list[asyncio.Task] = []

        if pool_metrics is not None:
            pool_metrics.attach(self.pool_snapshot)

    def pool_snapshot(self) -> PoolSnapshot:
        return PoolSnapshot(size=self._channel_pool_size, in_use=self._channels_in_use)

    async def _ensure_started(self) -> None:
        if self._connection is not None:
            return

        self._connection = await aio_pika.connect_robust(self._url)
        self._topology_lock = asyncio.Lock()

        self._channel_pool = Pool(self._open_channel, max_size=self._channel_pool_size)

    async def _open_channel(self) -> AbstractChannel:
        assert self._connection is not None
        return await self._connection.channel(publisher_confirms=True, on_return_raises=True)

    @asynccontextmanager
    async def channel_session(self) -> AsyncGenerator[AbstractChannel, None]:
        await self._ensure_started()
        assert self._channel_pool is not None
        async with AsyncExitStack() as stack:
            channel = await self._acquire_channel(stack)
            self._channels_in_use += 1
            try:
                yield channel
            finally:
                self._channels_in_use -= 1

    async def _acquire_channel(self, stack: AsyncExitStack) -> AbstractChannel:
        assert self._channel_pool is not None
        started_at = time.perf_counter()
        outcome = "ok"
        try:
            async with asyncio.timeout(self._pool_acquire_timeout):
                channel = await stack.enter_async_context(self._channel_pool.acquire())
                if channel.is_closed:
                    await channel.reopen()
                return channel
        except TimeoutError:
            outcome = "timeout"
            raise
        except Exception:
            outcome = "error"
            raise
        finally:
            if self._pool_metrics is not None:
                self._pool_metrics.record_wait(time.perf_counter() - started_at, outcome=outcome)

    @asynccontextmanager
    async def publishing(self, destination: str) -> AsyncGenerator[AbstractChannel, None]:
        try:
            async with asyncio.timeout(self._publish_timeout):
                async with self.channel_session() as channel:
                    yield channel
        except TimeoutError:
            raise PublishTimeout(
                f"broker did not answer publish to {destination} "
                f"within {self._publish_timeout}s"
            ) from None

    async def confirmed_publish(
        self,
        exchange: Any,
        message: aio_pika.Message,
        *,
        routing_key: str,
        destination: str,
    ) -> None:
        try:
            confirmation = await exchange.publish(message, routing_key=routing_key, mandatory=True)
        except DeliveryError as error:
            if isinstance(error.frame, Basic.Return):
                raise UnroutableMessage(
                    f"message to {destination} was not routed to any queue"
                ) from None
            raise PublishNotConfirmed(f"broker rejected publish to {destination}") from None
        if not isinstance(confirmation, Basic.Ack):
            raise PublishNotConfirmed(f"broker did not confirm publish to {destination}")

    async def warm_up(self) -> None:
        async with self.channel_session():
            return

    async def ping(self) -> None:
        async with asyncio.timeout(self._ping_timeout):
            async with self.channel_session() as channel:
                underlay = await channel.get_underlay_channel()
                await underlay.exchange_declare("amq.direct", passive=True)

    def consumer(
        self,
        config: MetalRabbitConfig,
        *,
        task_name: str | None = None,
    ) -> Callable[[Callable], Callable]:
        def decorator(handler: Callable) -> Callable:
            self._consumer_registry.append((config, handler, task_name or handler.__name__))
            return handler

        return decorator

    async def start(self, app: Any = None) -> None:
        await self._ensure_started()
        if app is not None:
            app.state.rabbitmq_client = self
        for config, handler, task_name in self._consumer_registry:
            task = asyncio.create_task(
                self._run_consumer(config, handler, task_name),
                name=task_name,
            )
            self._active_tasks.append(task)

    async def _run_consumer(
        self,
        config: MetalRabbitConfig,
        handler: Callable,
        name: str,
    ) -> None:
        async def _dispatch(_message: AbstractIncomingMessage, payload: dict) -> None:
            result = handler(payload)
            if asyncio.iscoroutine(result):
                await result

        await self.consume(config=config, on_message_callback=_dispatch, name=name)

    async def ensure_direct_topology(
        self,
        config: MetalRabbitConfig,
        *,
        channel: AbstractChannel | None = None,
    ) -> None:
        topology_key = (
            config.exchange_name,
            str(config.exchange_type.value),
            config.queue_name,
            config.routing_key,
            config.durable,
            json.dumps(config.declared_queue_arguments, sort_keys=True, default=str),
        )

        assert self._topology_lock is not None
        async with self._topology_lock:
            if topology_key in self._declared_topologies:
                return

            if channel is not None:
                await self._declare_on_channel(channel, config)
            else:
                async with self.channel_session() as topology_channel:
                    await self._declare_on_channel(topology_channel, config)

            self._declared_topologies.add(topology_key)

    async def _declare_on_channel(
        self,
        channel: AbstractChannel,
        config: MetalRabbitConfig,
    ) -> None:
        if config.dead_letter:
            await self._declare_dead_letter(channel, config)
        await channel.declare_exchange(
            config.exchange_name,
            type=aio_pika.ExchangeType(config.exchange_type.value),
            durable=config.durable,
        )
        arguments = config.declared_queue_arguments
        if arguments:
            await channel.declare_queue(
                config.queue_name, durable=config.durable, arguments=arguments
            )
        else:
            await channel.declare_queue(config.queue_name, durable=config.durable)
        queue = await channel.get_queue(config.queue_name)
        await queue.bind(config.exchange_name, routing_key=config.routing_key)

    async def _declare_dead_letter(
        self,
        channel: AbstractChannel,
        config: MetalRabbitConfig,
    ) -> None:
        exchange_name = config.resolved_dead_letter_exchange
        queue_name = config.resolved_dead_letter_queue
        await channel.declare_exchange(
            exchange_name, type=aio_pika.ExchangeType.DIRECT, durable=True
        )
        await channel.declare_queue(queue_name, durable=True)
        queue = await channel.get_queue(queue_name)
        await queue.bind(exchange_name, routing_key=queue_name)

    async def declare_exchange(
        self,
        *,
        exchange_name: str,
        exchange_type: str = "direct",
        durable: bool = True,
    ) -> None:
        async with self.channel_session() as channel:
            await channel.declare_exchange(
                exchange_name,
                type=aio_pika.ExchangeType(exchange_type),
                durable=durable,
            )

    async def declare_queue(
        self,
        queue_name: str,
        *,
        durable: bool = True,
        arguments: dict[str, Any] | None = None,
    ) -> None:
        async with self.channel_session() as channel:
            if arguments:
                await channel.declare_queue(queue_name, durable=durable, arguments=arguments)
            else:
                await channel.declare_queue(queue_name, durable=durable)

    async def bind_queue(
        self,
        *,
        queue_name: str,
        exchange_name: str,
        routing_key: str,
    ) -> None:
        async with self.channel_session() as channel:
            queue = await channel.get_queue(queue_name)
            await queue.bind(exchange_name, routing_key=routing_key)

    async def publish(
        self,
        *,
        queue_name: str,
        message: dict[str, Any] | list[Any] | str | bytes,
        exchange: str = "",
        routing_key: str | None = None,
        durable: bool = True,
        persistent: bool = True,
    ) -> None:
        aio_message = self.instrumented_message(message, queue_name, persistent=persistent)

        async with self.publishing(queue_name) as channel:
            if exchange == "":
                await channel.declare_queue(queue_name, durable=durable)
                target = channel.default_exchange
            else:
                target = await channel.get_exchange(exchange)
            await self.confirmed_publish(
                target,
                aio_message,
                routing_key=routing_key or queue_name,
                destination=queue_name,
            )

    def instrumented_message(
        self,
        message: dict[str, Any] | list[Any] | str | bytes,
        queue_name: str,
        *,
        persistent: bool = True,
    ) -> aio_pika.Message:
        annotated = self.instrumentation.annotate(message, queue=queue_name)
        headers: dict[str, Any] = {}
        inject_publish_headers(self.instrumentation, headers, queue=queue_name)
        return self.build_message(annotated, persistent=persistent, headers=headers)

    async def consume(
        self,
        *,
        config: MetalRabbitConfig,
        on_message_callback: Callable,
        name: str = "consumer",
    ) -> None:
        await self._ensure_started()
        assert self._connection is not None

        channel = await self._connection.channel()
        prefetch = (
            self._settings.RABBITMQ_PREFETCH_COUNT
            if config.prefetch_count is None
            else config.prefetch_count
        )
        await channel.set_qos(prefetch_count=prefetch)
        await self.ensure_direct_topology(config, channel=channel)

        queue = await channel.get_queue(config.queue_name)

        try:
            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    await self._deliver(message, config, on_message_callback, name)
        finally:
            if not channel.is_closed:
                await channel.close()

    async def _deliver(
        self,
        message: AbstractIncomingMessage,
        config: MetalRabbitConfig,
        on_message_callback: Callable,
        name: str,
    ) -> None:
        work = asyncio.ensure_future(
            self._handle_delivery(message, config, on_message_callback, name)
        )
        try:
            await asyncio.shield(work)
        except asyncio.CancelledError:
            await self._settle_on_shutdown(work, message)
            raise

    async def _settle_on_shutdown(
        self, work: "asyncio.Future[None]", message: AbstractIncomingMessage
    ) -> None:
        done, _ = await asyncio.wait({work}, timeout=self._shutdown_timeout)
        if not done:
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
        if message.processed:
            return
        try:
            await message.nack(requeue=True)
        except Exception:
            logger.exception("Could not return in-flight message to the queue on shutdown")

    def _retry_delay(self, config: MetalRabbitConfig, attempt: int) -> float:
        base = (
            self._settings.RABBITMQ_RETRY_BASE_DELAY
            if config.retry_base_delay is None
            else config.retry_base_delay
        )
        return min(base * 2 ** (attempt - 1), self._retry_max_delay(config))

    def _retry_max_delay(self, config: MetalRabbitConfig) -> float:
        return (
            self._settings.RABBITMQ_RETRY_MAX_DELAY
            if config.retry_max_delay is None
            else config.retry_max_delay
        )

    async def _handle_delivery(
        self,
        message: AbstractIncomingMessage,
        config: MetalRabbitConfig,
        on_message_callback: Callable,
        name: str,
    ) -> None:
        try:
            payload = json.loads(message.body.decode("utf-8"))
        except json.JSONDecodeError, UnicodeDecodeError:
            logger.error(
                "Received non-JSON message on queue={}, rejecting",
                config.queue_name,
            )
            await self._reject(message, config, "invalid_body", 0, "InvalidBody")
            return

        max_attempts = max(
            1,
            (
                self._settings.RABBITMQ_RETRY_MAX_ATTEMPTS
                if config.retry_max_attempts is None
                else config.retry_max_attempts
            ),
        )
        failure: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                async with consuming_context(
                    self.instrumentation,
                    payload,
                    queue=config.queue_name,
                    task=name,
                    headers=message.headers,
                ):
                    await on_message_callback(message, payload)
            except Exception as error:
                failure = error
                if message.processed:
                    logger.error(
                        "Consumer {!r} failed after settling the message ({})",
                        name,
                        type(error).__name__,
                    )
                    return
                logger.warning(
                    "Consumer {!r} failed on queue={} attempt={}/{} error={}",
                    name,
                    config.queue_name,
                    attempt,
                    max_attempts,
                    type(error).__name__,
                )
                if attempt < max_attempts:
                    await asyncio.sleep(self._retry_delay(config, attempt))
                continue
            if config.ack_mode is AckMode.AFTER_HANDLER and not message.processed:
                await message.ack()
            return

        assert failure is not None
        logger.error(
            "Consumer {!r} exhausted {} attempts on queue={}",
            name,
            max_attempts,
            config.queue_name,
        )
        await self._reject(message, config, "handler_error", max_attempts, type(failure).__name__)

    async def _reject(
        self,
        message: AbstractIncomingMessage,
        config: MetalRabbitConfig,
        reason: str,
        attempts: int,
        error_type: str,
    ) -> None:
        if not config.dead_letter:
            await message.nack(requeue=False)
            return
        try:
            await self._publish_dead_letter(message, config, reason, attempts, error_type)
        except Exception:
            logger.exception("Could not publish to dead-letter queue of {}", config.queue_name)
            await asyncio.sleep(self._retry_max_delay(config))
            await message.nack(requeue=True)
            return
        await message.ack()

    async def _publish_dead_letter(
        self,
        message: AbstractIncomingMessage,
        config: MetalRabbitConfig,
        reason: str,
        attempts: int,
        error_type: str,
    ) -> None:
        dead_letter = aio_pika.Message(
            body=message.body,
            content_type=message.content_type,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            timestamp=datetime.now(timezone.utc),
            headers={
                "x-original-queue": config.queue_name,
                "x-failure-reason": reason,
                "x-attempts": attempts,
                "x-error-type": error_type,
            },
        )
        queue_name = config.resolved_dead_letter_queue
        async with self.publishing(queue_name) as channel:
            exchange = await channel.get_exchange(config.resolved_dead_letter_exchange)
            await self.confirmed_publish(
                exchange, dead_letter, routing_key=queue_name, destination=queue_name
            )

    async def close(self) -> None:
        for task in self._active_tasks:
            task.cancel()
        if self._active_tasks:
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
        self._active_tasks.clear()

        if self._channel_pool is not None:
            await self._close_bounded(self._channel_pool.close())
        if self._connection is not None:
            await self._close_bounded(self._connection.close())

        self._declared_topologies.clear()
        self._connection = None
        self._channel_pool = None
        self._topology_lock = None

    async def _close_bounded(self, closing: Any) -> None:
        try:
            async with asyncio.timeout(self._shutdown_timeout):
                await closing
        except TimeoutError:
            logger.warning("Broker did not answer the close within {}s", self._shutdown_timeout)

    def build_message(
        self,
        message: dict[str, Any] | list[Any] | str | bytes,
        *,
        persistent: bool = True,
        headers: dict[str, Any] | None = None,
    ) -> aio_pika.Message:
        body, content_type = self._serialize_message(message)
        delivery_mode = (
            aio_pika.DeliveryMode.PERSISTENT if persistent else aio_pika.DeliveryMode.NOT_PERSISTENT
        )
        return aio_pika.Message(
            body=body,
            content_type=content_type,
            delivery_mode=delivery_mode,
            timestamp=datetime.now(timezone.utc),
            headers=headers or None,
        )

    @staticmethod
    def _serialize_message(
        message: dict[str, Any] | list[Any] | str | bytes,
    ) -> tuple[bytes, str]:
        if isinstance(message, bytes):
            return message, "application/octet-stream"
        if isinstance(message, str):
            return message.encode("utf-8"), "text/plain"
        return json.dumps(message, default=str).encode("utf-8"), "application/json"
