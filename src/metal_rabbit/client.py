import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection
from aio_pika.pool import Pool
from loguru import logger

from metal_rabbit.instrumentation import Instrumentation, NullInstrumentation
from metal_rabbit.settings import MetalRabbitSettings

if TYPE_CHECKING:
    from metal_rabbit.producer import MetalRabbitConfig


class MetalRabbitClient:
    def __init__(
        self,
        settings: MetalRabbitSettings | None = None,
        url: str | None = None,
        instrumentation: Instrumentation | None = None,
    ):
        resolved = settings or MetalRabbitSettings()

        self.instrumentation: Instrumentation = instrumentation or NullInstrumentation()

        self._url = url or resolved.get_url()
        if self._url is None:
            raise RuntimeError(
                "RabbitMQ initialization failed: "
                "RABBITMQ_HOST, RABBITMQ_USER and RABBITMQ_PASSWORD must be set"
            )

        self._channel_pool_size = resolved.RABBITMQ_CHANNEL_POOL_SIZE
        self._pool_acquire_timeout = resolved.RABBITMQ_POOL_ACQUIRE_TIMEOUT

        self._connection: AbstractRobustConnection | None = None
        self._channel_pool: Pool[AbstractChannel] | None = None
        self._topology_lock: asyncio.Lock | None = None

        self._declared_topologies: set[tuple[str, str, str, str, bool]] = set()
        self._consumer_registry: list[tuple["MetalRabbitConfig", Callable, str]] = []
        self._active_tasks: list[asyncio.Task] = []

    async def _ensure_started(self) -> None:
        if self._connection is not None:
            return

        self._connection = await aio_pika.connect_robust(self._url)
        self._topology_lock = asyncio.Lock()

        connection = self._connection

        async def _get_channel() -> AbstractChannel:
            return await connection.channel()

        self._channel_pool = Pool(_get_channel, max_size=self._channel_pool_size)

    @asynccontextmanager
    async def channel_session(self) -> AsyncGenerator[AbstractChannel, None]:
        await self._ensure_started()
        assert self._channel_pool is not None
        async with self._channel_pool.acquire() as channel:
            yield channel

    async def warm_up(self) -> None:
        async with self.channel_session():
            return

    async def ping(self) -> None:
        async with self.channel_session():
            return

    def consumer(
        self,
        config: "MetalRabbitConfig",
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
        config: "MetalRabbitConfig",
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
        config: "MetalRabbitConfig",
        *,
        channel: AbstractChannel | None = None,
    ) -> None:
        topology_key = (
            config.exchange_name,
            str(config.exchange_type.value),
            config.queue_name,
            config.routing_key,
            config.durable,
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
        config: "MetalRabbitConfig",
    ) -> None:
        await channel.declare_exchange(
            config.exchange_name,
            type=aio_pika.ExchangeType(config.exchange_type.value),
            durable=config.durable,
        )
        await channel.declare_queue(config.queue_name, durable=config.durable)
        queue = await channel.get_queue(config.queue_name)
        await queue.bind(config.exchange_name, routing_key=config.routing_key)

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

    async def declare_queue(self, queue_name: str, *, durable: bool = True) -> None:
        async with self.channel_session() as channel:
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
        message = self.instrumentation.annotate(message, queue=queue_name)
        aio_message = self.build_message(message, persistent=persistent)

        async with self.channel_session() as channel:
            if exchange == "":
                await channel.declare_queue(queue_name, durable=durable)
                await channel.default_exchange.publish(
                    aio_message,
                    routing_key=routing_key or queue_name,
                    mandatory=True,
                )
            else:
                exchange_obj = await channel.get_exchange(exchange)
                await exchange_obj.publish(
                    aio_message,
                    routing_key=routing_key or queue_name,
                    mandatory=True,
                )

    async def consume(
        self,
        *,
        config: "MetalRabbitConfig",
        on_message_callback: Callable,
        name: str = "consumer",
    ) -> None:
        await self._ensure_started()
        assert self._connection is not None

        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=1)
        await self.ensure_direct_topology(config, channel=channel)

        queue = await channel.get_queue(config.queue_name)

        try:
            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    async with message.process(requeue=False):
                        try:
                            payload = json.loads(message.body.decode("utf-8"))
                        except json.JSONDecodeError, UnicodeDecodeError:
                            logger.warning(
                                "Received non-JSON message on queue={}, discarding",
                                config.queue_name,
                            )
                            continue
                        try:
                            async with self.instrumentation.consuming(
                                payload,
                                queue=config.queue_name,
                                task=name,
                            ):
                                await on_message_callback(message, payload)
                        except Exception:
                            logger.exception("Unhandled error in consumer {!r}", name)
                            raise
        finally:
            if not channel.is_closed:
                await channel.close()

    async def close(self) -> None:
        for task in self._active_tasks:
            task.cancel()
        if self._active_tasks:
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
        self._active_tasks.clear()

        if self._channel_pool is not None:
            await self._channel_pool.close()
        if self._connection is not None:
            await self._connection.close()

        self._declared_topologies.clear()
        self._connection = None
        self._channel_pool = None
        self._topology_lock = None

    def build_message(
        self,
        message: dict[str, Any] | list[Any] | str | bytes,
        *,
        persistent: bool = True,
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
