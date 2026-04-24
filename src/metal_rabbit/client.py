import json
from collections.abc import Callable, Generator
from contextlib import contextmanager
from threading import Condition, Event, Lock
from typing import TYPE_CHECKING, Any

import pika
from fastapi import Request
from loguru import logger

from metal_rabbit.settings import MetalRabbitSettings

if TYPE_CHECKING:
    from metal_rabbit.producer import MetalRabbitConfig


class MetalRabbitClient:
    def __init__(
        self,
        settings: MetalRabbitSettings | None = None,
        parameters: pika.URLParameters | None = None,
    ):
        resolved = settings or MetalRabbitSettings()

        if parameters is None:
            parameters = resolved.get_parameters()
            if parameters is None:
                raise RuntimeError(
                    "RabbitMQ initialization failed: "
                    "RABBITMQ_HOST, RABBITMQ_USER and RABBITMQ_PASSWORD must be set"
                )
        else:
            parameters.heartbeat = resolved.RABBITMQ_HEARTBEAT
            parameters.blocked_connection_timeout = resolved.RABBITMQ_BLOCKED_CONNECTION_TIMEOUT

        self._parameters = parameters
        self._pool_size = resolved.RABBITMQ_POOL_SIZE
        self._pool_acquire_timeout = resolved.RABBITMQ_POOL_ACQUIRE_TIMEOUT
        self._pool: list[pika.BlockingConnection] = []
        self._pool_lock = Lock()
        self._pool_condition = Condition(self._pool_lock)
        self._active_connections = 0
        self._is_shutting_down = False
        self._declared_topologies: set[tuple[str, str, str, str, bool]] = set()
        self._consumer_registry: list[tuple["MetalRabbitConfig", Callable, str]] = []
        self._active_consumers: list[Any] = []

    def create_connection(self) -> pika.BlockingConnection:
        return pika.BlockingConnection(self._parameters)

    def _acquire_connection(self) -> pika.BlockingConnection:
        with self._pool_condition:
            if self._is_shutting_down:
                raise RuntimeError("RabbitMQ client is shutting down")

            while True:
                while self._pool:
                    connection = self._pool.pop()
                    if connection.is_open:
                        self._active_connections += 1
                        return connection

                if self._active_connections < self._pool_size:
                    self._active_connections += 1
                    break

                available = self._pool_condition.wait(timeout=self._pool_acquire_timeout)
                if not available:
                    raise RuntimeError("RabbitMQ connection pool exhausted")

        try:
            return self.create_connection()
        except Exception:
            with self._pool_condition:
                self._active_connections -= 1
                self._pool_condition.notify()
            raise

    def _release_connection(self, connection: pika.BlockingConnection) -> None:
        with self._pool_condition:
            self._active_connections -= 1

            should_recycle = (
                not self._is_shutting_down
                and connection.is_open
                and len(self._pool) < self._pool_size
            )

            if should_recycle:
                self._pool.append(connection)
            else:
                if connection.is_open:
                    connection.close()

            self._pool_condition.notify()

    @contextmanager
    def channel_session(
        self,
        *,
        confirm_delivery: bool = False,
    ) -> Generator[pika.adapters.blocking_connection.BlockingChannel, None, None]:
        connection = self._acquire_connection()
        channel = connection.channel()
        try:
            if confirm_delivery:
                channel.confirm_delivery()
            yield channel
        finally:
            if channel.is_open:
                channel.close()
            self._release_connection(connection)

    def warm_up(self) -> None:
        with self.channel_session():
            return

    def consumer(
        self,
        config: "MetalRabbitConfig",
        *,
        thread_name: str | None = None,
    ) -> Callable[[Callable], Callable]:
        def decorator(fn: Callable) -> Callable:
            self._consumer_registry.append((config, fn, thread_name or fn.__name__))
            return fn

        return decorator

    def start(self, app: Any = None) -> None:
        from metal_rabbit.consumer import MetalRabbitConsumer

        def _build(config: "MetalRabbitConfig", fn: Callable, name: str) -> MetalRabbitConsumer:
            client = self

            class _Consumer(MetalRabbitConsumer):
                _thread_name = name

                def _on_message(self, channel, method, properties, payload) -> None:
                    try:
                        fn(payload)
                        client.ack_message(channel, method.delivery_tag)
                    except Exception:
                        logger.exception("Unhandled error in consumer {!r}", name)
                        client.nack_message(channel, method.delivery_tag)

            _Consumer.config = config
            return _Consumer(client)

        if app is not None:
            app.state.rabbitmq_client = self
        self.warm_up()
        for args in self._consumer_registry:
            c = _build(*args)
            c.start()
            self._active_consumers.append(c)

    def ping(self) -> None:
        with self.channel_session():
            return

    def ensure_direct_topology(
        self,
        config: "MetalRabbitConfig",
        *,
        channel: pika.adapters.blocking_connection.BlockingChannel | None = None,
    ) -> None:
        topology_key = (
            config.exchange_name,
            config.exchange_type,
            config.queue_name,
            config.routing_key,
            config.durable,
        )

        with self._pool_lock:
            if topology_key in self._declared_topologies:
                return

        if channel is not None:
            self._declare_exchange_on_channel(
                channel,
                exchange_name=config.exchange_name,
                exchange_type=config.exchange_type,
                durable=config.durable,
            )
            self._declare_queue_on_channel(
                channel, queue_name=config.queue_name, durable=config.durable
            )
            self._bind_queue_on_channel(
                channel,
                queue_name=config.queue_name,
                exchange_name=config.exchange_name,
                routing_key=config.routing_key,
            )
        else:
            with self.channel_session() as topology_channel:
                self._declare_exchange_on_channel(
                    topology_channel,
                    exchange_name=config.exchange_name,
                    exchange_type=config.exchange_type,
                    durable=config.durable,
                )
                self._declare_queue_on_channel(
                    topology_channel,
                    queue_name=config.queue_name,
                    durable=config.durable,
                )
                self._bind_queue_on_channel(
                    topology_channel,
                    queue_name=config.queue_name,
                    exchange_name=config.exchange_name,
                    routing_key=config.routing_key,
                )

        with self._pool_lock:
            self._declared_topologies.add(topology_key)

    def _declare_exchange_on_channel(
        self,
        channel: pika.adapters.blocking_connection.BlockingChannel,
        *,
        exchange_name: str,
        exchange_type: str = "direct",
        durable: bool = True,
    ) -> None:
        channel.exchange_declare(
            exchange=exchange_name,
            exchange_type=exchange_type,
            durable=durable,
        )

    def _declare_queue_on_channel(
        self,
        channel: pika.adapters.blocking_connection.BlockingChannel,
        *,
        queue_name: str,
        durable: bool = True,
    ) -> None:
        channel.queue_declare(queue=queue_name, durable=durable)

    def _bind_queue_on_channel(
        self,
        channel: pika.adapters.blocking_connection.BlockingChannel,
        *,
        queue_name: str,
        exchange_name: str,
        routing_key: str,
    ) -> None:
        channel.queue_bind(
            queue=queue_name,
            exchange=exchange_name,
            routing_key=routing_key,
        )

    def declare_exchange(
        self,
        *,
        exchange_name: str,
        exchange_type: str = "direct",
        durable: bool = True,
    ) -> None:
        with self.channel_session() as channel:
            self._declare_exchange_on_channel(
                channel,
                exchange_name=exchange_name,
                exchange_type=exchange_type,
                durable=durable,
            )

    def declare_queue(self, queue_name: str, *, durable: bool = True) -> None:
        with self.channel_session() as channel:
            self._declare_queue_on_channel(channel, queue_name=queue_name, durable=durable)

    def bind_queue(
        self,
        *,
        queue_name: str,
        exchange_name: str,
        routing_key: str,
    ) -> None:
        with self.channel_session() as channel:
            self._bind_queue_on_channel(
                channel,
                queue_name=queue_name,
                exchange_name=exchange_name,
                routing_key=routing_key,
            )

    def publish(
        self,
        *,
        queue_name: str,
        message: dict[str, Any] | list[Any] | str | bytes,
        exchange: str = "",
        routing_key: str | None = None,
        durable: bool = True,
        persistent: bool = True,
    ) -> None:
        body, content_type = self._serialize_message(message)

        if exchange == "":
            self.declare_queue(queue_name, durable=durable)

        properties = pika.BasicProperties(
            content_type=content_type,
            delivery_mode=2 if persistent else 1,
        )

        with self.channel_session(confirm_delivery=True) as channel:
            channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key or queue_name,
                body=body,
                properties=properties,
                mandatory=True,
            )

    def consume(
        self,
        *,
        config: "MetalRabbitConfig",
        on_message_callback,
        stop_event: Event,
        prefetch_count: int = 1,
    ) -> None:
        connection = self.create_connection()
        channel = connection.channel()
        try:
            self.ensure_direct_topology(config, channel=channel)
            channel.basic_qos(prefetch_count=prefetch_count)

            def _decode_and_dispatch(ch, method, properties, body: bytes) -> None:
                try:
                    payload = json.loads(body.decode("utf-8"))
                except json.JSONDecodeError, UnicodeDecodeError:
                    logger.warning(
                        "Received non-JSON message on queue={}, discarding",
                        config.queue_name,
                    )
                    self.nack_message(ch, method.delivery_tag)
                    return
                on_message_callback(ch, method, properties, payload)

            channel.basic_consume(
                queue=config.queue_name,
                on_message_callback=_decode_and_dispatch,
                auto_ack=False,
            )

            while not stop_event.is_set() and connection.is_open:
                connection.process_data_events(time_limit=1)
        finally:
            if channel.is_open:
                channel.close()
            if connection.is_open:
                connection.close()

    @staticmethod
    def ack_message(channel, delivery_tag: int) -> None:
        channel.basic_ack(delivery_tag=delivery_tag)

    @staticmethod
    def nack_message(channel, delivery_tag: int) -> None:
        channel.basic_nack(delivery_tag=delivery_tag, requeue=False)

    def close(self) -> None:
        for consumer in self._active_consumers:
            consumer.stop()
        self._active_consumers.clear()
        with self._pool_condition:
            self._is_shutting_down = True
            while self._pool:
                connection = self._pool.pop()
                if connection.is_open:
                    connection.close()
            self._declared_topologies.clear()
            self._pool_condition.notify_all()

    def _serialize_message(
        self,
        message: dict[str, Any] | list[Any] | str | bytes,
    ) -> tuple[bytes, str]:
        if isinstance(message, bytes):
            return message, "application/octet-stream"
        if isinstance(message, str):
            return message.encode("utf-8"), "text/plain"
        return json.dumps(message, default=str).encode("utf-8"), "application/json"


def get_metal_rabbit_client(request: Request) -> MetalRabbitClient:
    return request.app.state.rabbitmq_client
