import pika
import pytest
from fastapi import FastAPI, Request

from metal_rabbit.client import MetalRabbitClient, get_metal_rabbit_client
from metal_rabbit.producer import DirectProducerConfig
from metal_rabbit.settings import MetalRabbitSettings

_TEST_PARAMS = pika.URLParameters("amqp://guest:guest@localhost:5672/%2F")


class StubChannel:
    def __init__(self):
        self.is_open = True
        self.is_closed = False
        self.declared: list[tuple[str, bool]] = []
        self.exchanges: list[tuple[str, str, bool]] = []
        self.binds: list[tuple[str, str, str]] = []
        self.published: list[dict] = []
        self.closed = False
        self.confirmed = 0

    def queue_declare(self, queue: str, durable: bool = True):
        self.declared.append((queue, durable))

    def exchange_declare(self, exchange: str, exchange_type: str, durable: bool = True):
        self.exchanges.append((exchange, exchange_type, durable))

    def queue_bind(self, queue: str, exchange: str, routing_key: str):
        self.binds.append((queue, exchange, routing_key))

    def basic_publish(self, **kwargs):
        self.published.append(kwargs)
        return True

    def confirm_delivery(self):
        self.confirmed += 1

    def close(self):
        self.closed = True
        self.is_open = False
        self.is_closed = True


class StubConnection:
    def __init__(self, channel: StubChannel):
        self._channel = channel
        self.is_open = True
        self.is_closed = False
        self.closed = False
        self.channel_calls = 0

    def channel(self):
        self.channel_calls += 1
        self._channel.is_open = True
        self._channel.is_closed = False
        return self._channel

    def close(self):
        self.closed = True
        self.is_open = False
        self.is_closed = True


def test_publish_declares_queue_and_serializes_json(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    monkeypatch.setattr(pika, "BlockingConnection", lambda _: connection)

    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    client.publish(queue_name="tasks", message={"task_id": "1"})

    assert channel.declared == [("tasks", True)]
    assert len(channel.published) == 1
    assert channel.published[0]["routing_key"] == "tasks"
    assert channel.published[0]["body"] == b'{"task_id": "1"}'
    assert channel.published[0]["mandatory"] is True
    assert channel.published[0]["properties"].content_type == "application/json"
    assert channel.published[0]["properties"].delivery_mode == 2
    assert channel.confirmed == 1


def test_dependency_returns_client_from_app_state():
    app = FastAPI()
    client = object()
    app.state.rabbitmq_client = client
    request = Request({"type": "http", "app": app, "headers": []})

    assert get_metal_rabbit_client(request) is client


def test_reuses_connection_from_pool(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    created: list[StubConnection] = []

    def build(params):
        created.append(connection)
        return connection

    monkeypatch.setattr(pika, "BlockingConnection", build)

    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    client.declare_queue("jobs")
    client.declare_queue("jobs")

    assert len(created) == 1
    assert connection.channel_calls == 2
    assert connection.closed is False


def test_pool_exhaustion_raises(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    monkeypatch.setattr(pika, "BlockingConnection", lambda _: connection)

    settings = MetalRabbitSettings()
    settings.RABBITMQ_POOL_SIZE = 1
    settings.RABBITMQ_POOL_ACQUIRE_TIMEOUT = 0
    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    client._pool_size = 1
    client._pool_acquire_timeout = 0

    with client.channel_session():
        with pytest.raises(RuntimeError, match="pool exhausted"):
            with client.channel_session():
                pass


def test_ensure_direct_topology_caches(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    monkeypatch.setattr(pika, "BlockingConnection", lambda _: connection)

    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    config = DirectProducerConfig(
        exchange_name="inferences",
        queue_name="inferences_execute",
        routing_key="inferences_execute",
    )

    client.ensure_direct_topology(config)
    client.ensure_direct_topology(config)

    assert channel.exchanges == [("inferences", "direct", True)]
    assert channel.declared == [("inferences_execute", True)]
    assert channel.binds == [("inferences_execute", "inferences", "inferences_execute")]


def test_declare_topology(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    monkeypatch.setattr(pika, "BlockingConnection", lambda _: connection)

    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    client.declare_exchange(exchange_name="tasks", exchange_type="direct")
    client.declare_queue("tasks.execute")
    client.bind_queue(
        queue_name="tasks.execute",
        exchange_name="tasks",
        routing_key="tasks.execute",
    )

    assert channel.exchanges == [("tasks", "direct", True)]
    assert channel.declared == [("tasks.execute", True)]
    assert channel.binds == [("tasks.execute", "tasks", "tasks.execute")]


def test_close_closes_idle_connections(monkeypatch):
    channel = StubChannel()
    connection = StubConnection(channel)
    monkeypatch.setattr(pika, "BlockingConnection", lambda _: connection)

    client = MetalRabbitClient(parameters=_TEST_PARAMS)
    client.declare_queue("jobs")
    client.close()

    assert connection.closed is True
