from abc import ABC, abstractmethod
from threading import Event, Thread

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.producer import MetalRabbitConfig


class MetalRabbitConsumer(ABC):
    config: MetalRabbitConfig
    _thread_name: str = "consumer"

    def __init__(self, client: MetalRabbitClient):
        self.client = client
        self._stop_event = Event()
        self._thread: Thread | None = None

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        if self.is_running:
            return
        self.client.ensure_direct_topology(self.config)
        self._stop_event.clear()
        self._thread = Thread(
            target=self.client.consume,
            kwargs={
                "config": self.config,
                "on_message_callback": self._on_message,
                "stop_event": self._stop_event,
                "prefetch_count": 1,
            },
            name=self._thread_name,
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    @abstractmethod
    def _on_message(self, channel, method, properties, payload: dict) -> None: ...
